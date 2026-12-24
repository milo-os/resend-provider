package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// follows names the event each event must reach Resend after. An automation
// that starts on the first and waits for the second would miss a second that
// came too early, and email someone who needs no reminder. The first is sent
// once per person, so its dedup key is onceKey.
var follows = map[string]string{
	EventPaymentStepDone: EventSignedUp,
	EventResourceCreated: EventPaymentStepDone,
}

// isFollowed reports whether another event must come after event.
func isFollowed(event string) bool {
	for _, first := range follows {
		if first == event {
			return true
		}
	}
	return false
}

const (
	// followGap is how long after the event it follows an event may be sent:
	// 5 minutes, and sendTimeout because a claim that never finished holds the
	// time before its send.
	followGap = 5*time.Minute + sendTimeout
	// signUpWait is how long payment_step.done waits for a sign-up that isn't
	// on record: as long as RudderStack retries a call. People who signed up
	// before the intake existed have none.
	signUpWait = 3 * time.Hour
	// orderCheckTimeout bounds Order.Check. NATS doesn't answer a request it
	// denies, so that is what a missing permission takes.
	orderCheckTimeout = 5 * time.Second
)

// Order tells whether an event must wait for the one it follows. It reads the
// ledger and the parked bucket from their leaders: any replica may answer a
// KV read, and one that lags would hide an event just parked or claimed.
type Order struct {
	sent, parked leaderReader
}

// OpenOrder opens the two buckets, which must exist.
func OpenOrder(ctx context.Context, js jetstream.JetStream, sentBucket, parkedBucket string) (*Order, error) {
	sent, err := openLeaderReader(ctx, js, sentBucket)
	if err != nil {
		return nil, err
	}
	parked, err := openLeaderReader(ctx, js, parkedBucket)
	if err != nil {
		return nil, err
	}
	return &Order{sent: sent, parked: parked}, nil
}

// Check reports whether both buckets can be read from their leaders, which
// needs a permission of its own.
func (o *Order) Check(ctx context.Context) error {
	for _, reader := range []leaderReader{o.sent, o.parked} {
		checkCtx, cancel := context.WithTimeout(ctx, orderCheckTimeout)
		_, _, err := reader.get(checkCtx, "read-check")
		cancel()
		if err != nil {
			return fmt.Errorf("checking that the order of events can be read: %w", err)
		}
	}
	return nil
}

// MustWait reports whether event must not be sent to the person yet. since is
// when its call was first parked, or now. On an error the caller must not send.
//
// Called again once the event is claimed, it also settles a race between two
// events: whichever claimed second sees the other's claim.
func (o *Order) MustWait(ctx context.Context, userID, event string, since, now time.Time) (bool, error) {
	first, ok := follows[event]
	if !ok {
		return false, nil
	}
	key := SendKey(userID, first, onceKey)
	// The parked bucket is read before the ledger: an entry is removed only
	// after its send is recorded, so it can't slip between the two reads.
	if _, found, err := o.parked.get(ctx, key); err != nil || found {
		return found, err
	}
	entry, found, err := o.ledgerEntry(ctx, key)
	if err != nil {
		return false, err
	}
	if found && now.Sub(entry.At) < followGap {
		return true, nil
	}
	// It may be sent again until unclearRetryFor is over.
	if found && entry.State == stateUnclear && now.Sub(entry.UnclearSince) < unclearRetryFor+followGap {
		return true, nil
	}
	if !found && event == EventPaymentStepDone && now.Sub(since) < signUpWait {
		return true, nil
	}
	return o.followerInFlight(ctx, userID, event, now)
}

// followerInFlight reports whether an event that must come after event is
// being sent now, having found nothing to wait for.
func (o *Order) followerInFlight(ctx context.Context, userID, event string, now time.Time) (bool, error) {
	for track, mapping := range tracks {
		if follows[mapping.event] != event {
			continue
		}
		plan, err := PlanCall(Call{Type: callTrack, Event: track})
		if err != nil {
			return false, err
		}
		entry, found, err := o.ledgerEntry(ctx, SendKey(userID, plan.Event, plan.DedupKey))
		if err != nil {
			return false, err
		}
		if found && entry.State == statePending && now.Sub(entry.At) < StaleClaimAfter {
			return true, nil
		}
	}
	return false, nil
}

func (o *Order) ledgerEntry(ctx context.Context, key string) (entry ledgerEntry, found bool, err error) {
	value, found, err := o.sent.get(ctx, key)
	if err != nil || !found {
		return ledgerEntry{}, false, err
	}
	if err := json.Unmarshal(value, &entry); err != nil {
		return ledgerEntry{}, false, fmt.Errorf("decoding a claim: %w", err)
	}
	return entry, true, nil
}

// leaderReader reads a KV bucket's keys from its stream's leader.
type leaderReader struct {
	bucket string
	stream jetstream.Stream
}

func openLeaderReader(ctx context.Context, js jetstream.JetStream, bucket string) (leaderReader, error) {
	stream, err := js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		return leaderReader{}, fmt.Errorf("opening the stream of KV bucket %s: %w", bucket, err)
	}
	// The client picks a direct get, which any replica answers, by the config
	// it read when it opened the stream. This changes only this handle's copy.
	stream.CachedInfo().Config.AllowDirect = false
	return leaderReader{bucket: bucket, stream: stream}, nil
}

func (r leaderReader) get(ctx context.Context, key string) (value []byte, found bool, err error) {
	msg, err := r.stream.GetLastMsgForSubject(ctx, "$KV."+r.bucket+"."+key)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("reading KV bucket %s from its leader: %w", r.bucket, err)
	}
	// Only a delete or purge marker names an operation.
	if msg.Header.Get("KV-Operation") != "" {
		return nil, false, nil
	}
	return msg.Data, true, nil
}
