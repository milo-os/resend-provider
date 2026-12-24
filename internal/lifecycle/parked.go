package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ParkedFor is how long a parked call waits for its person's Contact before
// it is dropped, and counted as missed unless Milo shows why there is none.
const ParkedFor = 14 * 24 * time.Hour

// MinParkedTTL is the shortest TTL the parked bucket may have. NATS drops
// entries without counting them, so the intake must have had ample time to
// expire them itself.
const MinParkedTTL = 2 * ParkedFor

// MaxParked is the most entries parked at once. Calls parking at the same
// moment can pass it by a few; the bucket's maxBytes is the hard limit.
const MaxParked = 10000

// parkedListTimeout bounds reading the whole bucket.
const parkedListTimeout = 30 * time.Second

// parkedPurgeCheckTimeout bounds CheckPurge. NATS doesn't answer a request it
// denies, so that is what a missing permission takes.
const parkedPurgeCheckTimeout = 5 * time.Second

// ErrParkedFull means no more calls can be parked for now.
var ErrParkedFull = errors.New("the parked bucket is full")

// Parked holds calls whose person can't be sent to yet, in NATS KV. A key is
// the send's ledger key, a hash, so repeated calls share one entry. The value
// holds the user ID, to ask Milo what became of the person, but no message ID
// or address.
type Parked struct {
	kv     jetstream.KeyValue
	stream jetstream.Stream
	max    uint64
}

// parkedValue is the value of a parked key.
type parkedValue struct {
	User  string    `json:"user"`
	Track string    `json:"track"`
	At    time.Time `json:"at"`
}

// ParkedEntry is one parked call.
type ParkedEntry struct {
	Key string
	// User is the person's user ID, empty if the value can't be read or was
	// written before it held one.
	User string
	// Track is the RudderStack track name, empty if the value can't be read.
	Track string
	// At is when the call was first parked.
	At       time.Time
	Revision uint64
}

// OpenParked opens the parked bucket, which must exist.
func OpenParked(ctx context.Context, js jetstream.JetStream, bucket string) (*Parked, error) {
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		return nil, fmt.Errorf("opening KV bucket %s: %w", bucket, err)
	}
	// Removing an entry purges it from the bucket's stream.
	stream, err := js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		return nil, fmt.Errorf("opening the stream of KV bucket %s: %w", bucket, err)
	}
	return &Parked{kv: kv, stream: stream, max: MaxParked}, nil
}

// Bucket is the KV bucket the entries are in.
func (p *Parked) Bucket() jetstream.KeyValue { return p.kv }

// Park stores a call under its ledger key, and reports whether it is new. An
// entry already there keeps its time. It returns ErrParkedFull when there is
// no room.
func (p *Parked) Park(ctx context.Context, key, user, track string, at time.Time) (bool, error) {
	_, err := p.kv.Get(ctx, key)
	if err == nil {
		return false, nil
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, fmt.Errorf("reading a parked call: %w", err)
	}
	status, err := p.kv.Status(ctx)
	if err != nil {
		return false, fmt.Errorf("reading the parked bucket's size: %w", err)
	}
	if status.Values() >= p.max {
		return false, ErrParkedFull
	}
	value, err := json.Marshal(parkedValue{User: user, Track: track, At: at.UTC()})
	if err != nil {
		return false, err
	}
	_, err = p.kv.Create(ctx, key, value)
	var apiErr *jetstream.APIError
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, jetstream.ErrKeyExists):
		return false, nil
	case errors.As(err, &apiErr) && strings.Contains(apiErr.Description, "maximum bytes exceeded"):
		// NATS gives every failed store the same code, so only the text
		// tells a full bucket apart.
		return false, ErrParkedFull
	default:
		return false, fmt.Errorf("parking a call: %w", err)
	}
}

// List returns every entry, oldest first. An entry whose value can't be read
// is dated from when it was written, so it still expires and is counted.
func (p *Parked) List(ctx context.Context) ([]ParkedEntry, error) {
	ctx, cancel := context.WithTimeout(ctx, parkedListTimeout)
	defer cancel()
	watcher, err := p.kv.WatchAll(ctx, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, fmt.Errorf("listing parked calls: %w", err)
	}
	defer func() {
		_ = watcher.Stop()
		// The watcher blocks for ever on an update no one reads.
		go func() {
			for range watcher.Updates() {
			}
		}()
	}()
	var entries []ParkedEntry
	for {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("listing parked calls: %w", ctx.Err())
		case update, ok := <-watcher.Updates():
			if !ok {
				return nil, errors.New("listing parked calls: the listing was cut short")
			}
			if update == nil {
				return entries, nil
			}
			entry := ParkedEntry{Key: update.Key(), At: update.Created(), Revision: update.Revision()}
			var value parkedValue
			if err := json.Unmarshal(update.Value(), &value); err == nil && !value.At.IsZero() {
				entry.User, entry.Track, entry.At = value.User, value.Track, value.At
			}
			entries = append(entries, entry)
		}
	}
}

// Remove deletes exactly the revision listed, never a newer entry for the
// key. A KV delete or purge would leave a marker until the bucket's TTL, if it
// has one, and markers count against its limits; a stream purge leaves none.
func (p *Parked) Remove(ctx context.Context, entry ParkedEntry) error {
	err := p.stream.Purge(ctx,
		jetstream.WithPurgeSubject("$KV."+p.kv.Bucket()+"."+entry.Key),
		jetstream.WithPurgeSequence(entry.Revision+1))
	if err != nil {
		return fmt.Errorf("removing a parked call: %w", err)
	}
	return nil
}

// CheckPurge reports whether entries can be removed, without removing any:
// it purges a key no entry has, as theirs are hashes, and only below sequence
// 1, where there are no messages.
func (p *Parked) CheckPurge(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, parkedPurgeCheckTimeout)
	defer cancel()
	if err := p.stream.Purge(ctx,
		jetstream.WithPurgeSubject("$KV."+p.kv.Bucket()+".purge-check"),
		jetstream.WithPurgeSequence(1)); err != nil {
		return fmt.Errorf("checking that parked calls can be removed, which needs stream purge: %w", err)
	}
	return nil
}
