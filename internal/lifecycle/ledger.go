package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// StaleClaimAfter is how old a pending claim must be before it counts as
// sent. A process that claimed and then crashed may or may not have sent;
// a missed email is better than a duplicate, so after this the send is
// assumed to have happened.
const StaleClaimAfter = 5 * time.Minute

// unclearRetryFor is how long after a first unclear send the key may be claimed
// again to retry it: as long as RudderStack retries a call, and well within the
// 24 hours Resend keeps an Idempotency-Key.
const unclearRetryFor = 3 * time.Hour

// ClaimResult is the outcome of claiming a send.
type ClaimResult int

const (
	// Claimed means this caller may send.
	Claimed ClaimResult = iota
	// AlreadySent means the send happened before.
	AlreadySent
	// InFlight means another caller claimed it within StaleClaimAfter and
	// hasn't finished. The caller should retry later.
	InFlight
	// StaleClaim means a claim older than StaleClaimAfter never finished, or
	// an unclear send wasn't settled within unclearRetryFor. It is now
	// recorded as sent, and this send is skipped: possibly a miss.
	StaleClaim
)

// Claim is a held claim on a send.
type Claim struct {
	key      string
	revision uint64
	// unclearSince is when an earlier send under this key first ended
	// unclear, zero if none did.
	unclearSince time.Time
}

// unclear is the claim once its send ended unclear: Release then keeps the key
// on record, so events that follow still wait while the send is retried.
func (c Claim) unclear(now time.Time) Claim {
	if c.unclearSince.IsZero() {
		c.unclearSince = now.UTC()
	}
	return c
}

// ledgerEntry is the value of a sent key.
type ledgerEntry struct {
	State string    `json:"state"`
	At    time.Time `json:"at"`
	// UnclearSince is Claim.unclearSince.
	UnclearSince time.Time `json:"unclearSince,omitzero"`
}

const (
	statePending = "pending"
	stateSent    = "sent"
	// stateUnclear is a send that may have happened and may be claimed again.
	stateUnclear = "unclear"
)

// Ledger records which lifecycle events were sent to whom, in NATS KV, so
// RudderStack's retries and table rebuilds never send twice. Keys are
// SHA-256 hashes, so no user ID or message ID is stored in clear.
type Ledger struct {
	// Sent holds one key per (person, event, dedup key). It has no TTL:
	// once-only keys must last forever.
	Sent jetstream.KeyValue
	// Messages holds one key per RudderStack messageId seen, for 7 days.
	Messages jetstream.KeyValue
	// Now is the clock, for tests.
	Now func() time.Time
	// beforeSettle runs between reading a stale claim and settling it, for
	// tests.
	beforeSettle func()
}

func (l *Ledger) now() time.Time {
	if l.Now != nil {
		return l.Now()
	}
	return time.Now()
}

func hashKey(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// SendKey identifies a send in the ledger.
func SendKey(userID, event, dedupKey string) string {
	return hashKey("sent", userID, event, dedupKey)
}

// MessageSeen reports whether a call with this messageId finished before.
func (l *Ledger) MessageSeen(ctx context.Context, messageID string) (bool, error) {
	if messageID == "" {
		return false, nil
	}
	_, err := l.Messages.Get(ctx, hashKey("message", messageID))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, jetstream.ErrKeyNotFound):
		return false, nil
	default:
		return false, fmt.Errorf("reading the message ledger: %w", err)
	}
}

// RecordMessage records that a call with this messageId finished.
func (l *Ledger) RecordMessage(ctx context.Context, messageID string) error {
	if messageID == "" {
		return nil
	}
	_, err := l.Messages.Create(ctx, hashKey("message", messageID), []byte("1"))
	if err != nil && !errors.Is(err, jetstream.ErrKeyExists) {
		return fmt.Errorf("writing the message ledger: %w", err)
	}
	return nil
}

// FirstFailure records that a call with this messageId got an answer asking
// RudderStack to retry, and returns when that first happened.
func (l *Ledger) FirstFailure(ctx context.Context, messageID string) (time.Time, error) {
	key := hashKey("failed", messageID)
	now := l.now().UTC()
	if _, err := l.Messages.Create(ctx, key, []byte(now.Format(time.RFC3339Nano))); err == nil {
		return now, nil
	} else if !errors.Is(err, jetstream.ErrKeyExists) {
		return time.Time{}, fmt.Errorf("recording a failed attempt: %w", err)
	}
	entry, err := l.Messages.Get(ctx, key)
	if err != nil {
		return time.Time{}, fmt.Errorf("reading a failed attempt: %w", err)
	}
	first, err := time.Parse(time.RFC3339Nano, string(entry.Value()))
	if err != nil {
		return time.Time{}, fmt.Errorf("decoding a failed attempt: %w", err)
	}
	return first, nil
}

// MarkGaveUp records that the send was given up, and reports whether this
// was the first time, so each lost event is counted once.
func (l *Ledger) MarkGaveUp(ctx context.Context, sendKey string) (bool, error) {
	_, err := l.Messages.Create(ctx, hashKey("gaveup", sendKey), []byte("1"))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, jetstream.ErrKeyExists):
		return false, nil
	default:
		return false, fmt.Errorf("recording a give-up: %w", err)
	}
}

// Peek reads a send key without claiming it. inFlight means a claim that isn't
// stale yet, so the send may still happen.
func (l *Ledger) Peek(ctx context.Context, key string) (sent, inFlight bool, err error) {
	entry, err := l.Sent.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("reading a claim: %w", err)
	}
	var existing ledgerEntry
	if err := json.Unmarshal(entry.Value(), &existing); err != nil {
		return false, false, fmt.Errorf("decoding a claim: %w", err)
	}
	if existing.State == stateSent {
		return true, false, nil
	}
	return false, l.now().Sub(existing.At) < StaleClaimAfter, nil
}

// Claim takes the send key as pending. Only one caller can hold it, because
// the create is an atomic insert-if-absent.
func (l *Ledger) Claim(ctx context.Context, key string) (Claim, ClaimResult, error) {
	pending, err := json.Marshal(ledgerEntry{State: statePending, At: l.now().UTC()})
	if err != nil {
		return Claim{}, 0, err
	}
	// A key that changes between the failed create and the read is read
	// again; after three tries the caller is told to retry.
	for attempt := 0; attempt < 3; attempt++ {
		revision, err := l.Sent.Create(ctx, key, pending)
		if err == nil {
			return Claim{key: key, revision: revision}, Claimed, nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return Claim{}, 0, fmt.Errorf("claiming a send: %w", err)
		}
		entry, err := l.Sent.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return Claim{}, 0, fmt.Errorf("reading a claim: %w", err)
		}
		var existing ledgerEntry
		if err := json.Unmarshal(entry.Value(), &existing); err != nil {
			return Claim{}, 0, fmt.Errorf("decoding a claim: %w", err)
		}
		if existing.State == stateSent {
			return Claim{}, AlreadySent, nil
		}
		if existing.State == stateUnclear && l.now().Sub(existing.UnclearSince) < unclearRetryFor {
			claim, err := l.reclaim(ctx, key, existing.UnclearSince, entry.Revision())
			if errors.Is(err, jetstream.ErrKeyExists) {
				continue
			}
			return claim, Claimed, err
		}
		if existing.State != stateUnclear && l.now().Sub(existing.At) < StaleClaimAfter {
			return Claim{}, InFlight, nil
		}
		if l.beforeSettle != nil {
			l.beforeSettle()
		}
		// Record the stale claim as sent, so it is counted once.
		sent, _ := json.Marshal(ledgerEntry{State: stateSent, At: existing.At})
		if _, err := l.Sent.Update(ctx, key, sent, entry.Revision()); err != nil {
			if errors.Is(err, jetstream.ErrKeyExists) {
				// The key changed since it was read: settled, released or
				// claimed again. Read it once more on the next attempt.
				continue
			}
			return Claim{}, 0, fmt.Errorf("settling a stale claim: %w", err)
		}
		return Claim{}, StaleClaim, nil
	}
	return Claim{}, InFlight, nil
}

// reclaim takes a key whose send ended unclear, to retry it. It fails with
// ErrKeyExists if the key changed since revision.
func (l *Ledger) reclaim(ctx context.Context, key string, since time.Time, revision uint64) (Claim, error) {
	pending, err := json.Marshal(ledgerEntry{State: statePending, At: l.now().UTC(), UnclearSince: since})
	if err != nil {
		return Claim{}, err
	}
	revision, err = l.Sent.Update(ctx, key, pending, revision)
	if err != nil {
		return Claim{}, fmt.Errorf("claiming an unclear send again: %w", err)
	}
	return Claim{key: key, revision: revision, unclearSince: since}, nil
}

// MarkSent records that the claimed send happened.
func (l *Ledger) MarkSent(ctx context.Context, claim Claim) error {
	sent, err := json.Marshal(ledgerEntry{State: stateSent, At: l.now().UTC()})
	if err != nil {
		return err
	}
	if _, err := l.Sent.Update(ctx, claim.key, sent, claim.revision); err != nil {
		return fmt.Errorf("marking a send as sent: %w", err)
	}
	return nil
}

// Release gives up a claim whose send failed, so a retry can send. If a send
// under the key ended unclear, now or before, the key stays on record as that.
func (l *Ledger) Release(ctx context.Context, claim Claim) error {
	if !claim.unclearSince.IsZero() {
		unclear, err := json.Marshal(ledgerEntry{
			State: stateUnclear, At: l.now().UTC(), UnclearSince: claim.unclearSince,
		})
		if err != nil {
			return err
		}
		if _, err := l.Sent.Update(ctx, claim.key, unclear, claim.revision); err != nil {
			return fmt.Errorf("releasing a claim: %w", err)
		}
		return nil
	}
	if err := l.Sent.Delete(ctx, claim.key, jetstream.LastRevision(claim.revision)); err != nil {
		return fmt.Errorf("releasing a claim: %w", err)
	}
	return nil
}
