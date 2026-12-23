package lifecycle

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

const testGiveUpAfter = 2 * time.Hour

func newGiveUpHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	h.processor.GiveUpAfter = testGiveUpAfter
	h.processor.Now = func() time.Time { return h.now }
	h.processor.People = approved{}
	return h
}

func (h *harness) gaveUp(outcome Outcome) float64 {
	return testutil.ToFloat64(h.metrics.GaveUp.WithLabelValues(string(outcome)))
}

// A call that keeps failing is retried until GiveUpAfter has passed since its
// first failure, then answered 200 and counted once as a miss.
func TestGiveUp_AfterTheWindowCountsOnce(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.Contacts = noUser
	call := signedUpCall("m-1")

	for _, step := range []time.Duration{0, time.Hour, time.Hour - time.Second} {
		h.now = h.now.Add(step)
		if got := h.process(t, call); got != OutcomeNoUser {
			t.Fatalf("within the window: got %s", got)
		}
	}
	h.now = h.now.Add(time.Second)
	got := h.process(t, call)
	if got != OutcomeGaveUp || got.HTTPStatus() != http.StatusOK {
		t.Fatalf("after the window: got %s (%d)", got, got.HTTPStatus())
	}
	if h.misses(OutcomeGaveUp) != 1 || h.gaveUp(OutcomeNoUser) != 1 {
		t.Fatalf("misses{gave_up} = %v, gave_up{no_user} = %v", h.misses(OutcomeGaveUp), h.gaveUp(OutcomeNoUser))
	}
	// A later copy is a duplicate, not a second loss.
	if got := h.process(t, call); got != OutcomeDuplicate || h.misses(OutcomeGaveUp) != 1 {
		t.Fatalf("later copy: got %s, misses %v", got, h.misses(OutcomeGaveUp))
	}
}

// A call RudderStack received long ago, arriving for the first time after a
// backlog, still gets its full window of attempts.
func TestGiveUp_OldCallArrivingLateStillGetsAttempts(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.Contacts = noUser
	call := signedUpCall("m-1")
	call.ReceivedAt = h.now.Add(-10 * time.Hour).Format(time.RFC3339Nano)
	if got := h.process(t, call); got != OutcomeNoUser {
		t.Fatalf("first attempt: got %s, want a retry", got)
	}
	h.now = h.now.Add(time.Hour)
	if got := h.process(t, call); got != OutcomeNoUser {
		t.Fatalf("an hour later: got %s, want a retry", got)
	}
}

// A claim in flight is never given up: if the other attempt sends, the
// retry finds it sent, and nothing counts a loss.
func TestGiveUp_ClaimInFlightThatTheOtherAttemptSends(t *testing.T) {
	h := newGiveUpHarness(t)
	ctx := context.Background()
	claim, _, err := h.processor.Ledger.Claim(ctx, SendKey(userID, EventSignedUp, onceKey))
	if err != nil {
		t.Fatal(err)
	}
	call := signedUpCall("m-1")
	call.ReceivedAt = h.now.Add(-3 * time.Hour).Format(time.RFC3339Nano)
	h.now = h.now.Add(time.Minute)
	if got := h.process(t, call); got != OutcomeInFlight {
		t.Fatalf("got %s, want in_flight", got)
	}
	if err := h.processor.Ledger.MarkSent(ctx, claim); err != nil {
		t.Fatal(err)
	}
	h.now = h.now.Add(3 * time.Hour)
	if got := h.process(t, call); got != OutcomeDuplicate {
		t.Fatalf("got %s, want duplicate", got)
	}
	if h.misses(OutcomeGaveUp) != 0 || h.misses(OutcomeStaleClaim) != 0 {
		t.Fatalf("a sent event was counted as lost")
	}
}

// A claim whose holder died is counted once, as stale_claim, never also as
// gave_up.
func TestGiveUp_LostClaimIsCountedOnce(t *testing.T) {
	h := newGiveUpHarness(t)
	if _, _, err := h.processor.Ledger.Claim(context.Background(), SendKey(userID, EventSignedUp, onceKey)); err != nil {
		t.Fatal(err)
	}
	call := signedUpCall("m-1")
	h.now = h.now.Add(time.Minute)
	if got := h.process(t, call); got != OutcomeInFlight {
		t.Fatalf("got %s, want in_flight", got)
	}
	h.now = h.now.Add(3 * time.Hour)
	if got := h.process(t, call); got != OutcomeStaleClaim {
		t.Fatalf("got %s, want stale_claim", got)
	}
	h.process(t, call)
	if h.misses(OutcomeStaleClaim) != 1 || h.misses(OutcomeGaveUp) != 0 {
		t.Fatalf("stale %v, gave_up %v; want 1 and 0", h.misses(OutcomeStaleClaim), h.misses(OutcomeGaveUp))
	}
}

// With the ledger down, a call is aged from when RudderStack received it,
// answered 200 and counted. Without receivedAt it is retried as before, and
// the gap is counted.
func TestGiveUp_LedgerDown(t *testing.T) {
	h := newGiveUpHarness(t)
	h.nats.Shutdown()

	old := signedUpCall("m-1")
	old.ReceivedAt = h.now.Add(-3 * time.Hour).Format(time.RFC3339Nano)
	if got := h.process(t, old); got != OutcomeGaveUp || h.gaveUp(OutcomeLedgerUnavailable) != 1 {
		t.Fatalf("old call: got %s, gave_up{ledger_unavailable} %v", got, h.gaveUp(OutcomeLedgerUnavailable))
	}

	recent := signedUpCall("m-2")
	recent.ReceivedAt = h.now.Add(-time.Minute).Format(time.RFC3339Nano)
	if got := h.process(t, recent); got != OutcomeLedgerUnavailable {
		t.Fatalf("recent call: got %s", got)
	}

	if got := h.process(t, signedUpCall("m-3")); got != OutcomeLedgerUnavailable {
		t.Fatalf("no receivedAt: got %s", got)
	}
	if testutil.ToFloat64(h.metrics.Untracked) != 1 {
		t.Fatalf("untracked = %v, want 1", testutil.ToFloat64(h.metrics.Untracked))
	}
}

// RudderStack retries a 429 until the job's retention runs out, so a rate
// limited call is never given up. Its first answer still starts the clock.
func TestGiveUp_RateLimitedIsNeverGivenUpButStartsTheClock(t *testing.T) {
	h := newGiveUpHarness(t)
	h.resend.mu.Lock()
	h.resend.statuses = []int{http.StatusTooManyRequests, http.StatusTooManyRequests}
	h.resend.mu.Unlock()
	call := signedUpCall("m-1")
	if got := h.process(t, call); got != OutcomeRateLimited {
		t.Fatalf("got %s", got)
	}
	h.now = h.now.Add(3 * time.Hour)
	if got := h.process(t, call); got != OutcomeRateLimited {
		t.Fatalf("a 429 past the window: got %s, want rate_limited", got)
	}
	// The next failure is a 5xx, and the clock started at the first 429.
	h.processor.Contacts = noUser
	if got := h.process(t, call); got != OutcomeGaveUp {
		t.Fatalf("got %s, want gave_up", got)
	}
}

// Several calls for one event, all failing, count one lost event.
func TestGiveUp_OneEventCountedOnceAcrossCalls(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.Contacts = noUser
	calls := []Call{signedUpCall("m-1"), signedUpCall("m-2")}
	for _, call := range calls {
		h.process(t, call)
	}
	h.now = h.now.Add(testGiveUpAfter)
	if got := h.process(t, calls[0]); got != OutcomeGaveUp {
		t.Fatalf("first: got %s", got)
	}
	if got := h.process(t, calls[1]); got != OutcomeGaveUpAgain || got.HTTPStatus() != http.StatusOK {
		t.Fatalf("second: got %s", got)
	}
	if h.misses(OutcomeGaveUp) != 1 {
		t.Fatalf("misses{gave_up} = %v, want 1", h.misses(OutcomeGaveUp))
	}
}

// A claim still in flight when the window has passed is not given up: the
// other attempt may send it.
func TestGiveUp_ClaimInFlightPastTheWindowIsNotGivenUp(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.Contacts = noUser
	call := signedUpCall("m-1")
	// Start the clock with a failure, well before the claim.
	if got := h.process(t, call); got != OutcomeNoUser {
		t.Fatalf("got %s", got)
	}
	h.now = h.now.Add(3 * time.Hour)
	if _, _, err := h.processor.Ledger.Claim(context.Background(), SendKey(userID, EventSignedUp, onceKey)); err != nil {
		t.Fatal(err)
	}
	h.processor.Contacts = contacts{userID: "contact-1"}
	if got := h.process(t, call); got != OutcomeInFlight {
		t.Fatalf("got %s, want in_flight past the window", got)
	}
	if h.misses(OutcomeGaveUp) != 0 {
		t.Fatal("a claim in flight was given up")
	}
}

// noUser finds no User, which is retried rather than parked.
var noUser = erroringLookup{err: ErrUserNotFound}

// erroringLookup fails every lookup with err.
type erroringLookup struct{ err error }

func (e erroringLookup) Lookup(context.Context, string) (string, bool, error) {
	return "", false, e.err
}

// A rate limited read of the Resend contact is a 429: retried, and never
// given up, however long it lasts.
func TestGiveUp_RateLimitedContactReadIsNeverGivenUp(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.Contacts = erroringLookup{err: fmt.Errorf("%w: the share is used up", ErrRateLimited)}
	call := signedUpCall("m-1")
	for range 2 {
		if got := h.process(t, call); got != OutcomeRateLimited || got.HTTPStatus() != http.StatusTooManyRequests {
			t.Fatalf("got %s", got)
		}
		h.now = h.now.Add(3 * time.Hour)
	}
	if h.misses(OutcomeGaveUp) != 0 {
		t.Fatal("a rate limited read was given up")
	}
}

// A failed Resend read is logged as one, with Resend's status and name only.
func TestProcess_ResendReadFailureIsLoggedSafely(t *testing.T) {
	h := newHarness(t)
	h.processor.Contacts = erroringLookup{err: fmt.Errorf("%w: %w", ErrResendRead,
		&statusError{Status: http.StatusForbidden, Name: "restricted_api_key"})}
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeLookupError {
		t.Fatalf("got %s", got)
	}
	logs := h.logs.String()
	if !strings.Contains(logs, `"source"="resend"`) || !strings.Contains(logs, "403 restricted_api_key") {
		t.Fatalf("the Resend failure is not logged with its source and status:\n%s", logs)
	}
}
