package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const fiveMinutes = 5 * time.Minute

var doneKey = SendKey(userID, EventPaymentStepDone, onceKey)

func track(event, id string) Call {
	return Call{Type: callTrack, Event: event, UserID: userID, MessageID: id}
}

// sentAt is an event Resend got, and when.
type sentAt struct {
	event string
	at    time.Time
}

// timeline notes when Resend got each event of a harness.
type timeline struct {
	h    *harness
	seen []sentAt
}

// note records the sends since the last note as having happened now.
func (tl *timeline) note() {
	tl.h.resend.mu.Lock()
	defer tl.h.resend.mu.Unlock()
	for _, send := range tl.h.resend.sends[len(tl.seen):] {
		tl.seen = append(tl.seen, sentAt{fmt.Sprint(send.body["event"]), tl.h.now})
	}
}

func (tl *timeline) process(t *testing.T, call Call, want Outcome) {
	t.Helper()
	if got := tl.h.process(t, call); got != want {
		t.Fatalf("%s: got %s, want %s", call.Event, got, want)
	}
	tl.note()
}

// run sweeps every minute for d.
func (tl *timeline) run(d time.Duration) {
	for end := tl.h.now.Add(d); tl.h.now.Before(end); {
		tl.h.now = tl.h.now.Add(time.Minute)
		tl.h.sweep()
		tl.note()
	}
}

// expect fails unless exactly these events were sent, in order, each at least
// five minutes after the one before, and nothing is left parked.
func (tl *timeline) expect(t *testing.T, events ...string) {
	t.Helper()
	got := make([]string, 0, len(tl.seen))
	for i, send := range tl.seen {
		got = append(got, send.event)
		if i > 0 && send.at.Sub(tl.seen[i-1].at) < fiveMinutes {
			t.Errorf("%s was sent %s after %s", send.event, send.at.Sub(tl.seen[i-1].at), tl.seen[i-1].event)
		}
	}
	if !slices.Equal(got, events) {
		t.Fatalf("sent %v, want %v", got, events)
	}
	tl.h.expectParked(t, 0)
}

// Everything waited for the person's approval, in any order.
func TestOrder_AllHeld(t *testing.T) {
	calls := []string{"Signed Up", "Default Payment Method Saved", "Proxy Added"}
	for _, order := range [][]int{{0, 1, 2}, {1, 0, 2}, {2, 1, 0}} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprint(order, " restart ", restart), func(t *testing.T) {
				h := newGiveUpHarness(t)
				h.approve(contacts{})
				tl := &timeline{h: h}
				for _, i := range order {
					tl.process(t, track(calls[i], fmt.Sprint("m-", i)), OutcomeParked)
					h.now = h.now.Add(time.Second)
				}
				h.approve(contacts{userID: "contact-1"})
				for range 20 {
					if restart {
						h.restart(t)
					}
					tl.run(time.Minute)
				}
				tl.expect(t, EventSignedUp, EventPaymentStepDone, EventResourceCreated)
			})
		}
	}
}

func TestOrder_OneHeld(t *testing.T) {
	t.Run("the sign-up is parked and its person just became ready", func(t *testing.T) {
		h := newParkedHarness(t)
		h.approve(contacts{userID: "contact-1"})
		tl := &timeline{h: h}
		tl.process(t, track("Invitation Accepted", "m-2"), OutcomeParked)
		tl.run(10 * time.Minute)
		tl.expect(t, EventSignedUp, EventPaymentStepDone)
	})
	t.Run("the sign-up was just sent", func(t *testing.T) {
		h := newGiveUpHarness(t)
		h.processor.ReadyUsers = contacts{userID: "contact-1"}
		tl := &timeline{h: h}
		tl.process(t, signedUpCall("m-1"), OutcomeSent)
		h.now = h.now.Add(fiveMinutes - time.Second)
		tl.process(t, track("Invoice Terms Applied", "m-2"), OutcomeParked)
		tl.process(t, track("Default Payment Method Saved", "m-3"), OutcomeAlreadyParked)
		tl.run(10 * time.Minute)
		tl.expect(t, EventSignedUp, EventPaymentStepDone)
		if via := h.resend.sends[1].body["payload"].(map[string]any)["via"]; via != "invoice_terms" {
			t.Fatalf("via = %v, want the first one", via)
		}
		// A repeat on a later day sends nothing.
		h.now = h.now.Add(24 * time.Hour)
		tl.process(t, track("Default Payment Method Saved", "m-4"), OutcomeDuplicate)
	})
	t.Run("the sign-up was sent long enough ago", func(t *testing.T) {
		h := newGiveUpHarness(t)
		tl := &timeline{h: h}
		tl.process(t, signedUpCall("m-1"), OutcomeSent)
		h.now = h.now.Add(followGap)
		tl.process(t, track("Default Payment Method Saved", "m-2"), OutcomeSent)
		tl.expect(t, EventSignedUp, EventPaymentStepDone)
	})
}

// RudderStack delivers the sign-up late, up to its retry window.
func TestOrder_DoneFirst(t *testing.T) {
	for _, late := range []time.Duration{time.Minute, 2*time.Hour + 58*time.Minute} {
		h := newGiveUpHarness(t)
		h.processor.ReadyUsers = contacts{userID: "contact-1"}
		tl := &timeline{h: h}
		tl.process(t, track("Default Payment Method Saved", "m-1"), OutcomeParked)
		tl.process(t, track("Proxy Added", "m-2"), OutcomeParked)
		tl.run(late)
		tl.process(t, signedUpCall("m-3"), OutcomeSent)
		tl.run(20 * time.Minute)
		tl.expect(t, EventSignedUp, EventPaymentStepDone, EventResourceCreated)
	}
}

func TestOrder_SignUpNeverArrives(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.ReadyUsers = contacts{userID: "contact-1"}
	tl := &timeline{h: h}
	tl.process(t, track("Default Payment Method Saved", "m-1"), OutcomeParked)
	tl.run(signUpWait - time.Minute)
	if len(tl.seen) != 0 {
		t.Fatalf("sent %v before the wait was over", tl.seen)
	}
	tl.run(time.Minute)
	tl.expect(t, EventPaymentStepDone)
	// A sign-up later still is not lost.
	h.now = h.now.Add(time.Hour)
	tl.process(t, signedUpCall("m-2"), OutcomeSent)
	tl.expect(t, EventPaymentStepDone, EventSignedUp)
}

func TestOrder_ResourceAfterDone(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.ReadyUsers = contacts{userID: "contact-1"}
	tl := &timeline{h: h}
	// Without a payment step on record a resource doesn't wait.
	tl.process(t, track("Domain Added", "m-1"), OutcomeSent)
	h.now = h.now.Add(fiveMinutes)
	tl.process(t, signedUpCall("m-2"), OutcomeSent)
	h.now = h.now.Add(followGap)
	tl.process(t, track("Default Payment Method Saved", "m-3"), OutcomeSent)
	tl.process(t, track("Proxy Added", "m-4"), OutcomeParked)
	tl.run(followGap + fiveMinutes + time.Minute)
	tl.process(t, track("Tunnel Added", "m-5"), OutcomeSent)
	tl.expect(t, EventResourceCreated, EventSignedUp, EventPaymentStepDone, EventResourceCreated, EventResourceCreated)
}

// A sign-up claimed by a process that crashed may have been sent up to
// sendTimeout after the claim.
func TestOrder_UnfinishedSignUp(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.ReadyUsers = contacts{userID: "contact-1"}
	if _, _, err := h.processor.Ledger.Claim(context.Background(), signUpKey); err != nil {
		t.Fatal(err)
	}
	tl := &timeline{h: h}
	h.now = h.now.Add(fiveMinutes + sendTimeout - time.Second)
	tl.process(t, track("Default Payment Method Saved", "m-1"), OutcomeParked)
	h.now = h.now.Add(time.Second)
	h.sweep()
	tl.note()
	tl.expect(t, EventPaymentStepDone)
}

// A held event waits past the 14 days rather than count as lost.
func TestOrder_HeldDoesNotExpire(t *testing.T) {
	h := newParkedHarness(t)
	tl := &timeline{h: h}
	tl.process(t, track("Default Payment Method Saved", "m-2"), OutcomeParked)
	h.now = h.now.Add(ParkedFor - 2*time.Minute)
	h.approve(contacts{userID: "contact-1"})
	tl.run(10 * time.Minute)
	tl.expect(t, EventSignedUp, EventPaymentStepDone)
	if h.misses(OutcomeParkedExpired) != 0 {
		t.Fatal("a held event was counted as lost")
	}
}

// brokenStream is a bucket whose leader can't be read.
type brokenStream struct{ jetstream.Stream }

func (brokenStream) GetLastMsgForSubject(context.Context, string) (*jetstream.RawStreamMsg, error) {
	return nil, errors.New("no leader")
}

func TestOrder_NothingIsSentWhenItCannotBeChecked(t *testing.T) {
	for name, breakIt := range map[string]func(*Order){
		"parked": func(o *Order) { o.parked.stream = brokenStream{} },
		"ledger": func(o *Order) { o.sent.stream = brokenStream{} },
	} {
		t.Run(name, func(t *testing.T) {
			h := newGiveUpHarness(t)
			h.processor.ReadyUsers = contacts{userID: "contact-1"}
			done := track("Default Payment Method Saved", "m-1")
			working := *h.processor.Order
			breakIt(h.processor.Order)
			for _, call := range []Call{done, track("Proxy Added", "m-2")} {
				if got := h.process(t, call); got != OutcomeLedgerUnavailable || got.HTTPStatus() != http.StatusServiceUnavailable {
					t.Fatalf("%s: got %s, want a retry", call.Event, got)
				}
			}
			h.processor.Order = &working
			if got := h.process(t, done); got != OutcomeParked {
				t.Fatalf("got %s, want parked", got)
			}
			broken := working
			breakIt(&broken)
			h.processor.Order = &broken
			h.now = h.now.Add(signUpWait)
			h.sweep()
			h.expectParked(t, 1)
			if h.resend.count() != 0 {
				t.Fatalf("sent %d events", h.resend.count())
			}
			h.processor.Order = &working
			h.sweep()
			h.expectParked(t, 0)
			if h.resend.count() != 1 {
				t.Fatalf("sent %d events once it could be checked, want 1", h.resend.count())
			}
		})
	}
}

// meanwhile runs do during the lookup, between the two order checks.
type meanwhile struct {
	contacts
	do func()
}

func (m meanwhile) Lookup(ctx context.Context, user string) (string, bool, error) {
	m.do()
	return m.contacts.Lookup(ctx, user)
}

// Another process claims the other event between this one's check and claim.
func TestOrder_ClaimedMeanwhile(t *testing.T) {
	proxyKey := SendKey(userID, EventResourceCreated, "kind:proxy")
	for name, tc := range map[string]struct {
		call  string
		other string
	}{
		"a resource sees payment_step.done": {"Proxy Added", doneKey},
		"payment_step.done sees a resource": {"Default Payment Method Saved", proxyKey},
	} {
		t.Run(name, func(t *testing.T) {
			h := newGiveUpHarness(t)
			tl := &timeline{h: h}
			tl.process(t, signedUpCall("m-1"), OutcomeSent)
			h.now = h.now.Add(followGap)
			ready := contacts{userID: "contact-1"}
			h.processor.ReadyUsers = ready
			h.processor.Contacts = meanwhile{ready, func() {
				if _, _, err := h.processor.Ledger.Claim(context.Background(), tc.other); err != nil {
					t.Error(err)
				}
			}}
			tl.process(t, track(tc.call, "m-2"), OutcomeParked)
			if len(tl.seen) != 1 {
				t.Fatalf("sent %v", tl.seen)
			}
			// It isn't lost, and is sent once.
			h.approve(ready)
			tl.run(10 * time.Minute)
			if len(tl.seen) != 2 {
				t.Fatalf("sent %v, want the held event once", tl.seen)
			}
			h.expectParked(t, 0)
		})
	}
}

// With the clock standing still, a resource may beat payment_step.done but
// never follow it.
func TestOrder_ConcurrentDoneAndResource(t *testing.T) {
	h := newGiveUpHarness(t)
	people := contacts{}
	for i := range 20 {
		people[fmt.Sprint("user-", i)] = fmt.Sprint("contact-", i)
	}
	h.approve(people)
	for user := range people {
		h.process(t, Call{Type: callTrack, Event: "Signed Up", UserID: user})
	}
	h.now = h.now.Add(followGap)
	var wg sync.WaitGroup
	for user := range people {
		for _, event := range []string{"Default Payment Method Saved", "Proxy Added"} {
			wg.Go(func() { h.process(t, Call{Type: callTrack, Event: event, UserID: user}) })
		}
	}
	wg.Go(h.sweep)
	wg.Wait()
	done := map[any]bool{}
	for _, send := range h.resend.sends {
		contact := send.body["contact_id"]
		switch send.body["event"] {
		case EventPaymentStepDone:
			done[contact] = true
		case EventResourceCreated:
			if done[contact] {
				t.Errorf("%v got a resource right after payment_step.done", contact)
			}
		}
	}
	for range 20 {
		h.now = h.now.Add(time.Minute)
		h.sweep()
	}
	h.expectParked(t, 0)
	if h.resend.count() != 3*len(people) {
		t.Fatalf("sent %d events, want %d", h.resend.count(), 3*len(people))
	}
}

// Nobody outside the limit, and no made-up user, is parked by the hold.
func TestOrder_HoldComesAfterTheRecipientChecks(t *testing.T) {
	done := track("Default Payment Method Saved", "m-1")
	h := newGiveUpHarness(t)
	h.processor.Contacts = existing{}
	if got := h.process(t, done); got != OutcomeNoUser {
		t.Fatalf("made-up user: got %s", got)
	}
	h.processor.Contacts = outsideLimit{}
	if got := h.process(t, done); got != OutcomeRecipientNotAllowed {
		t.Fatalf("outside the limit: got %s", got)
	}
	h.expectParked(t, 0)

	// Someone who leaves the limit while held gets nothing.
	h.approve(contacts{userID: "contact-1"})
	if got := h.process(t, done); got != OutcomeParked {
		t.Fatalf("got %s, want parked", got)
	}
	h.processor.Contacts = outsideLimit{}
	h.now = h.now.Add(signUpWait)
	h.sweep()
	h.expectParked(t, 0)
	if h.resend.count() != 0 {
		t.Fatal("sent to someone outside the limit")
	}
}

type outsideLimit struct{}

func (outsideLimit) Lookup(context.Context, string) (string, bool, error) {
	return "", false, ErrRecipientNotAllowed
}

// newUnclearHarness is a harness that retries unclear sends, and whose sends
// get these answers first.
func newUnclearHarness(t *testing.T, statuses ...int) (*harness, *timeline) {
	t.Helper()
	h := newGiveUpHarness(t)
	h.approve(contacts{userID: "contact-1"})
	h.resend.statuses = statuses
	h.processor.RetryAmbiguous = true
	return h, &timeline{h: h}
}

// An unclear payment_step.done counts as sent even when unclear sends are
// retried, and so does an unclear sign-up when they aren't.
func TestOrder_UnclearSendCountsAsSent(t *testing.T) {
	h, tl := newUnclearHarness(t, http.StatusInternalServerError, http.StatusInternalServerError)
	h.processor.RetryAmbiguous = false
	tl.process(t, signedUpCall("m-1"), OutcomeAmbiguous)
	tl.process(t, signedUpCall("m-1"), OutcomeDuplicate)
	h.processor.RetryAmbiguous = true
	h.now = h.now.Add(followGap)
	tl.process(t, track("Invitation Accepted", "m-2"), OutcomeAmbiguous)
	tl.process(t, track("Proxy Added", "m-4"), OutcomeParked)
	tl.run(followGap + time.Minute)
	tl.expect(t, EventResourceCreated)
	if got := h.misses(OutcomeAmbiguous); got != 2 {
		t.Fatalf("%v ambiguous misses, want 2", got)
	}
}

// RudderStack's retry of an unclear sign-up is sent under the same key, and
// payment_step.done waits for it, however long it has waited before.
func TestOrder_UnclearSignUpIsRetriedFirst(t *testing.T) {
	const unclear = http.StatusInternalServerError
	for name, waited := range map[string]time.Duration{"done comes after": -1, "done waited 3 hours": signUpWait - time.Minute} {
		t.Run(name, func(t *testing.T) {
			h, tl := newUnclearHarness(t, unclear, unclear)
			done := track("Default Payment Method Saved", "m-2")
			if waited > 0 {
				tl.process(t, done, OutcomeParked)
				tl.run(waited)
			}
			tl.process(t, signedUpCall("m-1"), OutcomeResendError)
			if waited < 0 {
				tl.process(t, done, OutcomeParked)
			}
			tl.run(time.Hour)
			h.restart(t)
			h.processor.RetryAmbiguous = true
			tl.process(t, signedUpCall("m-1"), OutcomeResendError)
			tl.run(50 * time.Minute)
			tl.process(t, signedUpCall("m-1"), OutcomeSent)
			tl.process(t, signedUpCall("m-1"), OutcomeDuplicate)
			tl.run(followGap + time.Minute)
			tl.expect(t, EventSignedUp, EventPaymentStepDone)
			if key := h.resend.sends[0].idempotencyKey; key != SendKey(userID, EventSignedUp, onceKey) {
				t.Errorf("Idempotency-Key = %s", key)
			}
			if got := h.misses(OutcomeAmbiguous); got != 0 {
				t.Errorf("%v ambiguous misses, want none", got)
			}
		})
	}
}

// A retry that fails another way leaves the sign-up on record as unclear, and
// its parked copy is sent by the sweep.
func TestOrder_UnclearSignUpThenRateLimited(t *testing.T) {
	_, tl := newUnclearHarness(t, http.StatusInternalServerError, http.StatusTooManyRequests)
	tl.process(t, signedUpCall("m-1"), OutcomeResendError)
	tl.process(t, track("Default Payment Method Saved", "m-2"), OutcomeParked)
	tl.process(t, signedUpCall("m-1"), OutcomeParked)
	entry, found, err := tl.h.processor.Order.ledgerEntry(context.Background(), SendKey(userID, EventSignedUp, onceKey))
	if err != nil || !found || entry.State != stateUnclear {
		t.Fatalf("ledger has %+v, %v, %v; want it unclear", entry, found, err)
	}
	tl.run(20 * time.Minute)
	tl.expect(t, EventSignedUp, EventPaymentStepDone)
}

// Once retries are over, no copy of the sign-up is sent, so it can neither
// follow payment_step.done nor outlast the Idempotency-Key.
func TestOrder_UnclearSignUpNeverSettled(t *testing.T) {
	h, tl := newUnclearHarness(t, http.StatusInternalServerError)
	tl.process(t, signedUpCall("m-1"), OutcomeResendError)
	tl.process(t, track("Default Payment Method Saved", "m-2"), OutcomeParked)
	tl.run(unclearRetryFor + 5*time.Minute)
	if len(tl.seen) != 0 {
		t.Fatalf("sent %v while the sign-up could still be retried", tl.seen)
	}
	tl.run(2 * time.Minute)
	tl.expect(t, EventPaymentStepDone)
	tl.process(t, signedUpCall("m-3"), OutcomeStaleClaim)
	tl.process(t, signedUpCall("m-4"), OutcomeDuplicate)
	tl.expect(t, EventPaymentStepDone)
	if got := h.misses(OutcomeStaleClaim); got != 1 {
		t.Fatalf("%v stale claims, want 1", got)
	}
}

// Only one of several retries at once claims an unclear sign-up.
func TestOrder_UnclearSignUpIsClaimedOnce(t *testing.T) {
	h, tl := newUnclearHarness(t, http.StatusInternalServerError)
	tl.process(t, signedUpCall("m-1"), OutcomeResendError)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() { h.processor.Process(context.Background(), h.log, signedUpCall("m-1")) })
	}
	wg.Wait()
	tl.note()
	tl.expect(t, EventSignedUp)
}

// An event that fails in a way a retry can fix is parked if others follow it,
// so they still see it coming.
func TestOrder_FailedFirstEventIsParked(t *testing.T) {
	ready := contacts{userID: "contact-1"}
	for name, fail := range map[string]func(*harness){
		"rate limited": func(h *harness) { h.resend.statuses = []int{http.StatusTooManyRequests} },
		"not sent":     func(h *harness) { h.resend.statuses = []int{http.StatusUnauthorized} },
		"contact read limited": func(h *harness) {
			h.processor.Contacts = erroringLookup{err: fmt.Errorf("%w: the share is used up", ErrRateLimited)}
		},
		"lookup failed": func(h *harness) { h.processor.Contacts = failingLookup{} },
	} {
		t.Run(name, func(t *testing.T) {
			h := newGiveUpHarness(t)
			tl := &timeline{h: h}
			fail(h)
			tl.process(t, signedUpCall("m-1"), OutcomeParked)
			h.approve(ready)
			// Long after RudderStack would have stopped retrying.
			h.now = h.now.Add(signUpWait)
			tl.process(t, track("Default Payment Method Saved", "m-2"), OutcomeParked)
			tl.run(followGap + time.Minute)
			tl.run(followGap + time.Minute)
			tl.expect(t, EventSignedUp, EventPaymentStepDone)

			h = newGiveUpHarness(t)
			tl = &timeline{h: h}
			tl.process(t, signedUpCall("m-1"), OutcomeSent)
			h.now = h.now.Add(followGap)
			fail(h)
			tl.process(t, track("Default Payment Method Saved", "m-2"), OutcomeParked)
			h.approve(ready)
			tl.process(t, track("Proxy Added", "m-3"), OutcomeParked)
			tl.run(followGap + 2*time.Minute)
			tl.expect(t, EventSignedUp, EventPaymentStepDone, EventResourceCreated)
		})
	}
}

// hungLookup fails once the caller's time is up.
type hungLookup struct{ hangUp context.CancelFunc }

func (l hungLookup) Lookup(ctx context.Context, _ string) (string, bool, error) {
	l.hangUp()
	return "", false, ctx.Err()
}

// A lookup that used up the call's time still leaves the event on record.
func TestOrder_ParkedAfterTheCallsTimeRanOut(t *testing.T) {
	h := newGiveUpHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	h.processor.Contacts = hungLookup{cancel}
	if got := h.processor.Process(ctx, h.log, signedUpCall("m-1")); got != OutcomeParked {
		t.Fatalf("got %s, want parked", got)
	}
	h.expectParked(t, 1)
}

// hungKV never answers a read.
type hungKV struct{ jetstream.KeyValue }

func (hungKV) Get(ctx context.Context, _ string) (jetstream.KeyValueEntry, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A parked bucket that hangs takes no time from releasing the claim, so the
// event can still be sent.
func TestOrder_HungParkingReleasesTheClaim(t *testing.T) {
	t.Parallel() // it waits out ledgerWriteTimeout
	h := newHarness(t, http.StatusUnauthorized)
	kv := h.processor.Parked.kv
	h.processor.Parked.kv = hungKV{kv}
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeNotSent {
		t.Fatalf("got %s, want not_sent", got)
	}
	h.processor.Parked.kv = kv
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeSent || h.misses(missReleaseFailed) != 0 {
		t.Fatalf("retry: got %s, %v claims not released", got, h.misses(missReleaseFailed))
	}
}
