package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// signUpKey is the ledger key of userID's sign-up.
var signUpKey = SendKey(userID, EventSignedUp, onceKey)

// parked lists what is parked, and fails if the stream holds anything else,
// such as a delete marker.
func (h *harness) parked(t *testing.T) []ParkedEntry {
	t.Helper()
	ctx := context.Background()
	entries, err := h.processor.Parked.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	info, err := h.processor.Parked.stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != uint64(len(entries)) {
		t.Fatalf("the stream holds %d messages for %d entries", info.State.Msgs, len(entries))
	}
	return entries
}

// expectParked fails unless n calls are parked.
func (h *harness) expectParked(t *testing.T, n int) {
	t.Helper()
	if entries := h.parked(t); len(entries) != n {
		t.Fatalf("%d calls are parked, want %d: %+v", len(entries), n, entries)
	}
}

// sweep runs one sweep of a process that started an hour ago.
func (h *harness) sweep() {
	h.processor.sweepParked(context.Background(), h.log, h.now.Add(-time.Hour))
}

// approve gives people a Contact.
func (h *harness) approve(people contacts) {
	h.processor.Contacts, h.processor.ReadyUsers = people, people
}

// restart replaces the processor and its stores with new ones over the same
// buckets.
func (h *harness) restart(t *testing.T) {
	t.Helper()
	parked, err := OpenParked(context.Background(), h.js, "lifecycle-parked")
	if err != nil {
		t.Fatal(err)
	}
	order, err := OpenOrder(context.Background(), h.js, "lifecycle-sent", "lifecycle-parked")
	if err != nil {
		t.Fatal(err)
	}
	old := h.processor
	h.processor = &Processor{
		Ledger:   &Ledger{Sent: old.Ledger.Sent, Messages: old.Ledger.Messages, Now: old.Ledger.Now},
		Sender:   old.Sender,
		Contacts: old.Contacts, ReadyUsers: old.ReadyUsers, People: old.People, Parked: parked, Order: order,
		Metrics: old.Metrics, LogIDs: old.LogIDs, GiveUpAfter: old.GiveUpAfter, Now: old.Now,
	}
}

// newParkedHarness has userID's sign-up parked.
func newParkedHarness(t *testing.T) *harness {
	t.Helper()
	h := newGiveUpHarness(t)
	h.approve(contacts{})
	if got := h.process(t, signedUpCall(messageID)); got != OutcomeParked || got.HTTPStatus() != http.StatusOK {
		t.Fatalf("got %s (%d), want parked", got, got.HTTPStatus())
	}
	h.expectParked(t, 1)
	return h
}

// Someone approved long after RudderStack's retry window still gets the
// event, found through the real MiloContacts.
func TestParked_LateApprovalSends(t *testing.T) {
	h, before := newLimitHarness(t, "", miloUser(personAddress))
	if got := h.process(t, personCall); got != OutcomeParked {
		t.Fatalf("got %s, want parked", got)
	}
	h.now = h.now.Add(13 * 24 * time.Hour)
	h.sweep()
	h.expectParked(t, 1)

	after := newLookup(t, miloUser(personAddress),
		milocontact("milo-system", "user-person", personAddress, "resend-1"))
	after.Resend = before.Resend
	h.processor.Contacts, h.processor.ReadyUsers = after, after
	h.sweep()
	h.expectParked(t, 0)
	if h.resend.count() != 1 || h.resend.sends[0].body["contact_id"] != "resend-1" || h.outcomes(OutcomeSent) != 1 {
		t.Fatalf("unexpected sends %+v", h.resend.sends)
	}
	h.sweep()
	if got := h.process(t, personCall); got != OutcomeDuplicate || h.resend.count() != 1 {
		t.Fatalf("afterwards: got %s with %d sends", got, h.resend.count())
	}
}

func TestParked_RepeatedCallsShareOneEntry(t *testing.T) {
	h := newParkedHarness(t)
	first := h.parked(t)[0]
	h.now = h.now.Add(3 * time.Hour)
	for _, id := range []string{messageID, "m-2"} {
		if got := h.process(t, signedUpCall(id)); got != OutcomeAlreadyParked || got.HTTPStatus() != http.StatusOK {
			t.Fatalf("%s: got %s", id, got)
		}
	}
	if entries := h.parked(t); len(entries) != 1 || !entries[0].At.Equal(first.At) {
		t.Fatalf("got %+v, want the first entry %+v", entries, first)
	}
}

func TestParked_StoresOnlyTheUserID(t *testing.T) {
	h := newParkedHarness(t)
	entry, err := h.processor.Parked.kv.Get(context.Background(), signUpKey)
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	if err := json.Unmarshal(entry.Value(), &value); err != nil || len(value) != 3 || value["user"] != userID ||
		value["track"] != "Signed Up" || value["at"] == nil {
		t.Fatalf("the value is %s, want only the user ID, the track and the time", entry.Value())
	}
	for _, secret := range []string{messageID, "@"} {
		if strings.Contains(entry.Key()+string(entry.Value()), secret) {
			t.Fatalf("%q was stored", secret)
		}
	}
	for _, secret := range []string{userID, messageID, "@", signUpKey} {
		if strings.Contains(h.logs.String(), secret) {
			t.Fatalf("%q was logged", secret)
		}
	}
}

func TestParked_SurvivesARestart(t *testing.T) {
	t.Run("before the send", func(t *testing.T) {
		h := newParkedHarness(t)
		h.approve(contacts{userID: "contact-1"})
		h.restart(t)
		h.sweep()
		h.expectParked(t, 0)
		if h.resend.count() != 1 {
			t.Fatalf("sent %d times, want 1", h.resend.count())
		}
	})
	t.Run("after the send, before the removal", func(t *testing.T) {
		h := newParkedHarness(t)
		h.approve(contacts{userID: "contact-1"})
		ctx := context.Background()
		claim, _, err := h.processor.Ledger.Claim(ctx, signUpKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.processor.Ledger.MarkSent(ctx, claim); err != nil {
			t.Fatal(err)
		}
		h.restart(t)
		h.sweep()
		h.expectParked(t, 0)
		if h.resend.count() != 0 || h.outcomes(OutcomeDuplicate) != 1 {
			t.Fatalf("sent %d times again", h.resend.count())
		}
	})
	t.Run("during the send", func(t *testing.T) {
		h := newParkedHarness(t)
		h.approve(contacts{userID: "contact-1"})
		if _, _, err := h.processor.Ledger.Claim(context.Background(), signUpKey); err != nil {
			t.Fatal(err)
		}
		h.restart(t)
		h.sweep()
		h.expectParked(t, 1)
		h.now = h.now.Add(StaleClaimAfter)
		h.sweep()
		h.expectParked(t, 0)
		if h.resend.count() != 0 || h.misses(OutcomeStaleClaim) != 1 {
			t.Fatalf("%d sends, %v stale claims; want 0 and 1", h.resend.count(), h.misses(OutcomeStaleClaim))
		}
	})
}

// Two sweeps and several live calls at once send once.
func TestParked_ConcurrentSweepsAndCallsSendOnce(t *testing.T) {
	h := newParkedHarness(t)
	h.approve(contacts{userID: "contact-1"})
	h.resend.mu.Lock()
	h.resend.delay = 50 * time.Millisecond
	h.resend.mu.Unlock()
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(h.sweep)
		wg.Go(func() { h.process(t, signedUpCall(fmt.Sprint("m-", i))) })
	}
	wg.Wait()
	h.sweep()
	h.expectParked(t, 0)
	if h.resend.count() != 1 {
		t.Fatalf("sent %d times, want 1", h.resend.count())
	}
}

func TestParked_DirectSendWhileParked(t *testing.T) {
	h := newParkedHarness(t)
	h.approve(contacts{userID: "contact-1"})
	if got := h.process(t, signedUpCall("m-2")); got != OutcomeSent {
		t.Fatalf("got %s, want sent", got)
	}
	// Without a Contact again, a repeat is a duplicate, not parked again.
	h.approve(contacts{})
	if got := h.process(t, signedUpCall("m-3")); got != OutcomeDuplicate {
		t.Fatalf("got %s, want duplicate", got)
	}
	h.approve(contacts{userID: "contact-1"})
	h.sweep()
	h.expectParked(t, 0)
	if h.resend.count() != 1 || h.outcomes(OutcomeDuplicate) != 2 {
		t.Fatalf("%d sends, %v duplicates", h.resend.count(), h.outcomes(OutcomeDuplicate))
	}
}

func TestParked_Expiry(t *testing.T) {
	expired := func(h *harness) float64 { return h.misses(OutcomeParkedExpired) }

	t.Run("counted once after 14 days", func(t *testing.T) {
		h := newParkedHarness(t)
		h.now = h.now.Add(ParkedFor - time.Second)
		h.sweep()
		h.expectParked(t, 1)
		h.now = h.now.Add(time.Second)
		// Not while the process is new.
		h.processor.sweepParked(context.Background(), h.log, h.now.Add(-parkedWarmUp+time.Second))
		h.expectParked(t, 1)
		if expired(h) != 0 {
			t.Fatal("counted too early")
		}
		h.sweep()
		h.sweep()
		h.expectParked(t, 0)
		if expired(h) != 1 {
			t.Fatalf("misses{parked_expired} = %v, want 1", expired(h))
		}
		// The expiry can be traced to the line that parked the call.
		id := `"parkedIdHash"="` + h.processor.LogIDs.ID(signUpKey) + `"`
		for line := range strings.Lines(h.logs.String()) {
			if (strings.Contains(line, "Parked a call") || strings.Contains(line, "Dropped a parked")) && !strings.Contains(line, id) {
				t.Fatalf("no %s in %s", id, line)
			}
		}
	})
	t.Run("already sent", func(t *testing.T) {
		h := newParkedHarness(t)
		claim, _, err := h.processor.Ledger.Claim(context.Background(), signUpKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.processor.Ledger.MarkSent(context.Background(), claim); err != nil {
			t.Fatal(err)
		}
		h.now = h.now.Add(ParkedFor)
		h.sweep()
		h.expectParked(t, 0)
		if expired(h) != 0 {
			t.Fatal("a sent event was counted as missed")
		}
	})
	t.Run("being sent", func(t *testing.T) {
		h := newParkedHarness(t)
		h.now = h.now.Add(ParkedFor)
		if _, _, err := h.processor.Ledger.Claim(context.Background(), signUpKey); err != nil {
			t.Fatal(err)
		}
		h.sweep()
		h.expectParked(t, 1)
		if expired(h) != 0 {
			t.Fatal("an event being sent was counted as missed")
		}
	})
	t.Run("unreadable value", func(t *testing.T) {
		h := newGiveUpHarness(t)
		h.approve(contacts{userID: "contact-1"})
		if _, err := h.processor.Parked.kv.Put(context.Background(), signUpKey, []byte("not JSON")); err != nil {
			t.Fatal(err)
		}
		h.now = time.Now().Add(time.Hour)
		h.sweep()
		h.expectParked(t, 1)
		h.now = h.now.Add(ParkedFor)
		h.sweep()
		h.expectParked(t, 0)
		if expired(h) != 1 || h.resend.count() != 0 {
			t.Fatalf("%v expired, %d sends; want 1 and 0", expired(h), h.resend.count())
		}
	})
}

// approved is Milo for people who exist and were approved.
type approved struct{}

func (approved) UserDeleted(context.Context, string) (bool, error)   { return false, nil }
func (approved) NeverApproved(context.Context, string) (bool, error) { return false, nil }
func (approved) Unverified(context.Context, string) (bool, error)    { return false, nil }

// expectEnded fails unless exactly one parked call ended, as outcome, and it
// counts as lost only if it is a loss.
func (h *harness) expectEnded(t *testing.T, outcome Outcome) {
	t.Helper()
	h.expectParked(t, 0)
	for _, o := range []Outcome{OutcomeParkedExpired, OutcomeParkedNotApproved, OutcomeParkedUnverified,
		OutcomeParkedUserDeleted} {
		want := 0.0
		if o == outcome {
			want = 1
		}
		if got := h.outcomes(o); got != want {
			t.Errorf("outcomes{%s} = %v, want %v", o, got, want)
		}
	}
	want := 0.0
	if outcome == OutcomeParkedExpired {
		want = 1
	}
	if got := testutil.ToFloat64(h.metrics.Misses.WithLabelValues("parked_expired")); got != want {
		t.Errorf("misses{parked_expired} = %v, want %v", got, want)
	}
	if n := testutil.CollectAndCount(h.metrics.Misses); n != 7 {
		t.Errorf("%d miss reasons, want 7: an expected ending must not be one", n)
	}
}

// Only a deleted User ends a parked call before 14 days. At 14 days the call
// is lost unless Milo shows that the person was never approved, or never
// verified their address.
func TestParked_Endings(t *testing.T) {
	for name, tc := range map[string]struct {
		milo  func(*MiloContacts)
		after []client.Object
		// early is whether the call ends in the first sweep that sees it.
		early bool
		want  Outcome
	}{
		"deleted":              {early: true, want: OutcomeParkedUserDeleted},
		"being deleted":        {after: []client.Object{deletingUser()}, early: true, want: OutcomeParkedUserDeleted},
		"rejected":             {after: inState("Rejected", "Rejected"), want: OutcomeParkedNotApproved},
		"never approved":       {after: inState("Pending", "Pending"), want: OutcomeParkedNotApproved},
		"approved":             {after: inState("Approved", "Approved"), want: OutcomeParkedExpired},
		"stale status":         {after: inState("Pending", "Approved"), want: OutcomeParkedExpired},
		"unverified":           {after: awaitingVerification("Unverified"), want: OutcomeParkedUnverified},
		"verification unknown": {after: awaitingVerification(""), want: OutcomeParkedExpired},
		"unreadable user when asked about verification": {
			after: awaitingVerification("Unverified"),
			// Deleted and never approved each read the User first.
			milo: func(m *MiloContacts) { m.Users = &failingUserGets{Reader: m.Users, after: 2} },
			want: OutcomeParkedExpired,
		},
		"unverified, unreadable Contacts": {
			after: awaitingVerification("Unverified"),
			milo:  func(m *MiloContacts) { m.Reader = noContactListFor{m.Reader} },
			want:  OutcomeParkedExpired,
		},
		"unreadable user": {
			after: inState("Pending", "Pending"),
			milo:  func(m *MiloContacts) { m.Users = failingGet{m.Users, "User", errors.New("refused")} },
			want:  OutcomeParkedExpired,
		},
		"unreadable access": {
			after: inState("Pending", "Pending"),
			milo:  func(m *MiloContacts) { m.Users = failingGet{m.Users, "PlatformAccess", errors.New("refused")} },
			want:  OutcomeParkedExpired,
		},
		"misleading 404": {
			after: inState("Pending", "Pending"),
			milo:  func(m *MiloContacts) { m.Users = failingGet{m.Users, "User", pathNotFound} },
			want:  OutcomeParkedExpired,
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, _ := newLimitHarness(t, "", miloUser(personAddress))
			if got := h.process(t, personCall); got != OutcomeParked {
				t.Fatalf("got %s, want parked", got)
			}
			after := newLookup(t, tc.after...)
			if tc.milo != nil {
				tc.milo(after)
			}
			h.processor.Contacts, h.processor.ReadyUsers, h.processor.People = after, after, after
			h.now = h.now.Add(ParkedFor - time.Second)
			h.sweep()
			if !tc.early {
				h.expectParked(t, 1)
				h.now = h.now.Add(time.Second)
				h.sweep()
			}
			h.sweep()
			h.expectEnded(t, tc.want)
			if h.resend.count() != 0 {
				t.Error("an event was sent")
			}
		})
	}
}

// An unverified person who already has a Contact can be sent to, so sends that
// fail for 14 days are a loss.
func TestParked_FailedSendsToAnUnverifiedPersonAreLost(t *testing.T) {
	h, before := newLimitHarness(t, "", miloUser(personAddress))
	if got := h.process(t, personCall); got != OutcomeParked {
		t.Fatalf("got %s, want parked", got)
	}
	after := newLookup(t, append(awaitingVerification("Unverified"),
		milocontact("milo-system", "user-person", personAddress, "resend-1"))...)
	after.Resend = before.Resend
	h.processor.Contacts, h.processor.ReadyUsers, h.processor.People = after, after, after
	h.resend.statuses = []int{http.StatusUnauthorized, http.StatusUnauthorized}
	h.now = h.now.Add(ParkedFor - time.Second)
	h.sweep()
	h.expectParked(t, 1)
	h.now = h.now.Add(time.Second)
	h.sweep()
	h.expectEnded(t, OutcomeParkedExpired)
	if got := h.outcomes(OutcomeNotSent); got != 2 {
		t.Errorf("outcomes{not_sent} = %v, want 2 failed sends", got)
	}
}

// A User deleted only by day 14 isn't a loss either.
func TestParked_DeletedUserFoundAtExpiry(t *testing.T) {
	h, _ := newLimitHarness(t, "", miloUser(personAddress))
	h.process(t, personCall)
	h.processor.People = newLookup(t)
	h.now = h.now.Add(ParkedFor)
	h.sweep()
	h.expectEnded(t, OutcomeParkedUserDeleted)
}

// Someone rejected and approved later still gets the event.
func TestParked_RejectedThenApprovedSends(t *testing.T) {
	h, before := newLimitHarness(t, "", inState("Rejected", "Rejected")...)
	if got := h.process(t, personCall); got != OutcomeParked {
		t.Fatalf("got %s, want parked", got)
	}
	h.sweep()
	h.expectParked(t, 1)
	after := newLookup(t, append(inState("Approved", "Approved"),
		milocontact("milo-system", "user-person", personAddress, "resend-1"))...)
	after.Resend = before.Resend
	h.processor.Contacts, h.processor.ReadyUsers, h.processor.People = after, after, after
	h.sweep()
	h.expectParked(t, 0)
	if h.resend.count() != 1 {
		t.Fatalf("sent %d times, want 1", h.resend.count())
	}
}

// An entry without a user ID, written before entries held one, still sends and
// expires as a loss.
func TestParked_EntryWithoutAUserID(t *testing.T) {
	park := func(t *testing.T) *harness {
		h := newGiveUpHarness(t)
		h.approve(contacts{})
		// Milo would call anyone deleted.
		h.processor.People = newLookup(t)
		value := fmt.Sprintf(`{"track":"Signed Up","at":%q}`, h.now.UTC().Format(time.RFC3339Nano))
		if _, err := h.processor.Parked.kv.Put(context.Background(), signUpKey, []byte(value)); err != nil {
			t.Fatal(err)
		}
		h.sweep()
		h.expectParked(t, 1)
		return h
	}
	t.Run("sends", func(t *testing.T) {
		h := park(t)
		h.approve(contacts{userID: "contact-1"})
		h.sweep()
		h.expectParked(t, 0)
		if h.resend.count() != 1 {
			t.Fatalf("sent %d times, want 1", h.resend.count())
		}
	})
	t.Run("expires", func(t *testing.T) {
		h := park(t)
		h.now = h.now.Add(ParkedFor)
		h.sweep()
		h.expectEnded(t, OutcomeParkedExpired)
	})
}

// deletedPeople has every User deleted, and calls onCheck at each check.
type deletedPeople struct {
	approved
	onCheck func() error
}

func (d deletedPeople) UserDeleted(context.Context, string) (bool, error) {
	if err := d.onCheck(); err != nil {
		return false, err
	}
	return true, nil
}

// A read cut short by a shutdown isn't an unreadable state: nothing is counted
// and the call stays for the next start.
func TestParked_ShutdownDuringTheReadCountsNothing(t *testing.T) {
	h := newParkedHarness(t)
	h.now = h.now.Add(ParkedFor)
	ctx, cancel := context.WithCancel(context.Background())
	h.processor.People = deletedPeople{onCheck: func() error { cancel(); return ctx.Err() }}
	if !h.processor.expireParked(ctx, h.log, h.parked(t), nil) {
		t.Fatal("a read cut short was reported as a NATS failure")
	}
	h.expectParked(t, 1)
	if h.misses(OutcomeParkedExpired) != 0 {
		t.Fatal("a read cut short was counted as a loss")
	}
}

// A deleted User's call that was sent, or is being sent, isn't counted.
func TestParked_DeletedUserWithAClaim(t *testing.T) {
	h := newParkedHarness(t)
	h.processor.People = deletedPeople{onCheck: func() error { return nil }}
	ctx := context.Background()
	claim, _, err := h.processor.Ledger.Claim(ctx, signUpKey)
	if err != nil {
		t.Fatal(err)
	}
	h.sweep()
	h.expectParked(t, 1)
	if err := h.processor.Ledger.MarkSent(ctx, claim); err != nil {
		t.Fatal(err)
	}
	h.sweep()
	h.expectParked(t, 0)
	if h.outcomes(OutcomeParkedUserDeleted) != 0 {
		t.Fatal("a sent call was counted as never sent")
	}
}

// Each sweep checks a limited number of Users, and stops at a failed read,
// which neither ends a call nor holds the last sweep's time.
func TestParked_DeletedChecksAreLimited(t *testing.T) {
	h := newParkedHarness(t)
	checks := 0
	failing := errors.New("refused")
	h.processor.People = deletedPeople{onCheck: func() error { checks++; return failing }}
	entries := make([]ParkedEntry, maxDeletedChecks+50)
	for i := range entries {
		entries[i] = ParkedEntry{Key: fmt.Sprint("k", i), User: "someone", Track: "Signed Up", At: h.now}
	}
	if !h.processor.dropDeleted(context.Background(), h.log, entries, nil) || checks != 1 {
		t.Fatalf("%d checks after a failed read, want 1", checks)
	}
	h.sweep()
	h.expectParked(t, 1)
	if testutil.ToFloat64(h.metrics.ParkedLastSweep) != float64(h.now.Unix()) {
		t.Fatal("a failed check held the last sweep's time")
	}
	line := `"Failed to check whether a parked call's User was deleted" "parkedIdHash"="` +
		h.processor.LogIDs.ID(signUpKey) + `" "reason"="request failed"`
	if !strings.Contains(h.logs.String(), line) {
		t.Fatalf("no %s in:\n%s", line, h.logs.String())
	}
	checks, failing = 0, nil
	h.processor.dropDeleted(context.Background(), h.log, entries, nil)
	if checks != maxDeletedChecks {
		t.Fatalf("%d checks, want %d", checks, maxDeletedChecks)
	}
}

// With no room, by entries or by bytes, a call is retried and then given up
// and counted. What is parked stays, and removing it frees the room.
func TestParked_Full(t *testing.T) {
	for name, limit := range map[string]func(*testing.T, *harness){
		"entries": func(_ *testing.T, h *harness) { h.processor.Parked.max = 1 },
		"bytes": func(t *testing.T, h *harness) {
			ctx := context.Background()
			// Room for one entry.
			if _, err := h.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "small", MaxBytes: 400}); err != nil {
				t.Fatal(err)
			}
			var err error
			if h.processor.Parked, err = OpenParked(ctx, h.js, "small"); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newGiveUpHarness(t)
			limit(t, h)
			h.approve(contacts{})
			agent := Call{Type: "track", Event: "MCP Used", UserID: userID, MessageID: "m-1"}
			if got := h.process(t, agent); got != OutcomeParked {
				t.Fatalf("got %s, want parked", got)
			}
			signUp := signedUpCall("m-2")
			if got := h.process(t, signUp); got != OutcomeParkFull || got.HTTPStatus() != http.StatusServiceUnavailable {
				t.Fatalf("got %s (%d), want park_full", got, got.HTTPStatus())
			}
			if got := h.process(t, agent); got != OutcomeAlreadyParked {
				t.Fatalf("a parked call while full: got %s", got)
			}
			h.now = h.now.Add(testGiveUpAfter)
			if got := h.process(t, signUp); got != OutcomeGaveUp || h.gaveUp(OutcomeParkFull) != 1 {
				t.Fatalf("got %s, gave_up{park_full} = %v", got, h.gaveUp(OutcomeParkFull))
			}
			h.expectParked(t, 1)

			h.approve(contacts{userID: "contact-1"})
			h.sweep()
			h.expectParked(t, 0)
			h.approve(contacts{})
			if got := h.process(t, signedUpCall("m-3")); got != OutcomeParked {
				t.Fatalf("after a removal: got %s, want parked", got)
			}
		})
	}
}

// A removal takes only the revision it was given.
func TestParked_RemoveLeavesANewerEntry(t *testing.T) {
	h := newParkedHarness(t)
	ctx := context.Background()
	old := h.parked(t)[0]
	if err := h.processor.Parked.Remove(ctx, old); err != nil {
		t.Fatal(err)
	}
	h.expectParked(t, 0)
	if added, err := h.processor.Parked.Park(ctx, old.Key, old.User, old.Track, h.now); err != nil || !added {
		t.Fatalf("parking again: %v, %v", added, err)
	}
	if err := h.processor.Parked.Remove(ctx, old); err != nil {
		t.Fatal(err)
	}
	h.expectParked(t, 1)
}

// Someone who left the allowed domains while parked is skipped, not missed.
// One outside them to begin with is never parked; see
// TestProcess_RecipientNotAllowed.
func TestParked_OutsideTheDomainsAtSendTime(t *testing.T) {
	h, before := newLimitHarness(t, "example.test", miloUser(personAddress))
	if got := h.process(t, personCall); got != OutcomeParked {
		t.Fatalf("got %s, want parked", got)
	}
	const moved = "person@example.com"
	after := newLookup(t, miloUser(moved), milocontact("milo-system", "user-person", moved, "resend-1"))
	after.Resend, after.Allowed = before.Resend, before.Allowed
	h.processor.Contacts, h.processor.ReadyUsers = after, after
	h.sweep()
	h.expectNoTrace(t)
	if h.outcomes(OutcomeRecipientNotAllowed) != 1 {
		t.Fatal("the skip was not counted")
	}
}

// The first rate limited send ends the sweep, and everything stays parked for
// the next one.
func TestParked_RateLimitedSweepKeepsEntries(t *testing.T) {
	h := newParkedHarness(t)
	h.process(t, Call{Type: "track", Event: "Domain Added", UserID: userID, MessageID: "m-2"})
	h.expectParked(t, 2)
	h.approve(contacts{userID: "contact-1"})
	h.resend.mu.Lock()
	h.resend.statuses = []int{http.StatusTooManyRequests}
	h.resend.mu.Unlock()
	h.sweep()
	h.expectParked(t, 2)
	if h.resend.count() != 0 {
		t.Fatalf("%d sends after the rate limit", h.resend.count())
	}
	h.sweep()
	h.expectParked(t, 0)
	events := make([]string, 0, 2)
	for _, send := range h.resend.sends {
		events = append(events, fmt.Sprint(send.body["event"]))
	}
	if want := []string{EventSignedUp, EventResourceCreated}; !slices.Equal(events, want) {
		t.Fatalf("sent %v, want %v in parked order", events, want)
	}
}

// Someone ready whose send a rate limited sweep never made doesn't expire,
// however old the entry; it goes out in the next sweep.
func TestParked_ReadyButUntriedDoesNotExpire(t *testing.T) {
	h := newParkedHarness(t)
	h.process(t, Call{Type: "track", Event: "Domain Added", UserID: userID, MessageID: "m-2"})
	h.process(t, Call{Type: "track", Event: "Domain Added", UserID: "never-approved", MessageID: "m-3"})
	h.expectParked(t, 3)
	h.approve(contacts{userID: "contact-1"})
	h.now = h.now.Add(ParkedFor)
	h.resend.mu.Lock()
	h.resend.statuses = []int{http.StatusTooManyRequests}
	h.resend.mu.Unlock()
	h.sweep()
	h.expectParked(t, 2)
	if h.misses(OutcomeParkedExpired) != 1 {
		t.Fatalf("misses{parked_expired} = %v, want 1 for the person never approved", h.misses(OutcomeParkedExpired))
	}
	h.sweep()
	h.expectParked(t, 0)
	if h.resend.count() != 2 || h.misses(OutcomeParkedExpired) != 1 {
		t.Fatalf("%d sends, %v expired; want 2 and 1", h.resend.count(), h.misses(OutcomeParkedExpired))
	}
}

// A parked send that is unclear isn't retried, even when live ones are: the
// entry could outlast Resend's Idempotency-Key.
func TestParked_UnclearSendIsNotRetried(t *testing.T) {
	h := newParkedHarness(t)
	h.processor.RetryAmbiguous = true
	h.approve(contacts{userID: "contact-1"})
	h.resend.mu.Lock()
	h.resend.statuses = []int{http.StatusInternalServerError}
	h.resend.mu.Unlock()
	h.sweep()
	h.expectParked(t, 0)
	h.sweep()
	if h.resend.count() != 0 || h.misses(OutcomeAmbiguous) != 1 {
		t.Fatalf("%d sends, %v ambiguous; want 0 and 1", h.resend.count(), h.misses(OutcomeAmbiguous))
	}
}

// failingReady fails to list the people who are ready.
type failingReady struct{}

func (failingReady) ReadyUsers(context.Context) ([]string, error) {
	return nil, errors.New("listing contacts: unavailable")
}

// failingStream can't purge, as without the permission to.
type failingStream struct{ jetstream.Stream }

func (failingStream) Purge(context.Context, ...jetstream.StreamPurgeOpt) error {
	return errors.New("no permission")
}

// failingKV can't create a key.
type failingKV struct{ jetstream.KeyValue }

func (failingKV) Create(context.Context, string, []byte, ...jetstream.KVCreateOpt) (uint64, error) {
	return 0, errors.New("no responders")
}

// The last sweep's time stands still while the store, the live Milo read or
// every send fails, so the alert on its age fires, and moves again after.
func TestParked_LastSweepMovesOnlyOnSuccess(t *testing.T) {
	resendAnswers := func(status int) func(*harness) {
		return func(h *harness) {
			h.resend.mu.Lock()
			defer h.resend.mu.Unlock()
			h.resend.statuses = []int{status}
		}
	}
	for name, fail := range map[string]func(*harness){
		"listing ready people":    func(h *harness) { h.processor.ReadyUsers = failingReady{} },
		"Resend refuses the key":  resendAnswers(http.StatusUnauthorized),
		"Resend's rate limit":     resendAnswers(http.StatusTooManyRequests),
		"claiming in the ledger":  func(h *harness) { h.processor.Ledger.Sent = failingKV{h.processor.Ledger.Sent} },
		"removing the sent entry": func(h *harness) { h.processor.Parked.stream = failingStream{h.processor.Parked.stream} },
	} {
		t.Run(name, func(t *testing.T) {
			h := newParkedHarness(t)
			lastSweep := func() float64 { return testutil.ToFloat64(h.metrics.ParkedLastSweep) }
			// Nobody is ready, and nothing fails.
			h.sweep()
			before := float64(h.now.Unix())
			if lastSweep() != before {
				t.Fatalf("a sweep that worked left the time at %v, want %v", lastSweep(), before)
			}

			h.approve(contacts{userID: "contact-1"})
			sent, stream := h.processor.Ledger.Sent, h.processor.Parked.stream
			fail(h)
			h.now = h.now.Add(time.Minute)
			h.sweep()
			if lastSweep() != before {
				t.Fatalf("a failed sweep moved the time to %v, want %v", lastSweep(), before)
			}
			h.expectParked(t, 1)

			h.approve(contacts{userID: "contact-1"})
			h.processor.Ledger.Sent, h.processor.Parked.stream = sent, stream
			h.now = h.now.Add(time.Minute)
			h.sweep()
			if want := float64(h.now.Unix()); lastSweep() != want {
				t.Fatalf("once it worked, the time is %v, want %v", lastSweep(), want)
			}
			h.expectParked(t, 0)
			if h.resend.count() != 1 {
				t.Fatalf("sent %d times, want 1", h.resend.count())
			}
		})
	}
}

// stuckPeople fails to look up the people in stuck.
type stuckPeople struct {
	contacts
	stuck []string
}

func (s stuckPeople) Lookup(ctx context.Context, user string) (string, bool, error) {
	if slices.Contains(s.stuck, user) {
		return "", false, errors.New("reading the user: unavailable")
	}
	return s.contacts.Lookup(ctx, user)
}

// One person who can't be looked up doesn't hold the last sweep's time back,
// beside someone who is sent or left alone afterwards, but is counted in every
// sweep. When nobody can be looked up, the time stands still.
func TestParked_LastSweepWithPeopleWhoCannotBeLookedUp(t *testing.T) {
	const other = "user-other"
	ready := contacts{userID: "contact-1", other: "contact-2"}
	setUp := func(t *testing.T, stuck ...string) (*harness, func() float64) {
		h := newParkedHarness(t)
		h.process(t, Call{Type: "track", Event: "Signed Up", UserID: other, MessageID: "m-other"})
		h.expectParked(t, 2)
		people := stuckPeople{contacts: ready, stuck: stuck}
		h.processor.Contacts, h.processor.ReadyUsers = people, people
		return h, func() float64 { return testutil.ToFloat64(h.metrics.ParkedLastSweep) }
	}

	t.Run("one, beside one who works", func(t *testing.T) {
		h, lastSweep := setUp(t, other)
		// The other person is sent in the first sweep, so the stuck one is
		// alone in the rest.
		for i := 1; i <= 3; i++ {
			h.now = h.now.Add(time.Minute)
			h.sweep()
			if want := float64(h.now.Unix()); lastSweep() != want {
				t.Fatalf("sweep %d left the time at %v, want %v", i, lastSweep(), want)
			}
			if got := h.outcomes(OutcomeParkedLookupError); got != float64(i) {
				t.Fatalf("sweep %d: parked_lookup_error = %v, want %d", i, got, i)
			}
		}
		h.expectParked(t, 1)
		if h.resend.count() != 1 || h.outcomes(OutcomeLookupError) != 0 {
			t.Fatalf("%d sends, lookup_error %v; want 1 and 0", h.resend.count(), h.outcomes(OutcomeLookupError))
		}
	})
	t.Run("one, with several parked calls", func(t *testing.T) {
		h, lastSweep := setUp(t, other)
		h.approve(contacts{})
		h.process(t, Call{Type: "track", Event: "Domain Added", UserID: other, MessageID: "m-3"})
		people := stuckPeople{contacts: contacts{other: "contact-2"}, stuck: []string{other}}
		h.processor.Contacts, h.processor.ReadyUsers = people, people
		h.sweep()
		if lastSweep() != float64(h.now.Unix()) {
			t.Fatal("one person with two parked calls held the time back")
		}
	})
	t.Run("nobody, but one send is refused", func(t *testing.T) {
		h, lastSweep := setUp(t)
		h.resend.mu.Lock()
		h.resend.statuses = []int{http.StatusUnauthorized}
		h.resend.mu.Unlock()
		h.sweep()
		h.expectParked(t, 1)
		if lastSweep() != float64(h.now.Unix()) {
			t.Fatal("one refused send held the time back though another went out")
		}
	})
	t.Run("everyone", func(t *testing.T) {
		h, lastSweep := setUp(t, userID, other)
		h.sweep()
		if lastSweep() != 0 {
			t.Fatalf("the time moved to %v with nobody looked up", lastSweep())
		}
		h.expectParked(t, 2)
		if got := h.outcomes(OutcomeParkedLookupError); got != 2 {
			t.Fatalf("parked_lookup_error = %v, want 2", got)
		}
		h.approve(ready)
		h.sweep()
		h.expectParked(t, 0)
		if lastSweep() != float64(h.now.Unix()) {
			t.Fatal("the time stayed back once everyone was sent")
		}
	})
}

// A failure while expiring holds the last sweep's time too.
func TestParked_LastSweepHeldByAFailedExpiry(t *testing.T) {
	h := newParkedHarness(t)
	h.now = h.now.Add(ParkedFor)
	h.processor.Parked.stream = failingStream{h.processor.Parked.stream}
	h.sweep()
	if got := testutil.ToFloat64(h.metrics.ParkedLastSweep); got != 0 {
		t.Fatalf("a failed expiry moved the time to %v", got)
	}
	if h.misses(OutcomeParkedExpired) != 1 {
		t.Fatal("the expiry was not counted")
	}
}

// A sweep that runs out of time with sends left has worked: a large backlog
// must not raise the alert.
func TestParked_LastSweepMovesWhenOutOfTime(t *testing.T) {
	h := newParkedHarness(t)
	h.approve(contacts{userID: "contact-1"})
	h.processor.Now = func() time.Time {
		h.now = h.now.Add(parkedSendBudget)
		return h.now
	}
	h.sweep()
	h.expectParked(t, 1)
	if got := testutil.ToFloat64(h.metrics.ParkedLastSweep); got != float64(h.now.Unix()) {
		t.Fatalf("the time is %v, want %v", got, h.now.Unix())
	}
}

// staleMilo fails every live list, as an unreachable Milo does while the
// cache keeps answering.
type staleMilo struct{ client.Reader }

func (staleMilo) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("connection refused")
}

// The Contact cache hides a failing Milo, so the live check must hold the last
// sweep's time.
func TestParked_LastSweepHeldWhileTheCacheIsStale(t *testing.T) {
	h, lookup := newLimitHarness(t, "", miloUser(personAddress))
	h.processor.ReadyUsers = lookup
	if got := h.process(t, personCall); got != OutcomeParked {
		t.Fatalf("got %s, want parked", got)
	}
	h.sweep()
	before := testutil.ToFloat64(h.metrics.ParkedLastSweep)
	if before != float64(h.now.Unix()) {
		t.Fatalf("a sweep that worked left the time at %v", before)
	}
	lookup.Users = staleMilo{lookup.Users}
	h.now = h.now.Add(time.Minute)
	h.sweep()
	if got := testutil.ToFloat64(h.metrics.ParkedLastSweep); got != before {
		t.Fatalf("the time moved to %v with Milo unreachable", got)
	}
	h.expectParked(t, 1)
}

func TestParked_DryRunWritesNothing(t *testing.T) {
	h := newGiveUpHarness(t)
	h.approve(contacts{})
	h.processor.DryRun = true
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeDryRun {
		t.Fatalf("got %s", got)
	}
	h.expectNoTrace(t)
}

// With NATS gone, listing ends with an error rather than hanging or looking
// empty.
func TestParked_ListWithNATSDown(t *testing.T) {
	h := newParkedHarness(t)
	h.nats.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if entries, err := h.processor.Parked.List(ctx); err == nil {
		t.Fatalf("got %v, want an error", entries)
	}
}

// RunParked sweeps at once, and returns only after the send under way is done
// and removed.
func TestRunParked_FinishesTheSendWhenStopped(t *testing.T) {
	h := newParkedHarness(t)
	h.approve(contacts{userID: "contact-1"})
	ctx, cancel := context.WithCancel(context.Background())
	h.processor.Sender = hangUpFirst{next: h.processor.Sender, cancel: cancel}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.processor.RunParked(ctx, h.log)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("RunParked did not stop")
	}
	h.expectParked(t, 0)
	if h.resend.count() != 1 || testutil.ToFloat64(h.metrics.Parked) != 1 ||
		testutil.ToFloat64(h.metrics.ParkedLastSweep) != float64(h.now.Unix()) {
		t.Fatalf("%d sends, parked %v, last sweep %v", h.resend.count(), testutil.ToFloat64(h.metrics.Parked),
			testutil.ToFloat64(h.metrics.ParkedLastSweep))
	}
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("the send did not run")
	}
}
