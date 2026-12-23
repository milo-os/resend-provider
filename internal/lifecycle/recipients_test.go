package lifecycle

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// kelvin looks like a K, and strings.ToLower turns it into a k.
const kelvin = "\u212a"

func mustParse(t *testing.T, value string) *RecipientDomains {
	t.Helper()
	domains, err := ParseRecipientDomains(value)
	if err != nil {
		t.Fatal(err)
	}
	return domains
}

func TestRecipientDomains_Allows(t *testing.T) {
	for name, tc := range map[string]struct {
		setting, address string
		want             bool
	}{
		"same domain":              {"example.com", "person@example.com", true},
		"upper case address":       {"example.com", "PERSON@EXAMPLE.COM", true},
		"mixed case address":       {"example.com", "person@Example.Com", true},
		"upper case setting":       {"EXAMPLE.COM", "person@example.com", true},
		"mixed case setting":       {"Example.Com", "person@example.com", true},
		"first of several":         {" example.com , example.test ", "person@example.com", true},
		"last of several":          {" example.com ,\texample.test\n", "person@example.test", true},
		"none of several":          {"example.com,example.test", "person@example.org", false},
		"subdomain with an entry":  {"sub.example.com", "person@sub.example.com", true},
		"parent of an entry":       {"sub.example.com", "person@example.com", false},
		"prefixed lookalike":       {"example.com", "person@evil-example.com", false},
		"subdomain":                {"example.com", "person@sub.example.com", false},
		"suffixed lookalike":       {"example.com", "person@example.com.example.org", false},
		"two @, allowed first":     {"example.com", "person@example.com@example.org", false},
		"two @, allowed last":      {"example.com", "person@example.org@example.com", true},
		"trailing dot":             {"example.com", "person@example.com.", false},
		"trailing space":           {"example.com", "person@example.com ", false},
		"no @":                     {"example.com", "example.com", false},
		"empty local part":         {"example.com", "@example.com", false},
		"empty domain":             {"example.com", "person@", false},
		"empty":                    {"example.com", "", false},
		"Cyrillic letter":          {"example.com", "person@ex\u0430mple.com", false},
		"Kelvin sign for a k":      {"k.example.com", "person@" + kelvin + ".example.com", false},
		"K itself, in upper case":  {"k.example.com", "person@K.example.com", true},
		"non-ASCII before the @":   {"example.com", "p\u00e9rson@example.com", true},
		"fullwidth @ is not an @":  {"example.com", "person\uff20example.com", false},
		"invalid UTF-8 in domain":  {"example.com", "person@example.com\xff", false},
		"address in angle bracket": {"example.com", "Person <person@example.com>", false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := mustParse(t, tc.setting).Allows(tc.address); got != tc.want {
				t.Fatalf("%q allows %q = %v, want %v", tc.setting, tc.address, got, tc.want)
			}
		})
	}
}

func TestRecipientDomains_NilIsNoLimit(t *testing.T) {
	var none *RecipientDomains
	if !none.Allows("person@example.org") || !none.Allows("") || none.Len() != 0 {
		t.Fatal("a nil limit must allow every address")
	}
	if (&RecipientDomains{}).Allows("person@example.org") {
		t.Fatal("an empty limit that isn't nil must allow none")
	}
}

func TestParseRecipientDomains(t *testing.T) {
	if got := mustParse(t, "example.com, EXAMPLE.com,example.test").Len(); got != 2 {
		t.Fatalf("Len = %d, want 2 after removing the duplicate", got)
	}
	for value, position := range map[string]string{
		"": "entry 1", " ": "entry 1", ",": "entry 1", ",example.com": "entry 1",
		"example.com,": "entry 2", "example.com,,example.test": "entry 2", "example.com, ,example.test": "entry 2",
		"@example.com": "entry 1", "person@example.com": "entry 1", "*.example.com": "entry 1",
		".example.com": "entry 1", "example.com.": "entry 1", "example..com": "entry 1", "-example.com": "entry 1",
		"localhost": "entry 1", "$(X)": "entry 1", "https://example.com": "entry 1", "example.com:443": "entry 1",
		"example.com;example.test": "entry 1", "example.com example.test": "entry 1", `"example.com"`: "entry 1",
		"example.com,localhost": "entry 2", "ex\u0430mple.com": "entry 1", kelvin + ".example.com": "entry 1",
	} {
		t.Run(value, func(t *testing.T) {
			domains, err := ParseRecipientDomains(value)
			if err == nil || domains != nil || !strings.Contains(err.Error(), position+" ") {
				t.Fatalf("got %v, %v; want an error for %s", domains, err, position)
			}
			// The error's own example is example.com, so look for the rest.
			for _, part := range []string{"example.test", "person", "localhost", "$(X)", "https", "*", ";", "@"} {
				if strings.Contains(value, part) && strings.Contains(err.Error(), part) {
					t.Fatalf("the error quotes the value: %v", err)
				}
			}
		})
	}
}

// countingUsers counts User reads.
type countingUsers struct {
	client.Reader
	gets int
}

func (c *countingUsers) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.gets++
	return c.Reader.Get(ctx, key, obj, opts...)
}

// The limit uses the lookup's own User read, and decides before Contacts
// are listed.
func TestLookup_LimitReadsTheUserOnce(t *testing.T) {
	for allowed, wantErr := range map[string]error{"example.test": nil, "example.com": ErrRecipientNotAllowed} {
		lookup := newLookup(t, miloUser(personAddress), milocontact("milo-system", "user-person", personAddress, "r"))
		users := &countingUsers{Reader: lookup.Users}
		lookup.Users, lookup.Allowed = users, mustParse(t, allowed)
		if wantErr != nil {
			lookup.Reader = nil // listing Contacts would panic
		}
		_, found, err := lookup.Lookup(context.Background(), testUser)
		if !errors.Is(err, wantErr) || found != (wantErr == nil) || users.gets != 1 {
			t.Fatalf("%s: found=%v, err=%v, %d User reads", allowed, found, err, users.gets)
		}
	}
}

// newLimitHarness is a harness that finds people through the real
// MiloContacts and sends through the real sender. allowed is the setting;
// empty means unset.
func newLimitHarness(t *testing.T, allowed string, objs ...client.Object) (*harness, *MiloContacts) {
	t.Helper()
	h := newGiveUpHarness(t)
	h.resend.address = personAddress
	lookup := newLookup(t, objs...)
	lookup.Resend = h.processor.Sender.(*ResendSender)
	if allowed != "" {
		lookup.Allowed = mustParse(t, allowed)
	}
	h.processor.Contacts, h.processor.ReadyUsers, h.processor.People = lookup, lookup, lookup
	return h, lookup
}

// personCall is a sign-up by testUser.
var personCall = Call{Type: "track", Event: "Signed Up", UserID: testUser, MessageID: "m-1"}

// expectNoTrace fails if anything reached Resend or either bucket, a miss was
// counted, or the logs hold the address or its domain.
func (h *harness) expectNoTrace(t *testing.T) {
	t.Helper()
	h.resend.mu.Lock()
	requests := h.resend.requests
	h.resend.mu.Unlock()
	if requests != 0 {
		t.Errorf("%d requests reached Resend, want none", requests)
	}
	for _, bucket := range []jetstream.KeyValue{h.processor.Ledger.Sent, h.processor.Ledger.Messages, h.processor.Parked.kv} {
		if keys, err := bucket.Keys(context.Background()); !errors.Is(err, jetstream.ErrNoKeysFound) {
			t.Errorf("%s holds %v (%v), want nothing", bucket.Bucket(), keys, err)
		}
	}
	for _, reason := range []Outcome{OutcomeStaleClaim, OutcomeAmbiguous, OutcomeRejected, OutcomeInvalid,
		missReleaseFailed, OutcomeGaveUp, OutcomeParkedExpired} {
		if got := h.misses(reason); got != 0 {
			t.Errorf("misses{%s} = %v, want 0", reason, got)
		}
	}
	if logs := h.logs.String(); strings.Contains(logs, "@") || strings.Contains(logs, "example.") {
		t.Errorf("an address or domain was logged:\n%s", logs)
	}
}

func (h *harness) outcomes(outcome Outcome) float64 {
	return testutil.ToFloat64(h.metrics.Outcomes.WithLabelValues(EventSignedUp, string(outcome)))
}

// A person outside the list is skipped without a trace, with or without a
// Contact, and the same message sends once the list is widened.
func TestProcess_RecipientNotAllowed(t *testing.T) {
	contact := milocontact("milo-system", "user-person", personAddress, "resend-1")
	for name, objs := range map[string][]client.Object{
		"with a Contact":    {miloUser(personAddress), contact},
		"without a Contact": {miloUser(personAddress)},
	} {
		t.Run(name, func(t *testing.T) {
			h, lookup := newLimitHarness(t, "example.com", objs...)
			got := h.process(t, personCall)
			if got != OutcomeRecipientNotAllowed || got.HTTPStatus() != http.StatusOK {
				t.Fatalf("got %s (%d)", got, got.HTTPStatus())
			}
			if n := h.outcomes(OutcomeRecipientNotAllowed); n != 1 {
				t.Fatalf("outcome counted %v times, want 1", n)
			}
			// Never given up, however long it goes on.
			h.now = h.now.Add(testGiveUpAfter + time.Hour)
			if got := h.process(t, personCall); got != OutcomeRecipientNotAllowed {
				t.Fatalf("past GiveUpAfter: got %s", got)
			}
			h.expectNoTrace(t)
			if n := strings.Count(h.logs.String(), "Skipped a person"); n != 2 {
				t.Fatalf("logged %d skips for 2 calls:\n%s", n, h.logs)
			}

			widened := newLookup(t, miloUser(personAddress), contact.DeepCopy())
			widened.Resend, widened.Allowed = lookup.Resend, mustParse(t, "example.com,example.test")
			h.processor.Contacts = widened
			if got := h.process(t, personCall); got != OutcomeSent || h.resend.count() != 1 {
				t.Fatalf("after widening: got %s with %d sends", got, h.resend.count())
			}
		})
	}
}

func TestProcess_RecipientAllowed(t *testing.T) {
	for name, allowed := range map[string]string{"in the list": "example.test", "no limit": ""} {
		t.Run(name, func(t *testing.T) {
			h, _ := newLimitHarness(t, allowed, miloUser(personAddress),
				milocontact("milo-system", "user-person", personAddress, "resend-1"))
			if got := h.process(t, personCall); got != OutcomeSent || h.resend.count() != 1 {
				t.Fatalf("got %s with %d sends", got, h.resend.count())
			}
		})
	}
}

// A User that is missing has no known domain, so the limit doesn't skip it:
// it is retried and given up as without a limit.
func TestProcess_LimitStillRetriesAMissingUser(t *testing.T) {
	h, _ := newLimitHarness(t, "example.com")
	if got := h.process(t, personCall); got != OutcomeNoUser {
		t.Fatalf("got %s, want no_user", got)
	}
	if entries := h.parked(t); len(entries) != 0 {
		t.Fatalf("a missing user's call was parked: %+v", entries)
	}
	h.now = h.now.Add(testGiveUpAfter)
	if got := h.process(t, personCall); got != OutcomeGaveUp || h.misses(OutcomeGaveUp) != 1 {
		t.Fatalf("got %s, misses %v", got, h.misses(OutcomeGaveUp))
	}
}

func TestHandler_SkippedPersonIsAnswered200(t *testing.T) {
	h, _ := newLimitHarness(t, "example.com", miloUser(personAddress))
	ti := newTestIntake(t, nil, 0)
	ti.handler.opts.DryRun = false
	ti.handler.opts.Processor = h.processor
	body := `{"type":"track","event":"Signed Up","userId":"` + testUser + `","messageId":"m-1"}`
	if got := ti.post(t, "Bearer "+currentToken, body).Code; got != http.StatusOK {
		t.Fatalf("got %d, want 200", got)
	}
	if h.outcomes(OutcomeRecipientNotAllowed) != 1 {
		t.Fatal("the call was not skipped")
	}
	h.expectNoTrace(t)
}

// forbiddenUsers refuses every User read, quoting the User's name.
type forbiddenUsers struct{ client.Reader }

func (forbiddenUsers) Get(_ context.Context, key client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: "users"}, "name-"+key.Name, errors.New("no"))
}

func TestProcess_DryRunWithLimit(t *testing.T) {
	const cantTell = "Can't tell whether the event would be sent or skipped"
	for name, tc := range map[string]struct {
		allowed string
		objs    []client.Object
		users   client.Reader
		want    Outcome
		log     string
		reason  string
	}{
		"outside the list": {"example.com", []client.Object{miloUser(personAddress)}, nil,
			OutcomeRecipientNotAllowed, "Would skip", ""},
		"in the list": {"example.test", []client.Object{miloUser(personAddress)}, nil,
			OutcomeDryRun, "Would send event", ""},
		"User missing":     {"example.test", nil, nil, OutcomeDryRun, cantTell, "missing or has no email"},
		"no email":         {"example.test", []client.Object{miloUser("")}, nil, OutcomeDryRun, cantTell, "missing or has no email"},
		"read refused":     {"example.test", nil, forbiddenUsers{}, OutcomeDryRun, cantTell, "Forbidden"},
		"Milo unreachable": {"example.test", nil, failingUsers{}, OutcomeDryRun, cantTell, "request failed"},
	} {
		t.Run(name, func(t *testing.T) {
			h, lookup := newLimitHarness(t, tc.allowed, tc.objs...)
			if tc.users != nil {
				lookup.Users = tc.users
			}
			h.processor.DryRun, h.processor.DryRunRecipients = true, lookup
			got := h.process(t, personCall)
			if got != tc.want || got.HTTPStatus() != http.StatusOK || h.outcomes(tc.want) != 1 {
				t.Fatalf("got %s (%d), want %s", got, got.HTTPStatus(), tc.want)
			}
			logs := h.logs.String()
			if strings.Count(logs, "\n") != 1 || !strings.Contains(logs, tc.log) || !strings.Contains(logs, tc.reason) ||
				!strings.Contains(logs, `"dryRun"=true`) || strings.Contains(logs, "name-"+testUser) {
				t.Fatalf("want one line with %q and %q, and no name, in:\n%s", tc.log, tc.reason, logs)
			}
			h.expectNoTrace(t)
		})
	}
}

// stuckUsers fails as a read that timed out, and records the time it was given.
type stuckUsers struct{ left time.Duration }

func (s *stuckUsers) RecipientAllowed(ctx context.Context, _ string) (bool, bool, error) {
	if deadline, ok := ctx.Deadline(); ok {
		s.left = time.Until(deadline)
	}
	return false, false, context.DeadlineExceeded
}

func TestProcess_DryRunBoundsTheUserRead(t *testing.T) {
	h := newHarness(t)
	users := &stuckUsers{}
	h.processor.DryRun, h.processor.DryRunRecipients = true, users
	if got := h.process(t, personCall); got != OutcomeDryRun {
		t.Fatalf("got %s", got)
	}
	if users.left <= 0 || users.left > dryRunReadTimeout {
		t.Fatalf("the read had %s, want at most %s", users.left, dryRunReadTimeout)
	}
}
