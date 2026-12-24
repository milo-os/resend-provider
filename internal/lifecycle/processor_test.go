package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// startNATS runs an embedded NATS server with JetStream and the
// intake's buckets, as NACK would create them.
func startNATS(t *testing.T) (*natsserver.Server, jetstream.JetStream, *Ledger) {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS did not start")
	}
	t.Cleanup(srv.Shutdown)

	nc, err := nats.Connect(srv.ClientURL(), nats.MaxReconnects(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sent, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "lifecycle-sent", History: 1})
	if err != nil {
		t.Fatal(err)
	}
	messages, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "lifecycle-messages", History: 1, TTL: 7 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: "lifecycle-parked", History: 1, MaxBytes: 16 << 20, MaxValueSize: 1024,
	}); err != nil {
		t.Fatal(err)
	}
	return srv, js, &Ledger{Sent: sent, Messages: messages}
}

// statusInvalidIdempotent makes fakeResend answer 409 invalid_idempotent_request.
const statusInvalidIdempotent = 4091

// fakeResend answers events/send with the statuses it is given, in turn,
// then 202, and records every send. With an address, every contact it is
// asked for holds that address.
type fakeResend struct {
	mu       sync.Mutex
	requests int // of any kind
	address  string
	statuses []int
	sends    []recordedSend
	delay    time.Duration
}

type recordedSend struct {
	idempotencyKey string
	body           map[string]any
}

func (f *fakeResend) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests++
	address := f.address
	f.mu.Unlock()
	if id, ok := strings.CutPrefix(r.URL.Path, "/contacts/"); ok && address != "" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"object": "contact", "id": id, "email": address})
		return
	}
	if r.URL.Path != "/events/send" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	f.mu.Lock()
	delay := f.delay
	f.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	f.mu.Lock()
	defer f.mu.Unlock()
	status := http.StatusAccepted
	if len(f.statuses) > 0 {
		status, f.statuses = f.statuses[0], f.statuses[1:]
	}
	w.Header().Set("Content-Type", "application/json")
	if status != http.StatusAccepted {
		name := "error"
		switch status {
		case http.StatusTooManyRequests:
			w.Header().Set("retry-after", "1")
		case http.StatusConflict:
			name = nameConcurrentIdempotent
		case statusInvalidIdempotent:
			status, name = http.StatusConflict, nameInvalidIdempotent
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"statusCode": status, "name": name, "message": "for " + body["contact_id"].(string)})
		return
	}
	f.sends = append(f.sends, recordedSend{idempotencyKey: r.Header.Get("Idempotency-Key"), body: body})
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"object": "event", "event": fmt.Sprint(body["event"])})
}

func (f *fakeResend) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sends)
}

func newFakeResend(t *testing.T, statuses ...int) (*fakeResend, *url.URL) {
	t.Helper()
	f := &fakeResend{statuses: statuses}
	srv := httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL + "/")
	return f, u
}

// contacts is a ContactLookup from a map of user IDs to contact IDs.
type contacts map[string]string

func (c contacts) Lookup(_ context.Context, userID string) (string, bool, error) {
	id, ok := c[userID]
	return id, ok, nil
}

// ReadyUsers makes everyone in the map ready.
func (c contacts) ReadyUsers(context.Context) ([]string, error) {
	return slices.Collect(maps.Keys(c)), nil
}

// existing is a contacts in which anyone else doesn't exist.
type existing map[string]string

func (e existing) Lookup(_ context.Context, userID string) (string, bool, error) {
	if id, ok := e[userID]; ok {
		return id, true, nil
	}
	return "", false, ErrUserNotFound
}

type harness struct {
	js        jetstream.JetStream
	processor *Processor
	resend    *fakeResend
	nats      *natsserver.Server
	metrics   *SendMetrics
	logs      *strings.Builder
	log       logr.Logger
	now       time.Time
}

func newHarness(t *testing.T, statuses ...int) *harness {
	t.Helper()
	srv, js, ledger := startNATS(t)
	parked, err := OpenParked(context.Background(), js, "lifecycle-parked")
	if err != nil {
		t.Fatal(err)
	}
	order, err := OpenOrder(context.Background(), js, "lifecycle-sent", "lifecycle-parked")
	if err != nil {
		t.Fatal(err)
	}
	resend, base := newFakeResend(t, statuses...)
	ids, _ := NewLogIDs(logKey)
	h := &harness{js: js, resend: resend, nats: srv, metrics: NewSendMetrics(prometheus.NewRegistry()),
		logs: &strings.Builder{}, now: time.Unix(1_800_000_000, 0)}
	ledger.Now = func() time.Time { return h.now }
	var mu sync.Mutex
	h.log = funcr.New(func(prefix, args string) {
		mu.Lock()
		defer mu.Unlock()
		h.logs.WriteString(prefix + " " + args + "\n")
	}, funcr.Options{Verbosity: 10})
	h.processor = &Processor{
		Ledger:   ledger,
		Sender:   NewResendSender("re_test", base, 1000, time.Second),
		Contacts: contacts{userID: "contact-1"},
		Metrics:  h.metrics,
		LogIDs:   ids,
		Parked:   parked,
		Order:    order,
		// Tests that park set who is ready.
		ReadyUsers: contacts{},
	}
	return h
}

func signedUpCall(messageID string) Call {
	return Call{Type: "track", Event: "Signed Up", UserID: userID, MessageID: messageID}
}

// agentCall is a call whose event no other follows, so RudderStack retries it
// when it fails.
func agentCall() Call {
	return Call{Type: "track", Event: "datumctl Used", UserID: userID, MessageID: "m-1"}
}

func (h *harness) process(t *testing.T, call Call) Outcome {
	t.Helper()
	return h.processor.Process(context.Background(), h.log, call)
}

func (h *harness) misses(reason Outcome) float64 {
	return testutil.ToFloat64(h.metrics.Misses.WithLabelValues(string(reason)))
}

func TestProcess_SendsOnceAndSkipsDuplicates(t *testing.T) {
	h := newHarness(t)
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeSent {
		t.Fatalf("first: %s", got)
	}
	// The same message retried, and a later sign-up call with a new ID.
	for _, id := range []string{"m-1", "m-2"} {
		if got := h.process(t, signedUpCall(id)); got != OutcomeDuplicate {
			t.Fatalf("%s: got %s, want duplicate", id, got)
		}
	}
	if h.resend.count() != 1 {
		t.Fatalf("sent %d times, want 1", h.resend.count())
	}
	send := h.resend.sends[0]
	if send.body["contact_id"] != "contact-1" || send.body["event"] != EventSignedUp || send.idempotencyKey == "" {
		t.Fatalf("unexpected send %+v", send)
	}
	if _, ok := send.body["email"]; ok {
		t.Fatal("the send carries an email address")
	}
}

func TestProcess_ResourceKindsAreSeparate(t *testing.T) {
	h := newHarness(t)
	for i, event := range []string{"Domain Added", "Proxy Added", "Domain Added"} {
		h.process(t, Call{Type: "track", Event: event, UserID: userID, MessageID: fmt.Sprint("m-", i)})
	}
	if h.resend.count() != 2 {
		t.Fatalf("sent %d, want one per kind (2)", h.resend.count())
	}
}

// Many workers handle copies of the same sign-up at once. Exactly one
// sends; the rest are duplicates or told to retry.
func TestProcess_ConcurrentDuplicatesSendOnce(t *testing.T) {
	h := newHarness(t)
	h.resend.mu.Lock()
	h.resend.delay = 50 * time.Millisecond
	h.resend.mu.Unlock()
	var wg sync.WaitGroup
	var sent, retry atomic.Int32
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch h.process(t, signedUpCall(fmt.Sprint("m-", i%3))) {
			case OutcomeSent:
				sent.Add(1)
			case OutcomeInFlight:
				retry.Add(1)
			}
		}()
	}
	wg.Wait()
	if sent.Load() != 1 || h.resend.count() != 1 {
		t.Fatalf("sent outcome %d, sends %d; want exactly 1", sent.Load(), h.resend.count())
	}
}

// A process claims a send and dies before sending. Until the claim is stale
// RudderStack is asked to retry; after, the send counts as done and the miss
// is counted. Nothing is ever sent.
func TestProcess_CrashBetweenClaimAndSend(t *testing.T) {
	h := newHarness(t)
	if _, result, err := h.processor.Ledger.Claim(context.Background(),
		SendKey(userID, EventSignedUp, onceKey)); err != nil || result != Claimed {
		t.Fatalf("claim: %v %v", result, err)
	}

	if got := h.process(t, signedUpCall("m-1")); got != OutcomeInFlight || got.HTTPStatus() != http.StatusServiceUnavailable {
		t.Fatalf("fresh claim: got %s", got)
	}
	h.now = h.now.Add(StaleClaimAfter)
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeStaleClaim || got.HTTPStatus() != http.StatusOK {
		t.Fatalf("stale claim: got %s", got)
	}
	if got := h.process(t, signedUpCall("m-3")); got != OutcomeDuplicate {
		t.Fatalf("after settling: got %s", got)
	}
	if h.resend.count() != 0 {
		t.Fatalf("sent %d times after a crash; a duplicate is worse than a miss", h.resend.count())
	}
	if h.misses(OutcomeStaleClaim) != 1 {
		t.Fatalf("stale claim misses = %v, want 1", h.misses(OutcomeStaleClaim))
	}
}

// With the ledger unreachable nothing is sent, and RudderStack retries.
func TestProcess_KVDownSendsNothing(t *testing.T) {
	h := newHarness(t)
	h.nats.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got := h.processor.Process(ctx, h.log, signedUpCall("m-1"))
	if got != OutcomeLedgerUnavailable || got.HTTPStatus() != http.StatusServiceUnavailable {
		t.Fatalf("got %s", got)
	}
	if h.resend.count() != 0 {
		t.Fatal("sent with the ledger down")
	}
}

func TestProcess_ResendFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		first      Outcome
		code       int
		retrySends int // sends after the failed attempt is retried
		miss       Outcome
	}{
		{"429 is retried", http.StatusTooManyRequests, OutcomeRateLimited, http.StatusTooManyRequests, 1, ""},
		{"409 idempotent in progress is retried", http.StatusConflict, OutcomeRateLimited, http.StatusTooManyRequests, 1, ""},
		{"409 key already used counts as sent", statusInvalidIdempotent, OutcomeDuplicate, http.StatusOK, 0, ""},
		{"401 bad key is retried", http.StatusUnauthorized, OutcomeNotSent, http.StatusServiceUnavailable, 1, ""},
		{"5xx counts as sent and as a miss", http.StatusInternalServerError, OutcomeAmbiguous, http.StatusOK, 0, OutcomeAmbiguous},
		{"other 4xx is dropped and counted", http.StatusUnprocessableEntity, OutcomeRejected, http.StatusUnprocessableEntity, 0, OutcomeRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.status)
			got := h.process(t, agentCall())
			if got != tc.first || got.HTTPStatus() != tc.code {
				t.Fatalf("got %s (%d), want %s (%d)", got, got.HTTPStatus(), tc.first, tc.code)
			}
			h.process(t, agentCall())
			if h.resend.count() != tc.retrySends {
				t.Fatalf("sends after retry = %d, want %d", h.resend.count(), tc.retrySends)
			}
			if tc.miss != "" && h.misses(tc.miss) != 1 {
				t.Fatalf("misses{%s} = %v, want 1", tc.miss, h.misses(tc.miss))
			}
		})
	}
}

// With RetryAmbiguous, a 5xx is retried under the same
// Idempotency-Key, so Resend can refuse to start a second run.
func TestProcess_RetryAmbiguousReusesIdempotencyKey(t *testing.T) {
	h := newHarness(t, http.StatusBadGateway)
	h.processor.RetryAmbiguous = true
	if got := h.process(t, agentCall()); got != OutcomeResendError {
		t.Fatalf("got %s, want resend_error", got)
	}
	h.process(t, agentCall())
	if h.resend.count() != 1 || h.resend.sends[0].idempotencyKey != SendKey(userID, EventAgentConnected, onceKey) {
		t.Fatalf("unexpected sends %+v", h.resend.sends)
	}
}

// A Resend timeout after the request left is ambiguous: counted as sent and
// missed.
func TestProcess_TimeoutCountsAsSent(t *testing.T) {
	h := newHarness(t)
	sender := h.processor.Sender.(*ResendSender)
	sender.httpClient.Timeout = 50 * time.Millisecond
	h.resend.mu.Lock()
	h.resend.delay = 200 * time.Millisecond
	h.resend.mu.Unlock()
	got := h.process(t, signedUpCall("m-1"))
	if got != OutcomeAmbiguous || h.misses(OutcomeAmbiguous) != 1 {
		t.Fatalf("got %s, misses %v", got, h.misses(OutcomeAmbiguous))
	}
	h.resend.mu.Lock()
	h.resend.delay = 0
	h.resend.mu.Unlock()
	if got := h.process(t, signedUpCall("m-2")); got != OutcomeDuplicate {
		t.Fatalf("after a timeout: got %s, want duplicate", got)
	}
}

// The caller hangs up while the send waits for the limiter. The send runs
// detached, so it happens once and counts as sent, not as unclear.
func TestProcess_CallerHangingUpDoesNotCutTheSend(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	h.processor.Sender = hangUpFirst{next: h.processor.Sender, cancel: cancel}
	if got := h.processor.Process(ctx, h.log, signedUpCall("m-1")); got != OutcomeSent {
		t.Fatalf("got %s, want sent", got)
	}
	if h.resend.count() != 1 {
		t.Fatalf("sends = %d, want 1", h.resend.count())
	}
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeDuplicate || h.resend.count() != 1 {
		t.Fatalf("retry: got %s with %d sends", got, h.resend.count())
	}
}

// A request that never reaches Resend certainly sent nothing, so it is
// retried.
func TestProcess_UnreachableResendIsRetried(t *testing.T) {
	h := newHarness(t)
	h.processor.Sender = NewResendSender("re_test", &url.URL{Scheme: "http", Host: "127.0.0.1:1", Path: "/"}, 1000, time.Second)
	if got := h.process(t, agentCall()); got != OutcomeNotSent {
		t.Fatalf("got %s, want not_sent", got)
	}
	if _, result, err := h.processor.Ledger.Claim(context.Background(), SendKey(userID, EventAgentConnected, onceKey)); err != nil || result != Claimed {
		t.Fatalf("the claim was not released: %v %v", result, err)
	}
}

// The request's context ends after the send. The ledger writes still run,
// so the send is recorded rather than left pending.
func TestProcess_LedgerWritesSurviveCancelledRequest(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	h.processor.Sender = cancellingSender{next: h.processor.Sender, cancel: cancel}
	if got := h.processor.Process(ctx, h.log, signedUpCall("m-1")); got != OutcomeSent {
		t.Fatalf("got %s", got)
	}
	if got := h.process(t, signedUpCall("m-2")); got != OutcomeDuplicate {
		t.Fatalf("got %s, want duplicate", got)
	}
	if testutil.ToFloat64(h.metrics.MarkFailed) != 0 {
		t.Fatal("marking the send failed")
	}
}

// hangUpFirst cancels the caller's context before passing the send on.
type hangUpFirst struct {
	next   Sender
	cancel context.CancelFunc
}

func (h hangUpFirst) Send(ctx context.Context, in SendInput) error {
	h.cancel()
	return h.next.Send(ctx, in)
}

type cancellingSender struct {
	next   Sender
	cancel context.CancelFunc
}

func (c cancellingSender) Send(ctx context.Context, in SendInput) error {
	err := c.next.Send(ctx, in)
	c.cancel()
	return err
}

// A claim that can't be released after a failed send stays pending, so no
// retry can send it: the miss is counted at once.
func TestProcess_ReleaseFailureIsCountedAsMiss(t *testing.T) {
	h := newHarness(t, http.StatusTooManyRequests)
	h.processor.Sender = stoppingSender{next: h.processor.Sender, nats: h.nats}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if got := h.processor.Process(ctx, h.log, signedUpCall("m-1")); got != OutcomeRateLimited {
		t.Fatalf("got %s", got)
	}
	if h.misses(missReleaseFailed) != 1 {
		t.Fatalf("misses{release_failed} = %v, want 1", h.misses(missReleaseFailed))
	}
}

// stoppingSender stops NATS during the send, so the ledger writes after it
// fail.
type stoppingSender struct {
	next Sender
	nats *natsserver.Server
}

func (s stoppingSender) Send(ctx context.Context, in SendInput) error {
	err := s.next.Send(ctx, in)
	s.nats.Shutdown()
	return err
}

// The intake takes only its own share of Resend's limit. Past it, the call
// is retried rather than queued behind transactional email.
func TestProcess_OwnShareOfRateLimit(t *testing.T) {
	h := newHarness(t)
	_, base := newFakeResend(t)
	h.processor.Sender = NewResendSender("re_test", base, 1, 10*time.Millisecond)
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeSent {
		t.Fatalf("first: %s", got)
	}
	got := h.process(t, Call{Type: "track", Event: "MCP Used", UserID: userID, MessageID: "m-2"})
	if got != OutcomeRateLimited {
		t.Fatalf("over the share: got %s", got)
	}
}

func TestProcess_DryRunWritesNothing(t *testing.T) {
	h := newHarness(t)
	h.processor.DryRun = true
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeDryRun {
		t.Fatalf("got %s", got)
	}
	h.processor.DryRun = false
	if got := h.process(t, signedUpCall("m-1")); got != OutcomeSent {
		t.Fatalf("dry run left a ledger entry: got %s", got)
	}
}

func TestProcess_LogsCarryNoRawIDs(t *testing.T) {
	h := newHarness(t, http.StatusUnprocessableEntity, http.StatusInternalServerError, http.StatusUnauthorized)
	h.process(t, signedUpCall(messageID))
	h.process(t, Call{Type: "track", Event: "MCP Used", UserID: userID, MessageID: messageID + "-2"})
	h.process(t, Call{Type: "track", Event: "Tunnel Added", UserID: userID, MessageID: messageID + "-3"})
	h.process(t, Call{Type: "track", Event: "Proxy Added", UserID: userID, MessageID: messageID + "-4"})
	logs := h.logs.String()
	for _, secret := range []string{userID, messageID, "contact-1"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("%q was logged:\n%s", secret, logs)
		}
	}
}

func TestWorstStatus(t *testing.T) {
	for _, tc := range []struct {
		outcomes []Outcome
		want     int
	}{
		{nil, http.StatusOK},
		{[]Outcome{OutcomeSent, OutcomeDuplicate, OutcomeStaleClaim}, http.StatusOK},
		{[]Outcome{OutcomeSent, OutcomeRejected}, http.StatusUnprocessableEntity},
		{[]Outcome{OutcomeRejected, OutcomeRateLimited}, http.StatusTooManyRequests},
		{[]Outcome{OutcomeRateLimited, OutcomeNoUser}, http.StatusServiceUnavailable},
	} {
		if got := WorstStatus(tc.outcomes); got != tc.want {
			t.Errorf("WorstStatus(%v) = %d, want %d", tc.outcomes, got, tc.want)
		}
	}
}

// A stale claim that changes between being read and being settled is read
// again rather than assumed sent: here its owner released it, so this caller
// claims it and sends.
func TestLedger_StaleSettleRereadsAChangedClaim(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ledger := h.processor.Ledger
	key := SendKey(userID, EventSignedUp, onceKey)
	owner, _, err := ledger.Claim(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	h.now = h.now.Add(StaleClaimAfter)
	ledger.beforeSettle = func() {
		ledger.beforeSettle = nil
		if err := ledger.Release(ctx, owner); err != nil {
			t.Fatal(err)
		}
	}
	if _, result, err := ledger.Claim(ctx, key); err != nil || result != Claimed {
		t.Fatalf("got %v, %v; want Claimed after the owner released", result, err)
	}
}

// A claim that keeps changing under the settle gives up after three reads
// and asks the caller to retry.
func TestLedger_StaleSettleGivesUpAfterThreeTries(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	ledger := h.processor.Ledger
	key := SendKey(userID, EventSignedUp, onceKey)
	if _, _, err := ledger.Claim(ctx, key); err != nil {
		t.Fatal(err)
	}
	h.now = h.now.Add(StaleClaimAfter)
	stale, _ := json.Marshal(ledgerEntry{State: statePending, At: h.now.Add(-StaleClaimAfter)})
	ledger.beforeSettle = func() {
		if _, err := ledger.Sent.Put(ctx, key, stale); err != nil {
			t.Fatal(err)
		}
	}
	if _, result, err := ledger.Claim(ctx, key); err != nil || result != InFlight {
		t.Fatalf("got %v, %v; want InFlight", result, err)
	}
}

// failingLookup fails with an error quoting the user ID, as a Kubernetes
// NotFound does with an object name.
type failingLookup struct{}

func (failingLookup) Lookup(context.Context, string) (string, bool, error) {
	return "", false, apierrors.NewNotFound(schema.GroupResource{Resource: "contacts"}, "user-"+userID)
}

func TestProcess_LookupErrorIsRetriedAndNotQuoted(t *testing.T) {
	h := newHarness(t)
	h.processor.Contacts = failingLookup{}
	if got := h.process(t, agentCall()); got != OutcomeLookupError || got.HTTPStatus() != http.StatusServiceUnavailable {
		t.Fatalf("got %s", got)
	}
	if strings.Contains(h.logs.String(), userID) || !strings.Contains(h.logs.String(), "NotFound") {
		t.Fatalf("the lookup error was not logged by reason only:\n%s", h.logs)
	}
}
