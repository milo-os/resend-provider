package lifecycle

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"golang.org/x/time/rate"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Test secrets and personal data. None of them may appear in a log line.
const (
	currentToken  = "current-token-0123456789abcdefghijklmnop"
	previousToken = "previous-token-0123456789abcdefghijklmno"
	logKey        = "log-key-0123456789abcdefghijklmnopqrstuv"
	userID        = "user-raw-id-31337"
	messageID     = "message-raw-id-4242"
	email         = "someone@example.test"
)

type testIntake struct {
	handler *Handler
	metrics *Metrics
	logs    *strings.Builder
	logIDs  *LogIDs
}

func newTestIntake(t *testing.T, limiter *rate.Limiter, maxBody int64) *testIntake {
	t.Helper()
	auth, err := NewAuthenticator(currentToken, previousToken)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := NewLogIDs(logKey)
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	metrics := NewMetrics(reg)
	processor := &Processor{DryRun: true, Metrics: NewSendMetrics(reg), LogIDs: ids}
	return &testIntake{
		handler: NewHandler(Options{
			Auth: auth, LogIDs: ids, Metrics: metrics, Limiter: limiter, MaxBodyBytes: maxBody,
			DryRun: true, Processor: processor,
		}),
		metrics: metrics,
		logs:    &strings.Builder{},
		logIDs:  ids,
	}
}

// post sends body with the given Authorization header and returns the code.
func (ti *testIntake) post(t *testing.T, authorization, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	ctx := logf.IntoContext(context.Background(), funcr.New(func(prefix, args string) {
		ti.logs.WriteString(prefix + " " + args + "\n")
	}, funcr.Options{Verbosity: 10}))
	rec := httptest.NewRecorder()
	ti.handler.ServeHTTP(rec, req.WithContext(ctx))
	return rec
}

const signedUp = `{"type":"track","event":"Signed Up","userId":"` + userID + `","messageId":"` + messageID +
	`","properties":{"email":"` + email + `"},"context":{"traits":{"email":"` + email + `"}}}`

func TestAuthentication(t *testing.T) {
	for name, tc := range map[string]struct {
		authorization string
		want          int
	}{
		"missing":             {"", http.StatusUnauthorized},
		"wrong":               {"Bearer wrong-token-0123456789abcdefghijklmnopq", http.StatusUnauthorized},
		"prefix of current":   {"Bearer " + currentToken[:len(currentToken)-1], http.StatusUnauthorized},
		"current plus suffix": {"Bearer " + currentToken + "x", http.StatusUnauthorized},
		"basic scheme":        {"Basic " + currentToken, http.StatusUnauthorized},
		"no scheme":           {currentToken, http.StatusUnauthorized},
		"empty bearer":        {"Bearer ", http.StatusUnauthorized},
		"current":             {"Bearer " + currentToken, http.StatusOK},
		"previous, rotating":  {"Bearer " + previousToken, http.StatusOK},
		"lowercase scheme":    {"bearer " + currentToken, http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			ti := newTestIntake(t, nil, 0)
			if got := ti.post(t, tc.authorization, signedUp).Code; got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}
}

// After rotation the old token is removed and stops working.
func TestAuthenticationAfterRotation(t *testing.T) {
	auth, err := NewAuthenticator("", previousToken)
	if err != nil {
		t.Fatal(err)
	}
	for token, want := range map[string]bool{previousToken: true, currentToken: false} {
		req := httptest.NewRequest(http.MethodPost, Path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		if got := auth.Authenticate(req); got != want {
			t.Fatalf("token %q: got %v, want %v", token[:8], got, want)
		}
	}
}

func TestNewAuthenticatorRefusesBadConfig(t *testing.T) {
	for name, tokens := range map[string][]string{
		"none":      {},
		"all empty": {"", ""},
		"too short": {"tok3n-too-brief"},
		"three":     {currentToken, previousToken, currentToken + "3"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewAuthenticator(tokens...)
			if err == nil {
				t.Fatal("want an error")
			}
			for _, token := range tokens {
				if token != "" && strings.Contains(err.Error(), token) {
					t.Fatalf("the error quotes a token: %v", err)
				}
			}
		})
	}
}

func TestOversizedBodyIsRefused(t *testing.T) {
	ti := newTestIntake(t, nil, 64)
	rec := ti.post(t, "Bearer "+currentToken, signedUp)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %d, want 413", rec.Code)
	}
	if n := testutil.CollectAndCount(ti.metrics.Calls); n != 0 {
		t.Fatalf("counted calls from a refused body")
	}
}

func TestBadBodiesAreRefused(t *testing.T) {
	for name, body := range map[string]string{
		"not JSON":        `{"type":"track",`,
		"empty":           ``,
		"empty array":     `[]`,
		"no type":         `{"event":"Signed Up","userId":"` + userID + `"}`,
		"element no type": `[{"type":"identify"},{"userId":"` + userID + `"}]`,
		"wrong type":      `{"type":42}`,
		"array of junk":   `[1,2]`,
	} {
		t.Run(name, func(t *testing.T) {
			ti := newTestIntake(t, nil, 0)
			if got := ti.post(t, "Bearer "+currentToken, body).Code; got != http.StatusBadRequest {
				t.Fatalf("got %d, want 400", got)
			}
			if strings.Contains(ti.logs.String(), userID) {
				t.Fatalf("a refused body's user ID was logged:\n%s", ti.logs)
			}
		})
	}
}

func TestContentTypeAndMethodAndPath(t *testing.T) {
	ti := newTestIntake(t, nil, 0)
	req := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(signedUp))
	req.Header.Set("Authorization", "Bearer "+currentToken)
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()
	ti.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain: got %d, want 415", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, Path, nil)
	rec = httptest.NewRecorder()
	ti.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("GET: got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/lifecycle/v1/other", nil)
	rec = httptest.NewRecorder()
	ti.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("other path: got %d", rec.Code)
	}
}

// An array body is classified call by call.
func TestArrayBodyIsClassified(t *testing.T) {
	ti := newTestIntake(t, nil, 0)
	body := `[` + signedUp + `,
		{"type":"identify","userId":"` + userID + `","traits":{"email":"` + email + `"}},
		{"type":"track","event":"MCP Used","userId":"` + userID + `"},
		{"type":"track","event":"Signed Up","anonymousId":"anon-1"},
		{"type":"track","event":"Page Viewed","userId":"` + userID + `"},
		{"type":"group","groupId":"org-1"},
		{"type":"weird","userId":"` + userID + `"}]`
	if got := ti.post(t, "Bearer "+currentToken, body).Code; got != http.StatusOK {
		t.Fatalf("got %d, want 200", got)
	}
	for _, tc := range []struct {
		typ, result string
		want        float64
	}{
		{"track", ResultMapped, 2},
		{"track", ResultAnonymous, 1},
		{"track", ResultIgnored, 1},
		{"identify", ResultIgnored, 1},
		{"group", ResultIgnored, 1},
		{"other", ResultIgnored, 1},
	} {
		if got := testutil.ToFloat64(ti.metrics.Calls.WithLabelValues(tc.typ, tc.result)); got != tc.want {
			t.Errorf("calls{%s,%s} = %v, want %v", tc.typ, tc.result, got, tc.want)
		}
	}
	if got := testutil.ToFloat64(ti.metrics.Events.WithLabelValues("user.signed_up", "true")); got != 1 {
		t.Errorf("events{user.signed_up} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(ti.metrics.Events.WithLabelValues("agent.connected", "true")); got != 1 {
		t.Errorf("events{agent.connected} = %v, want 1", got)
	}
}

func TestRateLimit(t *testing.T) {
	now := time.Unix(0, 0)
	ti := newTestIntake(t, rate.NewLimiter(1, 2), 0)
	ti.handler.opts.Now = func() time.Time { return now }

	// Unauthenticated requests don't use up the limit.
	for range 5 {
		if got := ti.post(t, "Bearer wrong-token-0123456789abcdefghijklmnopq", signedUp).Code; got != http.StatusUnauthorized {
			t.Fatalf("got %d, want 401", got)
		}
	}
	for i := range 2 {
		if got := ti.post(t, "Bearer "+currentToken, signedUp).Code; got != http.StatusOK {
			t.Fatalf("request %d: got %d, want 200", i, got)
		}
	}
	rec := ti.post(t, "Bearer "+currentToken, signedUp)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("over the limit: got %d, Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	now = now.Add(time.Second)
	if got := ti.post(t, "Bearer "+currentToken, signedUp).Code; got != http.StatusOK {
		t.Fatalf("after a second: got %d, want 200", got)
	}
	if got := testutil.ToFloat64(ti.metrics.Requests.WithLabelValues("429")); got != 1 {
		t.Fatalf("requests{429} = %v, want 1", got)
	}
}

// Neither a token, an email address nor a raw user or message ID is ever
// logged, on any path; user and message IDs appear only as HMACs.
func TestLogsCarryNoSecretsOrPersonalData(t *testing.T) {
	ti := newTestIntake(t, rate.NewLimiter(1, 3), 128)
	ti.post(t, "Bearer "+currentToken, signedUp)       // oversized
	ti.handler.opts.MaxBodyBytes = DefaultMaxBodyBytes // now accepted
	ti.post(t, "Bearer "+currentToken, signedUp)       // mapped
	ti.post(t, "Bearer "+previousToken, `[{"type":"identify","userId":"`+userID+`","messageId":"`+messageID+
		`","traits":{"email":"`+email+`"}}]`) // ignored
	ti.post(t, "Bearer "+currentToken, `{"type":"track","userId":"`+email+`",`) // unparsable
	ti.post(t, "Bearer "+currentToken+"-wrong", signedUp)                       // refused
	ti.post(t, "Bearer "+currentToken, signedUp)                                // limited

	logs := ti.logs.String()
	if logs == "" {
		t.Fatal("nothing was logged")
	}
	for _, secret := range []string{currentToken, previousToken, logKey, userID, messageID, email} {
		if strings.Contains(logs, secret) {
			t.Fatalf("%q was logged:\n%s", secret, logs)
		}
	}
	if !strings.Contains(logs, ti.logIDs.ID(userID)) || !strings.Contains(logs, ti.logIDs.ID(messageID)) {
		t.Fatalf("logs lack the user and message ID HMACs:\n%s", logs)
	}
}

func TestAuthenticationHeaderEdgeCases(t *testing.T) {
	auth, err := NewAuthenticator(currentToken)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		headers []string
		want    bool
	}{
		"double space":           {[]string{"Bearer  " + currentToken}, false},
		"trailing space":         {[]string{"Bearer " + currentToken + " "}, false},
		"first of two is right":  {[]string{"Bearer " + currentToken, "Bearer wrong"}, true},
		"second of two is right": {[]string{"Bearer wrong", "Bearer " + currentToken}, false},
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, Path, nil)
			for _, h := range tc.headers {
				req.Header.Add("Authorization", h)
			}
			if got := auth.Authenticate(req); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSecretsMustBeClean(t *testing.T) {
	for name, tokens := range map[string][]string{
		"trailing newline": {currentToken + "\n"},
		"inner space":      {"has a space 0123456789abcdefghijklmnopq"},
		"same twice":       {currentToken, currentToken},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := NewAuthenticator(tokens...); err == nil {
				t.Fatal("want an error")
			}
		})
	}
	if _, err := NewLogIDs(logKey + "\n"); err == nil {
		t.Fatal("a log key with a newline was accepted")
	}
}

// The request limit counts requests, so the calls in one body are capped.
func TestTooManyCallsAreRefused(t *testing.T) {
	call := `{"type":"track","event":"Signed Up","userId":"u"}`
	for n, want := range map[int]int{MaxCallsPerRequest: http.StatusOK, MaxCallsPerRequest + 1: http.StatusRequestEntityTooLarge} {
		ti := newTestIntake(t, nil, 0)
		body := "[" + strings.TrimSuffix(strings.Repeat(call+",", n), ",") + "]"
		if got := ti.post(t, "Bearer "+currentToken, body).Code; got != want {
			t.Fatalf("%d calls: got %d, want %d", n, got, want)
		}
	}
}
