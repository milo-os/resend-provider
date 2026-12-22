package lifecycle

import (
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// A body mixing a call that can be sent with one whose person has no
// Contact yet is retried as a whole. The retry sends only what is left.
func TestHandler_LiveBodyIsRetriedUntilEveryCallIsDone(t *testing.T) {
	h := newHarness(t)
	ti := newTestIntake(t, nil, 0)
	ti.handler.opts.DryRun = false
	ti.handler.opts.Processor = h.processor
	h.processor.Metrics = NewSendMetrics(prometheus.NewRegistry())
	h.processor.Contacts = contacts{userID: "contact-1"}

	body := `[` + signedUp + `,{"type":"track","event":"MCP Used","userId":"unapproved-user","messageId":"m-9"}]`
	if got := ti.post(t, "Bearer "+currentToken, body).Code; got != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503 so RudderStack retries", got)
	}
	if h.resend.count() != 1 {
		t.Fatalf("sends = %d, want the sign-up only", h.resend.count())
	}

	h.processor.Contacts = contacts{userID: "contact-1", "unapproved-user": "contact-2"}
	if got := ti.post(t, "Bearer "+currentToken, body).Code; got != http.StatusOK {
		t.Fatalf("retry: got %d, want 200", got)
	}
	if h.resend.count() != 2 {
		t.Fatalf("sends = %d, want the sign-up once and the agent once", h.resend.count())
	}
}

// A body that runs past its budget defers its remaining calls, so the
// answer reaches RudderStack in time; the retry sends what was left.
func TestHandler_BodyBudgetDefersRemainingCalls(t *testing.T) {
	h := newHarness(t)
	ti := newTestIntake(t, nil, 0)
	ti.handler.opts.DryRun = false
	ti.handler.opts.Processor = h.processor
	h.processor.Metrics = NewSendMetrics(prometheus.NewRegistry())
	// Each reading of the clock moves it a second, against a two second
	// budget.
	clock := time.Unix(0, 0)
	ti.handler.opts.Now = func() time.Time { clock = clock.Add(time.Second); return clock }
	ti.handler.opts.BodyBudget = 2 * time.Second

	body := `[` + signedUp + `,
		{"type":"track","event":"MCP Used","userId":"` + userID + `","messageId":"m-2"},
		{"type":"track","event":"Tunnel Added","userId":"` + userID + `","messageId":"m-3"}]`
	if got := ti.post(t, "Bearer "+currentToken, body).Code; got != http.StatusTooManyRequests {
		t.Fatalf("got %d, want 429 for the deferred calls", got)
	}
	sentFirst := h.resend.count()
	if sentFirst == 0 || sentFirst == 3 {
		t.Fatalf("sent %d of 3; want some sent and some deferred", sentFirst)
	}
	ti.handler.opts.BodyBudget = time.Hour
	if got := ti.post(t, "Bearer "+currentToken, body).Code; got != http.StatusOK {
		t.Fatalf("retry: got %d", got)
	}
	if h.resend.count() != 3 {
		t.Fatalf("sends = %d, want each event once", h.resend.count())
	}
}
