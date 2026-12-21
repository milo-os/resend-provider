package webhook

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	svix "github.com/svix/svix-webhooks/go"
)

// helper to create svix webhook with deterministic secret
func newTestSvix() *svix.Webhook {
	secret := "whsec_c2VjcmV0LWtleQ==" // base64 "secret-key"
	wh, _ := svix.NewWebhook(secret)
	return wh
}

// helper to create signature headers for payload
func makeHeaders(wh *svix.Webhook, payload []byte) http.Header {
	timestamp := time.Now()
	msgID := "msg_123"
	sig, _ := wh.Sign(msgID, timestamp, payload)
	h := http.Header{}
	h.Set("svix-id", msgID)
	h.Set("svix-timestamp", strconv.FormatInt(timestamp.Unix(), 10))
	h.Set("svix-signature", sig)
	return h
}

func TestResponseHelpers(t *testing.T) {
	cases := []struct {
		name   string
		resp   Response
		expect int
	}{
		{"OK", OkResponse(), http.StatusOK},
		{"BadRequest", BadRequestResponse(), http.StatusBadRequest},
		{"MethodNotAllowed", MethodNotAllowedResponse(), http.StatusMethodNotAllowed},
		{"InternalServerError", InternalServerErrorResponse(), http.StatusInternalServerError},
		{"NotFound", NotFoundResponse(), http.StatusNotFound},
		{"Conflict", ConflictResponse(), http.StatusConflict},
		{"Unauthorized", UnauthorizedResponse(), http.StatusUnauthorized},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.resp.HttpStatus != tc.expect {
				t.Fatalf("unexpected status, got %d want %d", tc.resp.HttpStatus, tc.expect)
			}
		})
	}
}

// test handler that records invocation
type testHandler struct {
	called bool
	resp   Response
}

func (h *testHandler) Handle(ctx context.Context, req Request) Response {
	h.called = true
	return h.resp
}

func TestServeHTTP_MethodNotAllowed(t *testing.T) {
	handler := &testHandler{resp: OkResponse()}
	wh := &Webhook{Handler: handler}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rr := httptest.NewRecorder()

	wh.ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected %d got %d", http.StatusMethodNotAllowed, rr.Code)
	}
	if allow := rr.Header().Get("Allow"); allow != http.MethodPost {
		t.Fatalf("expected Allow header %s got %s", http.MethodPost, allow)
	}
	if handler.called {
		t.Fatalf("handler should not be called for MethodNotAllowed")
	}
}

func TestServeHTTP_InvalidSignature(t *testing.T) {
	payload := []byte(`{"foo":"bar"}`)
	wh := &Webhook{Handler: &testHandler{resp: OkResponse()}, svix: newTestSvix()}

	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload))
	// do not set required svix headers -> invalid signature
	rr := httptest.NewRecorder()

	wh.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected %d got %d", http.StatusUnauthorized, rr.Code)
	}
}

func TestServeHTTP_BadRequest(t *testing.T) {
	payload := []byte(`{"bad json"`)
	wh := &Webhook{Handler: &testHandler{resp: OkResponse()}, svix: newTestSvix()}

	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload))
	req.Header = makeHeaders(wh.svix, payload)
	rr := httptest.NewRecorder()

	wh.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected %d got %d", http.StatusBadRequest, rr.Code)
	}
}

func TestServeHTTP_Success(t *testing.T) {
	payload := []byte(`{"type":"email.sent","created_at":"2024-01-01T00:00:00Z","data":{}}`)
	handler := &testHandler{resp: OkResponse()}
	wh := &Webhook{Handler: handler, svix: newTestSvix()}

	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload))
	req.Header = makeHeaders(wh.svix, payload)
	rr := httptest.NewRecorder()

	wh.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected %d got %d", http.StatusOK, rr.Code)
	}
	if !handler.called {
		t.Fatalf("handler was not called on success path")
	}
}

// serve posts a signed payload to a Webhook whose handler is a testHandler,
// logging through ctx.
func serve(t *testing.T, ctx context.Context, payload []byte) (int, *testHandler) {
	t.Helper()
	handler := &testHandler{resp: OkResponse()}
	wh := &Webhook{Handler: handler, svix: newTestSvix()}
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload)).WithContext(ctx)
	req.Header = makeHeaders(wh.svix, payload)
	rr := httptest.NewRecorder()
	wh.ServeHTTP(rr, req)
	return rr.Code, handler
}

// The payloads below follow the examples in Resend's webhook docs.
const (
	suppressedPayload = `{"type":"email.suppressed","created_at":"2026-11-17T19:32:22.980Z","data":{
		"broadcast_id":"8b146471-e88e-4322-86af-016cd36fd216","created_at":"2026-11-17T19:32:22.980Z",
		"email_id":"56761188-7520-42d8-8898-ff6fc54ce618","from":"Acme <onboarding@resend.dev>",
		"to":["` + recipientAddress + `"],"subject":"Sending this example","template_id":"",
		"suppressed":{"message":"Recipient is on the suppression list","type":"OnAccountSuppressionList"},
		"tags":{"category":"confirm_email"}}}`
	topicsPayload = `{"type":"contact.topics.updated","created_at":"2026-11-17T19:32:22.980Z","data":{
		"email":"` + contactAddress + `",
		"topics":[{"id":"b6d24b8e-af0b-4c3c-be0c-359bbd97381e","subscription":"opt_out"}]}}`
	suppressionAddedPayload = `{"type":"suppression.added","created_at":"2026-11-17T19:32:22.980Z","data":{
		"id":"e169aa45-1ecf-4183-9955-b1499d5701d3","email":"` + contactAddress + `",
		"origin":"bounce","source_id":"4ef9a417-02e9-4d39-ad75-9611e0fcc33c",
		"created_at":"2026-11-17T19:32:22.980Z"}}`
)

func TestServeHTTP_SuppressedReachesHandler(t *testing.T) {
	code, handler := serve(t, context.Background(), []byte(suppressedPayload))
	if code != http.StatusOK {
		t.Fatalf("expected %d got %d", http.StatusOK, code)
	}
	if !handler.called {
		t.Fatalf("handler was not called for email.suppressed")
	}
}

// Event types Milo can't record, and event types this service doesn't know,
// are acknowledged without reaching the handler, so Resend stops retrying
// them. Their logs carry no address.
func TestServeHTTP_UnhandledEventsAcknowledged(t *testing.T) {
	for name, payload := range map[string]string{
		"contact.topics.updated": topicsPayload,
		"suppression.added":      suppressionAddedPayload,
		"unknown":                `{"type":"domain.created","created_at":"2026-11-17T19:32:22.980Z","data":{}}`,
		"inbox":                  `{"type":"inbox.email.received","data":{"from":"` + contactAddress + `"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var out strings.Builder
			code, handler := serve(t, capturingContext(&out), []byte(payload))
			if code != http.StatusOK {
				t.Fatalf("expected %d got %d", http.StatusOK, code)
			}
			if handler.called {
				t.Fatalf("handler should not be called")
			}
			assertNotLogged(t, out.String(), contactAddress)
		})
	}
}

// A known event type whose payload doesn't parse is still refused.
func TestServeHTTP_MalformedKnownEventRejected(t *testing.T) {
	code, handler := serve(t, context.Background(),
		[]byte(`{"type":"suppression.added","data":{"id":42}}`))
	if code != http.StatusBadRequest {
		t.Fatalf("expected %d got %d", http.StatusBadRequest, code)
	}
	if handler.called {
		t.Fatalf("handler should not be called")
	}
}

// A badly signed request is refused whatever its type, so a forged event is
// never acknowledged.
func TestServeHTTP_BadSignatureRejectedForEveryType(t *testing.T) {
	for _, payload := range []string{suppressedPayload, topicsPayload, suppressionAddedPayload,
		`{"type":"domain.created","data":{}}`} {
		handler := &testHandler{resp: OkResponse()}
		wh := &Webhook{Handler: handler, svix: newTestSvix()}
		other, _ := svix.NewWebhook("whsec_b3RoZXIta2V5") // a different key
		req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader([]byte(payload)))
		req.Header = makeHeaders(other, []byte(payload))
		rr := httptest.NewRecorder()
		wh.ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("expected %d got %d", http.StatusUnauthorized, rr.Code)
		}
		if handler.called {
			t.Fatalf("handler should not be called")
		}
	}
}
