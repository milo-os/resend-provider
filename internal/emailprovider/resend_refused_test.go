package emailprovider

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/resend/resend-go/v3"
)

const (
	refusedDomainMessage = "Invalid `to` field. Please use our testing email address instead of domains like `example.com`."
	refusedFormatMessage = "Invalid `to` field. The email address needs to follow the `email@example.com` or `Name <email@example.com>` format."
)

func resendError(status int, name, message string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, status, map[string]any{"statusCode": status, "name": name, "message": message})
	}
}

func sendTestEmail(ctx context.Context, p *ResendEmailProvider) error {
	_, err := p.SendEmail(ctx, SendEmailInput{
		From: "from@example.com", To: []string{"to@example.com"}, Subject: "s",
		HtmlBody: "<p>h</p>", IdempotencyKey: "uid-123",
	})
	return err
}

// Only a refused recipient is terminal. Every other failure must stay a plain
// error, which the controller retries.
func TestSendEmail_ClassifiesRefusedRecipient(t *testing.T) {
	// Longer than the part of the body the provider inspects.
	long := strings.Repeat("x", 16<<10) + " end-of-message"

	tests := []struct {
		name          string
		status        int
		errName       string
		message       string
		wantRefused   bool
		wantRateLimit bool
	}{
		{name: "refused domain", status: 422, errName: "validation_error", message: refusedDomainMessage, wantRefused: true},
		{name: "refused format", status: 422, errName: "validation_error", message: refusedFormatMessage, wantRefused: true},

		{name: "bad from", status: 422, errName: "validation_error", message: "Invalid `from` field. The email address needs to follow the `email@example.com` or `Name <email@example.com>` format."},
		{name: "bad reply_to", status: 422, errName: "validation_error", message: "Invalid `reply_to` field."},
		{name: "bad cc", status: 422, errName: "validation_error", message: "Invalid `cc` field."},
		{name: "missing field", status: 422, errName: "missing_required_field", message: "Missing `to` field."},
		{name: "to message under another name", status: 422, errName: "invalid_parameter", message: refusedDomainMessage},
		{name: "to message on a 400", status: 400, errName: "validation_error", message: refusedDomainMessage},
		{name: "to message on a 403", status: 403, errName: "validation_error", message: refusedDomainMessage},
		{name: "to text later in the message", status: 422, errName: "validation_error", message: "Invalid `from` field, not an Invalid `to` field."},
		{name: "API key invalid 400", status: 400, errName: "validation_error", message: "API key is invalid"},
		{name: "API key invalid 401", status: 401, errName: "validation_error", message: "API key is invalid"},
		{name: "unverified domain", status: 403, errName: "validation_error", message: "The example.com domain is not verified."},
		{name: "testing-only sender", status: 403, errName: "validation_error", message: "You can only send testing emails to your own email address."},
		{name: "suspended API key", status: 403, errName: "suspended_api_key", message: "This API key is suspended."},
		{name: "not found", status: 404, errName: "not_found", message: "The requested endpoint does not exist."},
		{name: "idempotency key reused", status: 409, errName: "invalid_idempotent_request", message: "Same idempotency key used with a different request payload."},
		{name: "idempotent request in flight", status: 409, errName: "concurrent_idempotent_requests", message: "Same idempotency key used while original request is still in progress."},
		{name: "rate limit", status: 429, errName: "rate_limit_exceeded", message: "Too many requests.", wantRateLimit: true},
		{name: "daily quota", status: 429, errName: "daily_quota_exceeded", message: "You have reached your daily email sending quota.", wantRateLimit: true},
		{name: "monthly quota", status: 429, errName: "monthly_quota_exceeded", message: "You have reached your monthly email sending quota.", wantRateLimit: true},
		{name: "server error", status: 500, errName: "application_error", message: "An unexpected error occurred."},
		{name: "unavailable", status: 503, errName: "service_unavailable", message: "Service unavailable."},
		{name: "long 422", status: 422, errName: "validation_error", message: "Invalid `from` field. " + long},
		{name: "long 429", status: 429, errName: "rate_limit_exceeded", message: long, wantRateLimit: true},
		{name: "long 500", status: 500, errName: "application_error", message: long},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var log requestLog
			p := newTestProvider(t, log.wrap(t, resendError(tt.status, tt.errName, tt.message)))

			err := sendTestEmail(context.Background(), p)
			if err == nil {
				t.Fatal("expected an error")
			}
			var refused *RecipientRefusedError
			if got := errors.As(err, &refused); got != tt.wantRefused {
				t.Errorf("refused = %t, want %t: %v", got, tt.wantRefused, err)
			}
			if !strings.Contains(err.Error(), tt.message) {
				t.Errorf("error lost Resend's message: %.200s", err)
			}
			var rateLimit *resend.RateLimitError
			if got := errors.As(err, &rateLimit); got != tt.wantRateLimit {
				t.Errorf("errors.As RateLimitError = %t, want %t", got, tt.wantRateLimit)
			}
			if got := errors.Is(err, resend.ErrRateLimit); got != tt.wantRateLimit {
				t.Errorf("errors.Is ErrRateLimit = %t, want %t", got, tt.wantRateLimit)
			}
			if got := log.posts("/emails"); got != 1 {
				t.Errorf("got %d sends, want 1", got)
			}
		})
	}
}

// A response that can't be read as Resend's error says nothing about the
// recipient.
func TestSendEmail_UnreadableFailureIsNotRefused(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    string // substring of the error
	}{
		{
			name: "non-JSON 422",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, refusedDomainMessage)
			},
			want: "422 Unprocessable Entity",
		},
		{
			name: "422 cut off mid-body",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", "500")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `{"name":"validation_error","message":"Invalid `+"`to`"+` field`)
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			},
			want: "422 Unprocessable Entity",
		},
		{
			name:    "dropped connection",
			handler: func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
			want:    "EOF",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := sendTestEmail(context.Background(), newTestProvider(t, tt.handler))
			if err == nil {
				t.Fatal("expected an error")
			}
			var refused *RecipientRefusedError
			if errors.As(err, &refused) {
				t.Errorf("must not be refused: %v", err)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestSendEmail_ContextFailureIsNotRefused(t *testing.T) {
	tests := []struct {
		name string
		// ctx returns the send's context and, when the context is cancelled
		// while the request is in flight, the function that cancels it.
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{
			name: "cancelled before the request",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
			want: context.Canceled,
		},
		{
			name: "cancelled while waiting for Resend",
			ctx:  func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) },
			want: context.Canceled,
		},
		{
			name: "deadline passed",
			ctx: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), time.Unix(0, 0))
			},
			want: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := tt.ctx()
			defer cancel()
			release := make(chan struct{})
			p := newTestProvider(t, func(http.ResponseWriter, *http.Request) {
				cancel()
				<-release
			})
			// Runs before the server's cleanup, which waits for the handler.
			t.Cleanup(func() { close(release) })

			err := sendTestEmail(ctx, p)
			if !errors.Is(err, tt.want) {
				t.Fatalf("got %v, want %v", err, tt.want)
			}
			var refused *RecipientRefusedError
			if errors.As(err, &refused) {
				t.Errorf("must not be refused: %v", err)
			}
		})
	}
}
