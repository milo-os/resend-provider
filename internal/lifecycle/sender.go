package lifecycle

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/resend/resend-go/v3"
	"golang.org/x/time/rate"
)

// Errors a send is classified into, so the caller can answer RudderStack.
var (
	// ErrRateLimited means Resend, or the intake's own share of Resend's
	// limit, refused the send for now. RudderStack should retry.
	ErrRateLimited = errors.New("rate limited")
	// ErrRejected means Resend refused the event for good, such as an
	// unknown contact or a payload the schema rejects. Retrying won't help.
	ErrRejected = errors.New("rejected by Resend")
	// ErrNotSent means the event certainly didn't start a run: the request
	// never reached Resend, or Resend refused it for a reason a retry can
	// fix, such as a bad API key. RudderStack should retry.
	ErrNotSent = errors.New("not sent")
	// ErrAlreadyAccepted means Resend already accepted an event with this
	// idempotency key.
	ErrAlreadyAccepted = errors.New("already accepted by Resend")
)

// Any other send error is ambiguous: the event may or may not have started
// a run, such as after a Resend 5xx or a timeout once the request left.

// Resend's 409 error names.
const (
	nameConcurrentIdempotent = "concurrent_idempotent_requests"
	nameInvalidIdempotent    = "invalid_idempotent_request"
)

// SendInput is one event for one contact.
type SendInput struct {
	Event     string
	ContactID string
	Payload   map[string]any
	// IdempotencyKey is sent as Resend's Idempotency-Key header. Resend's
	// send-event docs say a repeat within 24 hours starts no new run.
	IdempotencyKey string
}

// Sender sends lifecycle events to Resend.
type Sender interface {
	Send(ctx context.Context, in SendInput) error
}

// statusError is a non-2xx answer from Resend. Only the status and Resend's
// error name are kept; messages can quote request values.
type statusError struct {
	Status int
	Name   string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("resend answered %d %s", e.Status, e.Name)
}

// statusTransport turns non-2xx answers other than 429, which the SDK
// reports itself, into a statusError the caller can classify. The SDK
// otherwise keeps only the message.
type statusTransport struct {
	base http.RoundTripper
}

func (t statusTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil || resp.StatusCode < 300 || resp.StatusCode == http.StatusTooManyRequests {
		return resp, err
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Name string `json:"name"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 8<<10)).Decode(&body)
	return nil, &statusError{Status: resp.StatusCode, Name: body.Name}
}

// ResendSender sends events through Resend's API, within its own share of
// the team's rate limit.
type ResendSender struct {
	client     *resend.Client
	httpClient *http.Client
	// limiter is the intake's share of Resend's per-team limit, which
	// transactional email shares.
	limiter *rate.Limiter
	// maxWait bounds how long a send waits for the limiter before answering
	// ErrRateLimited.
	maxWait time.Duration
}

// NewResendSender returns a sender using apiKey, at most perSecond requests
// a second. A nil baseURL keeps Resend's.
func NewResendSender(apiKey string, baseURL *url.URL, perSecond float64, maxWait time.Duration) *ResendSender {
	httpClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: statusTransport{base: http.DefaultTransport},
	}
	client := resend.NewCustomClient(httpClient, apiKey)
	if baseURL != nil {
		client.BaseURL = baseURL
	}
	return &ResendSender{client: client, httpClient: httpClient, limiter: rate.NewLimiter(rate.Limit(perSecond), 1), maxWait: maxWait}
}

// wait takes a request from the intake's share of the limit, or answers
// ErrRateLimited if that would take longer than maxWait.
func (s *ResendSender) wait(ctx context.Context) error {
	waitCtx, cancel := context.WithTimeout(ctx, s.maxWait)
	defer cancel()
	if err := s.limiter.Wait(waitCtx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: the intake's share of the Resend limit is used up", ErrRateLimited)
	}
	return nil
}

// classify maps a Resend error onto the errors above, or leaves it as an
// ambiguous failure.
func classify(err error) error {
	var limited *resend.RateLimitError
	if errors.As(err, &limited) {
		return fmt.Errorf("%w: resend answered 429", ErrRateLimited)
	}
	var status *statusError
	if errors.As(err, &status) {
		switch {
		case status.Status == http.StatusConflict && status.Name == nameConcurrentIdempotent:
			// The first request with this key is still running.
			return fmt.Errorf("%w: %s", ErrRateLimited, status)
		case status.Status == http.StatusConflict && status.Name == nameInvalidIdempotent:
			// The key was used before, so the first request was accepted.
			return fmt.Errorf("%w: %s", ErrAlreadyAccepted, status)
		case status.Status == http.StatusUnauthorized, status.Status == http.StatusForbidden,
			status.Status == http.StatusRequestTimeout, status.Status == http.StatusTooEarly:
			// A key or timing problem: Resend did nothing, and a retry can
			// succeed once it's fixed.
			return fmt.Errorf("%w: %s", ErrNotSent, status)
		case status.Status >= 400 && status.Status < 500:
			return fmt.Errorf("%w: %s", ErrRejected, status)
		default:
			return status
		}
	}
	if neverLeft(err) {
		return fmt.Errorf("%w: the request never reached Resend", ErrNotSent)
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		// Keep the cause, not the URL.
		return fmt.Errorf("resend request failed: %w", urlErr.Err)
	}
	return err
}

// neverLeft reports whether a transport error happened before the request
// could reach Resend: dialling, name lookup or certificate checks.
func neverLeft(err error) bool {
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var certErr *tls.CertificateVerificationError
	return errors.As(err, &certErr)
}

// Send satisfies Sender.
func (s *ResendSender) Send(ctx context.Context, in SendInput) error {
	if err := s.wait(ctx); err != nil {
		if errors.Is(err, ErrRateLimited) {
			return err
		}
		return fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	req, err := s.client.NewRequestWithOptions(ctx, http.MethodPost, "events/send", &resend.SendEventRequest{
		Event:     in.Event,
		ContactId: in.ContactID,
		Payload:   in.Payload,
	}, &resend.SendEmailOptions{IdempotencyKey: in.IdempotencyKey})
	if err != nil {
		return fmt.Errorf("%w: building the send request: %v", ErrNotSent, err)
	}
	// Any 2xx means Resend took the event; the body isn't read, so a body
	// that fails to decode can't turn a send into a retry.
	if _, err := s.client.Perform(req, nil); err != nil {
		return classify(err)
	}
	return nil
}

// ContactEmail returns the address a Resend contact holds. A contact Resend
// doesn't have is ErrContactNotFound. The address is only compared, never
// logged.
func (s *ResendSender) ContactEmail(ctx context.Context, contactID string) (string, error) {
	if err := s.wait(ctx); err != nil {
		return "", err
	}
	contact, err := s.client.Contacts.GetWithContext(ctx, &resend.GetContactOptions{Id: url.PathEscape(contactID)})
	if err != nil {
		var status *statusError
		if errors.As(err, &status) && status.Status == http.StatusNotFound {
			return "", ErrContactNotFound
		}
		return "", fmt.Errorf("reading the Resend contact: %w", classify(err))
	}
	return contact.Email, nil
}

// ErrContactNotFound means Resend has no contact with the ID.
var ErrContactNotFound = errors.New("resend has no such contact")

// EnsureDefinitions creates every catalog event Resend lacks. A name that
// already exists counts as success, including when another process created
// it first. An existing definition whose schema differs is left alone and
// counted as drift, because changing it could break a live automation.
func (s *ResendSender) EnsureDefinitions(ctx context.Context, catalog []Definition) (drift []string, err error) {
	existing, err := s.listDefinitions(ctx)
	if err != nil {
		return nil, err
	}
	for _, def := range catalog {
		schema, ok := existing[def.Name]
		if ok {
			// Equal treats a nil and an empty schema alike.
			if !maps.Equal(schema, def.Schema) {
				drift = append(drift, def.Name)
			}
			continue
		}
		if err := s.wait(ctx); err != nil {
			return drift, err
		}
		if _, createErr := s.client.Events.CreateWithContext(ctx, &resend.CreateEventRequest{
			Name: def.Name, Schema: def.Schema,
		}); createErr != nil {
			again, listErr := s.listDefinitions(ctx)
			if listErr == nil {
				if _, ok := again[def.Name]; ok {
					continue
				}
			}
			return drift, fmt.Errorf("creating event %s: %w", def.Name, classify(createErr))
		}
	}
	return drift, nil
}

func (s *ResendSender) listDefinitions(ctx context.Context) (map[string]map[string]string, error) {
	out := map[string]map[string]string{}
	limit := 100
	options := &resend.ListOptions{Limit: &limit}
	for {
		if err := s.wait(ctx); err != nil {
			return nil, err
		}
		resp, err := s.client.Events.ListWithOptions(ctx, options)
		if err != nil {
			return nil, fmt.Errorf("listing events: %w", classify(err))
		}
		for _, event := range resp.Data {
			out[event.Name] = event.Schema
		}
		if !resp.HasMore || len(resp.Data) == 0 {
			return out, nil
		}
		after := resp.Data[len(resp.Data)-1].Id
		options = &resend.ListOptions{Limit: &limit, After: &after}
	}
}
