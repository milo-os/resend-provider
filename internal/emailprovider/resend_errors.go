package emailprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// resendNotFoundError is a 404 answer from the Resend API.
type resendNotFoundError struct {
	Message string
}

func (e *resendNotFoundError) Error() string {
	if e.Message == "" {
		return "resend: not found"
	}
	return "resend: not found: " + e.Message
}

// RecipientRefusedError means Resend refused the recipient address itself, so
// sending to it again can't succeed. It wraps the send error and keeps its text.
type RecipientRefusedError struct {
	Err error
}

func (e *RecipientRefusedError) Error() string { return e.Err.Error() }

func (e *RecipientRefusedError) Unwrap() error { return e.Err }

// sendFailure is what Resend answered to a send it didn't accept. The SDK
// drops the status and error name, so SendEmail puts a sendFailure in the
// request context for the transport to fill in.
type sendFailure struct {
	status  int
	name    string
	message string
}

type sendFailureKey struct{}

func withSendFailure(ctx context.Context, failure *sendFailure) context.Context {
	return context.WithValue(ctx, sendFailureKey{}, failure)
}

// record copies the status, name and message out of resp, and leaves the
// whole body for the SDK to read.
func (f *sendFailure) record(resp *http.Response) {
	read, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(read), resp.Body), resp.Body}

	var body struct {
		Name    string `json:"name"`
		Message string `json:"message"`
	}
	// An unreadable body leaves the name and message empty.
	if err := json.Unmarshal(read, &body); err != nil {
		body.Name, body.Message = "", ""
	}
	f.status, f.name, f.message = resp.StatusCode, body.Name, body.Message
}

// recipientRefused reports whether Resend refused the recipient address.
//
// Resend also uses validation_error for a bad API key, an unverified domain
// and other bad fields, all of which can be fixed and retried. Only the start
// of the message says which field was refused. If Resend rewords it, a refusal
// is retried like any other error, which is safer than giving up on an email
// that could still be sent.
func (f *sendFailure) recipientRefused() bool {
	return f.status == http.StatusUnprocessableEntity &&
		f.name == "validation_error" &&
		strings.HasPrefix(f.message, "Invalid `to` field")
}

// notFoundTransport turns Resend 404 responses into a resendNotFoundError.
//
// The Resend SDK reports every non-2xx response, other than 429, as a plain
// error carrying only the API's message, so the status code is lost by the
// time it reaches the caller. Failing the round trip on a 404 keeps it: the
// SDK returns transport errors unchanged, wrapped in a *url.Error.
//
// For a request whose context carries a sendFailure, it also records any
// non-2xx response there.
type notFoundTransport struct {
	base http.RoundTripper
}

func (t notFoundTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	if failure, ok := req.Context().Value(sendFailureKey{}).(*sendFailure); ok && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
		failure.record(resp)
	}
	if resp.StatusCode != http.StatusNotFound {
		return resp, nil
	}
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		Message string `json:"message"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 8<<10)).Decode(&body)
	return nil, &resendNotFoundError{Message: body.Message}
}

// TranslateResendError converts a Resend 404 into a Kubernetes NotFound error,
// so callers can rely on apierrors.IsNotFound. Any other error is returned
// unchanged, even if its message mentions "not found".
//
// The caller must specify which GroupResource and name were being requested
// so the generated error contains correct metadata.
func TranslateResendError(err error, gr schema.GroupResource, name string) error {
	var notFound *resendNotFoundError
	if errors.As(err, &notFound) {
		return apierrors.NewNotFound(gr, name)
	}
	return err
}
