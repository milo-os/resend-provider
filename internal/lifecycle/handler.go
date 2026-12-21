package lifecycle

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"golang.org/x/time/rate"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Path is where RudderStack's Webhook destination posts calls.
const Path = "/lifecycle/v1/rudderstack"

// Defaults for the limits on inbound calls.
const (
	DefaultMaxBodyBytes = 256 << 10
	// MaxCallsPerRequest bounds the calls in one body, because the request
	// limit counts requests, not calls.
	MaxCallsPerRequest = 100
	DefaultRatePerSec  = 20
	DefaultRateBurst   = 100
)

// Options configures a Handler.
type Options struct {
	Auth    *Authenticator
	LogIDs  *LogIDs
	Metrics *Metrics
	// Limiter bounds authenticated requests. Requests over it get 429, which
	// RudderStack retries.
	Limiter *rate.Limiter
	// MaxBodyBytes bounds a request body. Larger bodies get 413.
	MaxBodyBytes int64
	// DryRun logs what would be sent. This version sends nothing either way.
	DryRun bool
	// Now is the clock, for tests.
	Now func() time.Time
}

// Handler serves Path.
type Handler struct {
	opts Options
	// unauthLog bounds how often refused requests are logged, so a flood of
	// bad tokens can't flood the logs.
	unauthLog *rate.Limiter
}

// NewHandler returns a Handler with opts.
func NewHandler(opts Options) *Handler {
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if opts.Limiter == nil {
		opts.Limiter = rate.NewLimiter(DefaultRatePerSec, DefaultRateBurst)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Handler{opts: opts, unauthLog: rate.NewLimiter(1, 5)}
}

// ServeHTTP authenticates, limits, parses and classifies a request. It never
// logs the Authorization header, the body, or a raw user or message ID.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	log := logf.FromContext(r.Context()).WithName("lifecycle-intake")

	if r.URL.Path != Path {
		h.respond(w, http.StatusNotFound)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		h.respond(w, http.StatusMethodNotAllowed)
		return
	}
	// Authenticate before reading the body, so an unauthenticated caller
	// costs no more than a header check.
	if !h.opts.Auth.Authenticate(r) {
		if h.unauthLog.Allow() {
			log.Info("Refused a request without an accepted bearer token")
		}
		h.respond(w, http.StatusUnauthorized)
		return
	}
	if !h.opts.Limiter.AllowN(h.opts.Now(), 1) {
		w.Header().Set("Retry-After", "1")
		h.respond(w, http.StatusTooManyRequests)
		return
	}
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
		h.respond(w, http.StatusUnsupportedMediaType)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.opts.MaxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			log.Info("Refused an oversized body", "limitBytes", h.opts.MaxBodyBytes)
			h.respond(w, http.StatusRequestEntityTooLarge)
			return
		}
		log.Info("Failed to read a request body")
		h.respond(w, http.StatusBadRequest)
		return
	}

	calls, err := ParseCalls(body)
	if err != nil {
		log.Info("Refused an unparsable body", "reason", err.Error())
		h.respond(w, http.StatusBadRequest)
		return
	}
	if len(calls) > MaxCallsPerRequest {
		log.Info("Refused a body with too many calls", "calls", len(calls), "limit", MaxCallsPerRequest)
		h.respond(w, http.StatusRequestEntityTooLarge)
		return
	}

	for _, call := range calls {
		c := Classify(call)
		h.opts.Metrics.Calls.WithLabelValues(c.Type, c.Result).Inc()
		if c.Result != ResultMapped {
			log.V(1).Info("Call has no Resend output", "type", c.Type, "result", c.Result,
				"messageIdHash", h.opts.LogIDs.ID(call.MessageID))
			continue
		}
		h.opts.Metrics.Events.WithLabelValues(c.Event, strconv.FormatBool(h.opts.DryRun)).Inc()
		log.Info("Would send event", "event", c.Event, "dryRun", h.opts.DryRun,
			"userIdHash", h.opts.LogIDs.ID(call.UserID), "messageIdHash", h.opts.LogIDs.ID(call.MessageID))
	}
	h.respond(w, http.StatusOK)
}

func (h *Handler) respond(w http.ResponseWriter, code int) {
	h.opts.Metrics.Requests.WithLabelValues(strconv.Itoa(code)).Inc()
	w.WriteHeader(code)
}
