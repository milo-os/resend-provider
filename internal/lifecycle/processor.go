package lifecycle

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// Outcome is what processing one mapped call came to. It is a metric label.
type Outcome string

const (
	OutcomeSent      Outcome = "sent"
	OutcomeDryRun    Outcome = "dry_run"
	OutcomeDuplicate Outcome = "duplicate"
	// OutcomeStaleClaim, OutcomeAmbiguous, OutcomeRejected and
	// OutcomeInvalid are misses: the person may not get the email. Each also
	// counts in Misses.
	OutcomeStaleClaim Outcome = "stale_claim"
	OutcomeAmbiguous  Outcome = "ambiguous"
	OutcomeRejected   Outcome = "rejected"
	OutcomeInvalid    Outcome = "invalid"
	// The rest ask RudderStack to retry.
	OutcomeNoContact   Outcome = "no_contact"
	OutcomeInFlight    Outcome = "in_flight"
	OutcomeRateLimited Outcome = "rate_limited"
	OutcomeResendError Outcome = "resend_error"
	OutcomeNotSent     Outcome = "not_sent"
	// OutcomeDeferred is a call left unprocessed because its body ran out of
	// time.
	OutcomeDeferred          Outcome = "deferred"
	OutcomeLedgerUnavailable Outcome = "ledger_unavailable"
	OutcomeLookupError       Outcome = "lookup_error"
)

// HTTPStatus is the answer an outcome asks for. RudderStack retries 5xx and
// 429 and drops other 4xx.
func (o Outcome) HTTPStatus() int {
	switch o {
	case OutcomeRateLimited, OutcomeDeferred:
		return http.StatusTooManyRequests
	case OutcomeNoContact, OutcomeInFlight, OutcomeResendError, OutcomeLedgerUnavailable, OutcomeLookupError,
		OutcomeNotSent:
		return http.StatusServiceUnavailable
	case OutcomeRejected:
		return http.StatusUnprocessableEntity
	default:
		return http.StatusOK
	}
}

// WorstStatus picks the answer for a body of several calls: any call that
// should be retried makes RudderStack retry the body, and calls already
// sent are then skipped as duplicates.
func WorstStatus(outcomes []Outcome) int {
	rank := func(code int) int {
		switch code {
		case http.StatusServiceUnavailable:
			return 3
		case http.StatusTooManyRequests:
			return 2
		case http.StatusUnprocessableEntity:
			return 1
		default:
			return 0
		}
	}
	worst := http.StatusOK
	for _, o := range outcomes {
		if code := o.HTTPStatus(); rank(code) > rank(worst) {
			worst = code
		}
	}
	return worst
}

// ContactLookup finds the Resend contact for a Milo user.
type ContactLookup interface {
	// Lookup returns the Resend contact ID of the user's Contact. found is
	// false when the user has no Contact yet, or its Resend contact isn't
	// created yet.
	Lookup(ctx context.Context, userID string) (contactID string, found bool, err error)
}

// SendMetrics counts what the processor does.
type SendMetrics struct {
	// Outcomes counts mapped calls by event and outcome.
	Outcomes *prometheus.CounterVec
	// Misses counts sends that may never reach the person, by reason.
	Misses *prometheus.CounterVec
	// MarkFailed counts sends that happened but couldn't be recorded. Their
	// claims become stale and are later counted as sent, not resent.
	MarkFailed prometheus.Counter
}

// NewSendMetrics registers the processor's metrics with reg.
func NewSendMetrics(reg prometheus.Registerer) *SendMetrics {
	m := &SendMetrics{
		Outcomes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_provider_lifecycle_send_outcomes_total",
			Help: "Mapped lifecycle calls, by Resend event and outcome.",
		}, []string{"event", "outcome"}),
		Misses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "resend_provider_lifecycle_misses_total",
			Help: "Lifecycle events that may never be sent, by reason. A claim that fails to release " +
				"counts as release_failed, and again as stale_claim if a later call settles it.",
		}, []string{"reason"}),
		MarkFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "resend_provider_lifecycle_mark_sent_failures_total",
			Help: "Sends that happened but could not be recorded in the ledger.",
		}),
	}
	reg.MustRegister(m.Outcomes, m.Misses, m.MarkFailed)
	// Start the misses at zero, so an alert on them has a series to read.
	for _, reason := range []string{string(OutcomeStaleClaim), string(OutcomeAmbiguous), string(OutcomeRejected),
		string(OutcomeInvalid), missReleaseFailed} {
		m.Misses.WithLabelValues(reason)
	}
	return m
}

// Processor turns one mapped call into at most one Resend event. It never
// sends twice: when it can't tell whether a send happened, it assumes it did.
type Processor struct {
	Ledger   *Ledger
	Sender   Sender
	Contacts ContactLookup
	Metrics  *SendMetrics
	LogIDs   *LogIDs
	// DryRun logs what would be sent and writes nothing.
	DryRun bool
	// RetryAmbiguous releases the claim after a send whose outcome is
	// unknown, such as a Resend 5xx, so RudderStack retries it under the
	// same Idempotency-Key. When false, such a send counts as sent and as a
	// miss. Set it only once staging shows Resend honours the key.
	RetryAmbiguous bool
}

// missReleaseFailed is the miss reason for a claim that a failed send
// couldn't release. It stays pending, so no retry can send it.
const missReleaseFailed = "release_failed"

// ledgerWriteTimeout bounds the ledger writes after a send. They run on a
// context detached from the request, so a client hanging up or the pod
// stopping doesn't leave a claim pending.
const ledgerWriteTimeout = 5 * time.Second

func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), ledgerWriteTimeout)
}

// Process handles one call that Classify mapped.
func (p *Processor) Process(ctx context.Context, log logr.Logger, call Call) Outcome {
	plan, err := PlanCall(call)
	event := plan.Event
	if event == "" {
		event = "unknown"
	}
	outcome := p.process(ctx, log, call, plan, err)
	p.Metrics.Outcomes.WithLabelValues(event, string(outcome)).Inc()
	switch outcome {
	case OutcomeStaleClaim, OutcomeAmbiguous, OutcomeRejected, OutcomeInvalid:
		p.Metrics.Misses.WithLabelValues(string(outcome)).Inc()
	}
	return outcome
}

// Defer counts a call the handler had no time left for. RudderStack retries
// it with its body.
func (p *Processor) Defer(call Call) Outcome {
	event := "unknown"
	if plan, err := PlanCall(call); err == nil {
		event = plan.Event
	}
	p.Metrics.Outcomes.WithLabelValues(event, string(OutcomeDeferred)).Inc()
	return OutcomeDeferred
}

func (p *Processor) process(ctx context.Context, log logr.Logger, call Call, plan Plan, planErr error) Outcome {
	log = log.WithValues("event", plan.Event, "userIdHash", p.LogIDs.ID(call.UserID),
		"messageIdHash", p.LogIDs.ID(call.MessageID))
	if planErr != nil {
		log.Info("Dropped a call that can't be sent", "reason", planErr.Error())
		return OutcomeInvalid
	}

	if p.DryRun {
		log.Info("Would send event", "dryRun", true)
		return OutcomeDryRun
	}

	seen, err := p.Ledger.MessageSeen(ctx, call.MessageID)
	if err != nil {
		log.Error(err, "Ledger unavailable")
		return OutcomeLedgerUnavailable
	}
	if seen {
		return OutcomeDuplicate
	}

	contactID, found, err := p.Contacts.Lookup(ctx, call.UserID)
	if err != nil {
		// The error can quote object names, which hold user IDs, so only
		// its Kubernetes reason is logged.
		log.Info("Failed to look up the person's Contact", "reason", string(apierrors.ReasonForError(err)))
		return OutcomeLookupError
	}
	if !found {
		// Slice 5 parks these. Until then RudderStack retries them.
		log.Info("No Resend contact for this user yet; asking RudderStack to retry")
		return OutcomeNoContact
	}

	key := SendKey(call.UserID, plan.Event, plan.DedupKey)
	claim, result, err := p.Ledger.Claim(ctx, key)
	if err != nil {
		log.Error(err, "Ledger unavailable")
		return OutcomeLedgerUnavailable
	}
	switch result {
	case AlreadySent:
		p.recordMessage(ctx, log, call)
		return OutcomeDuplicate
	case InFlight:
		return OutcomeInFlight
	case StaleClaim:
		log.Info("A send claimed over five minutes ago never finished; counting it as sent")
		p.recordMessage(ctx, log, call)
		return OutcomeStaleClaim
	}

	sendErr := p.Sender.Send(ctx, SendInput{
		Event: plan.Event, ContactID: contactID, Payload: plan.Payload, IdempotencyKey: key,
	})
	writeCtx, cancel := detached(ctx)
	defer cancel()

	switch {
	case sendErr == nil:
		p.markSent(writeCtx, log, claim)
		p.recordMessage(writeCtx, log, call)
		log.Info("Sent event")
		return OutcomeSent
	case errors.Is(sendErr, ErrAlreadyAccepted):
		p.markSent(writeCtx, log, claim)
		p.recordMessage(writeCtx, log, call)
		return OutcomeDuplicate
	case errors.Is(sendErr, ErrRateLimited):
		p.release(writeCtx, log, claim)
		log.Info("Resend rate limit reached; asking RudderStack to retry", "reason", sendErr.Error())
		return OutcomeRateLimited
	case errors.Is(sendErr, ErrNotSent):
		p.release(writeCtx, log, claim)
		log.Error(sendErr, "The event didn't reach Resend; asking RudderStack to retry")
		return OutcomeNotSent
	case errors.Is(sendErr, ErrRejected):
		p.release(writeCtx, log, claim)
		log.Error(sendErr, "Resend rejected the event")
		p.recordMessage(writeCtx, log, call)
		return OutcomeRejected
	case p.RetryAmbiguous:
		p.release(writeCtx, log, claim)
		log.Error(sendErr, "The send may have failed; asking RudderStack to retry under the same Idempotency-Key")
		return OutcomeResendError
	default:
		// Resend may have started a run. A missed email beats a duplicate.
		log.Error(sendErr, "The send may or may not have happened; counting it as sent")
		p.markSent(writeCtx, log, claim)
		p.recordMessage(writeCtx, log, call)
		return OutcomeAmbiguous
	}
}

func (p *Processor) markSent(ctx context.Context, log logr.Logger, claim Claim) {
	if err := p.Ledger.MarkSent(ctx, claim); err != nil {
		// The pending claim counts as sent once stale, so nothing is sent
		// again.
		log.Error(err, "Failed to record a send")
		p.Metrics.MarkFailed.Inc()
	}
}

func (p *Processor) release(ctx context.Context, log logr.Logger, claim Claim) {
	if err := p.Ledger.Release(ctx, claim); err != nil {
		// The claim stays pending and no retry can send it.
		log.Error(err, "Failed to release a claim after a failed send")
		p.Metrics.Misses.WithLabelValues(missReleaseFailed).Inc()
	}
}

func (p *Processor) recordMessage(ctx context.Context, log logr.Logger, call Call) {
	if err := p.Ledger.RecordMessage(ctx, call.MessageID); err != nil {
		log.Error(err, "Failed to record the message ID")
	}
}
