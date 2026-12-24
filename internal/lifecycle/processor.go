package lifecycle

import (
	"context"
	"errors"
	"net/http"
	"regexp"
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
	// OutcomeRecipientNotAllowed is a person outside the allowed recipient
	// domains. It is neither a miss nor recorded, so a later call sends if
	// the list is widened.
	OutcomeRecipientNotAllowed Outcome = "recipient_not_allowed"
	// OutcomeMachineAccount is a call made by a machine account, such as a CI
	// pipeline. It has no one to email, so it is ignored and isn't a miss.
	OutcomeMachineAccount Outcome = "machine_account"
	// OutcomeParked is a call stored until its person has a usable Contact and
	// the event it follows is long enough ago.
	OutcomeParked Outcome = "parked"
	// OutcomeAlreadyParked is a call for an event already parked.
	OutcomeAlreadyParked Outcome = "already_parked"
	// OutcomeHeld is a parked call a sweep left for later, because the event
	// it follows isn't long enough ago. It is not counted.
	OutcomeHeld Outcome = "held"
	// OutcomeStaleClaim, OutcomeAmbiguous, OutcomeRejected and
	// OutcomeInvalid are misses: the person may not get the email. Each also
	// counts in Misses.
	OutcomeStaleClaim Outcome = "stale_claim"
	OutcomeAmbiguous  Outcome = "ambiguous"
	OutcomeRejected   Outcome = "rejected"
	OutcomeInvalid    Outcome = "invalid"
	// The rest ask RudderStack to retry.

	// OutcomeNoUser is a user ID no User has. It isn't parked, so made-up IDs
	// can't fill the store.
	OutcomeNoUser Outcome = "no_user"
	// OutcomeParkFull is a call there was no room to park.
	OutcomeParkFull    Outcome = "park_full"
	OutcomeInFlight    Outcome = "in_flight"
	OutcomeRateLimited Outcome = "rate_limited"
	OutcomeResendError Outcome = "resend_error"
	OutcomeNotSent     Outcome = "not_sent"
	// OutcomeDeferred is a call left unprocessed because its body ran out of
	// time.
	OutcomeDeferred Outcome = "deferred"
	// OutcomeGaveUp is a call that kept failing for longer than
	// Processor.GiveUpAfter: the intake stops asking for retries and counts
	// it as a miss, before RudderStack drops it without a trace.
	OutcomeGaveUp Outcome = "gave_up"
	// OutcomeGaveUpAgain is a call given up for an event already counted as
	// missed by an earlier call. It is not counted again.
	OutcomeGaveUpAgain       Outcome = "gave_up_again"
	OutcomeLedgerUnavailable Outcome = "ledger_unavailable"
	OutcomeLookupError       Outcome = "lookup_error"
	// OutcomeParkedLookupError is a parked call whose person couldn't be
	// looked up in a sweep. It is counted every sweep until they can be.
	OutcomeParkedLookupError Outcome = "parked_lookup_error"

	// The next four end a parked call that is never sent. Only
	// OutcomeParkedExpired is a miss.

	// OutcomeParkedExpired is a call parked for ParkedFor whose person was
	// approved with no sign that their address is unverified, or had a
	// Contact, or whose state couldn't be read.
	OutcomeParkedExpired Outcome = "parked_expired"
	// OutcomeParkedNotApproved is a call parked for ParkedFor whose person
	// Milo shows was never approved.
	OutcomeParkedNotApproved Outcome = "parked_not_approved"
	// OutcomeParkedUnverified is a call parked for ParkedFor whose person was
	// approved but never verified their address, so Milo gave them no Contact.
	OutcomeParkedUnverified Outcome = "parked_unverified"
	// OutcomeParkedUserDeleted is a parked call whose User was deleted.
	OutcomeParkedUserDeleted Outcome = "parked_user_deleted"
)

// HTTPStatus is the answer an outcome asks for. RudderStack retries 5xx and
// 429 and drops other 4xx.
func (o Outcome) HTTPStatus() int {
	switch o {
	case OutcomeRateLimited, OutcomeDeferred:
		return http.StatusTooManyRequests
	case OutcomeNoUser, OutcomeParkFull, OutcomeInFlight, OutcomeResendError, OutcomeLedgerUnavailable,
		OutcomeLookupError, OutcomeNotSent:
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
	// ready yet. A user that doesn't exist is ErrUserNotFound.
	Lookup(ctx context.Context, userID string) (contactID string, found bool, err error)
}

// DryRunRecipients tells a dry run whether the recipient limit allows a
// person.
type DryRunRecipients interface {
	// RecipientAllowed reports whether the user's current address is
	// allowed. known is false when the user is missing or has no email.
	RecipientAllowed(ctx context.Context, userID string) (allowed, known bool, err error)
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
	// GaveUp counts calls the intake stopped retrying, by the outcome that
	// kept failing. Each also counts in Misses as gave_up.
	GaveUp *prometheus.CounterVec
	// Untracked counts retry answers for calls the intake can't age, so it
	// can never give up on them: no messageId and the ledger down, or the
	// ledger down and no receivedAt.
	Untracked prometheus.Counter
	// Parked is how many calls were parked at the last sweep.
	Parked prometheus.Gauge
	// ParkedLastSweep is when a sweep of the parked calls last worked.
	ParkedLastSweep prometheus.Gauge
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
	m.GaveUp = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "resend_provider_lifecycle_gave_up_total",
		Help: "Calls the intake stopped asking RudderStack to retry, by the outcome that kept failing.",
	}, []string{"outcome"})
	m.Untracked = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "resend_provider_lifecycle_retries_untracked_total",
		Help: "Retry answers for calls the intake can't age, so it can't give up on them or count their loss.",
	})
	m.Parked = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "resend_provider_lifecycle_parked",
		Help: "Calls parked until their person has a usable Contact, at the last sweep.",
	})
	m.ParkedLastSweep = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "resend_provider_lifecycle_parked_last_sweep_timestamp_seconds",
		Help: "When a sweep of the parked calls last worked, or when sweeping started. Zero in dry run.",
	})
	reg.MustRegister(m.Outcomes, m.Misses, m.MarkFailed, m.GaveUp, m.Untracked, m.Parked, m.ParkedLastSweep)
	// Start the misses at zero, so an alert on them has a series to read.
	for _, reason := range []string{string(OutcomeStaleClaim), string(OutcomeAmbiguous), string(OutcomeRejected),
		string(OutcomeInvalid), missReleaseFailed, string(OutcomeGaveUp), string(OutcomeParkedExpired)} {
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
	// Parked holds calls whose person isn't ready, and ReadyUsers finds the
	// people RunParked should try again. Unused in dry run.
	Parked     *Parked
	ReadyUsers ReadyUsers
	// Order keeps an event behind the one it follows. Unused in dry run.
	Order *Order
	// People tells an expected end to a parked call from a loss.
	People People
	// DryRun logs what would be sent and writes nothing.
	DryRun bool
	// DryRunRecipients, if set, lets a dry run log who the recipient limit
	// would skip. Nil when there is no limit. Unused outside dry run.
	DryRunRecipients DryRunRecipients
	// RetryAmbiguous releases the claim after a send whose outcome is
	// unknown, such as a Resend 5xx, so RudderStack retries it under the
	// same Idempotency-Key. When false, such a send counts as sent and as a
	// miss, as one of payment_step.done always does. Set it only once staging
	// shows Resend honours the key.
	RetryAmbiguous bool
	// GiveUpAfter is how long after a call's first failed attempt the intake
	// stops asking RudderStack to retry it, answers 200 and counts the miss.
	// RudderStack's router drops a job once 180 minutes have passed since its
	// first attempt and it has been tried at least 3 times (rudder-server
	// router/handle.go, Router.retryTimeWindow and maxFailedCountForJob), so
	// this must stay below that. Zero never gives up.
	GiveUpAfter time.Duration
	// Now is the clock, for tests.
	Now func() time.Time
}

// sendTimeout bounds one Resend send, which runs detached from the caller so
// that a caller hanging up can't cut it short.
const sendTimeout = 30 * time.Second

// dryRunReadTimeout bounds a dry run's read of the User.
const dryRunReadTimeout = 5 * time.Second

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
	outcome := p.process(ctx, log, call, plan, err, time.Time{})
	outcome = p.maybeGiveUp(ctx, log, call, plan, outcome)
	p.count(plan, outcome)
	return outcome
}

// count counts an outcome, and the miss if it is one.
func (p *Processor) count(plan Plan, outcome Outcome) {
	event := plan.Event
	if event == "" {
		event = "unknown"
	}
	p.Metrics.Outcomes.WithLabelValues(event, string(outcome)).Inc()
	switch outcome {
	case OutcomeStaleClaim, OutcomeAmbiguous, OutcomeRejected, OutcomeInvalid, OutcomeGaveUp,
		OutcomeParkedExpired:
		p.Metrics.Misses.WithLabelValues(string(outcome)).Inc()
	}
}

// maybeGiveUp turns a 5xx retry answer into a counted miss once the call has
// been failing for longer than GiveUpAfter.
//
// RudderStack drops a job after its retry window only when the last answer
// was a 5xx; it retries a 429 until the job's retention runs out. So a rate
// limited call is never given up, but its answer starts the clock, as does a
// claim in flight, so it tracks RudderStack's first attempt.
// A claim in flight is never given up: the other attempt may send it, and if
// it doesn't, the stale claim is counted once, as stale_claim. The clock
// starts at the first retry answer the intake gave, so a call arriving late,
// such as after a RudderStack backlog, still gets its attempts.
func (p *Processor) maybeGiveUp(ctx context.Context, log logr.Logger, call Call, plan Plan, outcome Outcome) Outcome {
	if p.GiveUpAfter <= 0 || p.Ledger == nil || outcome.HTTPStatus() < http.StatusTooManyRequests {
		return outcome
	}
	writeCtx, cancel := detached(ctx)
	defer cancel()

	var first time.Time
	var err error
	if call.MessageID != "" {
		first, err = p.Ledger.FirstFailure(writeCtx, call.MessageID)
	}
	if outcome.HTTPStatus() < http.StatusInternalServerError || outcome == OutcomeInFlight {
		return outcome
	}
	if call.MessageID == "" || err != nil {
		// Without the ledger, age the call from when RudderStack received
		// it. A call first seen during the outage may then be given up on
		// its first attempt.
		received, parseErr := time.Parse(time.RFC3339Nano, call.ReceivedAt)
		if parseErr != nil {
			p.Metrics.Untracked.Inc()
			return outcome
		}
		first = received
	}
	if p.now().Sub(first) < p.GiveUpAfter {
		return outcome
	}

	// Record the message so its copies are skipped. If the ledger is down
	// this fails, and a later copy could be counted again.
	p.recordMessage(writeCtx, log, call)
	// Count each event once, however many calls for it are given up.
	if firstGiveUp, err := p.Ledger.MarkGaveUp(writeCtx, SendKey(call.UserID, plan.Event, plan.DedupKey)); err == nil &&
		!firstGiveUp {
		return OutcomeGaveUpAgain
	}
	p.Metrics.GaveUp.WithLabelValues(string(outcome)).Inc()
	log.Info("Stopped retrying a call that kept failing; counting it as missed",
		"event", plan.Event, "outcome", string(outcome),
		"userIdHash", p.LogIDs.ID(call.UserID), "messageIdHash", p.LogIDs.ID(call.MessageID))
	return OutcomeGaveUp
}

func (p *Processor) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

// Defer counts a call the handler had no time left for. RudderStack retries
// it with its body, and keeps retrying a 429 past its retry window. It writes
// nothing to the ledger, so a slow ledger can't hold the answer past the
// server's write timeout; the call's give-up clock starts at its next attempt.
func (p *Processor) Defer(call Call) Outcome {
	event := "unknown"
	if plan, err := PlanCall(call); err == nil {
		event = plan.Event
	}
	p.Metrics.Outcomes.WithLabelValues(event, string(OutcomeDeferred)).Inc()
	return OutcomeDeferred
}

// process sends a call's event, or parks it. parkedAt is when the call was
// parked, zero for a live one.
func (p *Processor) process(
	ctx context.Context, log logr.Logger, call Call, plan Plan, planErr error, parkedAt time.Time,
) Outcome {
	log = log.WithValues("event", plan.Event, "userIdHash", p.LogIDs.ID(call.UserID),
		"messageIdHash", p.LogIDs.ID(call.MessageID))
	if planErr != nil {
		log.Info("Dropped a call that can't be sent", "reason", planErr.Error())
		return OutcomeInvalid
	}

	if p.DryRun {
		return p.dryRun(ctx, log, call)
	}

	seen, err := p.Ledger.MessageSeen(ctx, call.MessageID)
	if err != nil {
		log.Error(err, "Ledger unavailable")
		return OutcomeLedgerUnavailable
	}
	if seen {
		return OutcomeDuplicate
	}

	// The key's hash links the lines about a parked call.
	key := SendKey(call.UserID, plan.Event, plan.DedupKey)
	log = log.WithValues("parkedIdHash", p.LogIDs.ID(key))

	since := parkedAt
	if since.IsZero() {
		since = p.now()
	}
	// Before the lookup, so a call that waits costs no Resend request in each
	// sweep.
	held, err := p.Order.MustWait(ctx, call.UserID, plan.Event, since, p.now())
	if err != nil {
		log.Error(err, "Failed to check the order of events; not sending")
		return OutcomeLedgerUnavailable
	}
	if held && !parkedAt.IsZero() {
		return OutcomeHeld
	}

	contactID, found, err := p.Contacts.Lookup(ctx, call.UserID)
	if err != nil {
		return p.lookupFailed(ctx, log, call, plan, key, parkedAt, err)
	}
	if !found || held {
		return p.park(ctx, log, call, key)
	}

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
		log.Info("An earlier send never finished or stayed unclear; counting it as sent")
		p.recordMessage(ctx, log, call)
		return OutcomeStaleClaim
	}

	// Again now that others can see the claim: the event this one follows may
	// have been parked or claimed since.
	if held, err := p.Order.MustWait(ctx, call.UserID, plan.Event, since, p.now()); err != nil || held {
		p.release(ctx, log, claim)
		switch {
		case err != nil:
			log.Error(err, "Failed to check the order of events; not sending")
			return OutcomeLedgerUnavailable
		case !parkedAt.IsZero():
			return OutcomeHeld
		default:
			return p.park(ctx, log, call, key)
		}
	}

	// The send runs detached from the caller: a caller hanging up mid-send
	// would otherwise leave it unclear, counted as sent and never retried.
	// The claim still allows it only once.
	sendCtx, cancelSend := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
	sendErr := p.Sender.Send(sendCtx, SendInput{
		Event: plan.Event, ContactID: contactID, Payload: plan.Payload, IdempotencyKey: key,
	})
	cancelSend()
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
		log.Info("Resend rate limit reached", "reason", sendErr.Error())
		// Parked before the claim is released, so the event is always on record.
		outcome := p.retryLater(writeCtx, log, call, plan, key, OutcomeRateLimited, parkedAt)
		p.release(writeCtx, log, claim)
		return outcome
	case errors.Is(sendErr, ErrNotSent):
		log.Error(sendErr, "The event didn't reach Resend")
		outcome := p.retryLater(writeCtx, log, call, plan, key, OutcomeNotSent, parkedAt)
		p.release(writeCtx, log, claim)
		return outcome
	case errors.Is(sendErr, ErrRejected):
		p.release(writeCtx, log, claim)
		log.Error(sendErr, "Resend rejected the event")
		p.recordMessage(writeCtx, log, call)
		return OutcomeRejected
	case p.RetryAmbiguous && plan.Event != EventPaymentStepDone:
		if isFollowed(plan.Event) {
			// Resend may have it, so the events after it must still see it.
			claim = claim.unclear(p.now())
		}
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

// lookupFailed is the outcome of a call whose person couldn't be looked up.
func (p *Processor) lookupFailed(
	ctx context.Context, log logr.Logger, call Call, plan Plan, key string, parkedAt time.Time, err error,
) Outcome {
	if errors.Is(err, ErrRecipientNotAllowed) {
		log.Info("Skipped a person outside the allowed recipient domains")
		return OutcomeRecipientNotAllowed
	}
	if errors.Is(err, ErrUserNotFound) && isMachineAccountID(call.UserID) {
		log.Info("Ignored a call made by a machine account")
		return OutcomeMachineAccount
	}
	if errors.Is(err, ErrUserNotFound) {
		log.Info("No such user; asking RudderStack to retry")
		return OutcomeNoUser
	}
	if errors.Is(err, ErrRateLimited) {
		// The Resend contact read hit the limit: a 429, never given up.
		log.Info("Resend rate limit reached reading the contact")
		return p.retryLater(ctx, log, call, plan, key, OutcomeRateLimited, parkedAt)
	}
	log.Info("Failed to look up the person's Contact", "source", lookupErrorSource(err),
		"reason", lookupErrorReason(err))
	return p.retryLater(ctx, log, call, plan, key, OutcomeLookupError, parkedAt)
}

// retryLater is the answer to a call that failed in a way a retry can fix. A
// live call whose event others follow is parked instead: while RudderStack
// waits to retry it, nothing would show that it is on its way. If it can't be
// parked, or any other call, RudderStack retries it.
func (p *Processor) retryLater(
	ctx context.Context, log logr.Logger, call Call, plan Plan, key string, failed Outcome, parkedAt time.Time,
) Outcome {
	if !parkedAt.IsZero() || !isFollowed(plan.Event) {
		return failed
	}
	// The call may have failed because its own time ran out.
	parkCtx, cancel := detached(ctx)
	defer cancel()
	if outcome := p.park(parkCtx, log, call, key); outcome.HTTPStatus() == http.StatusOK {
		return outcome
	}
	return failed
}

// park stores a call that can't be sent yet, for RunParked to send. It
// doesn't record the message: the parked key already covers repeats.
func (p *Processor) park(ctx context.Context, log logr.Logger, call Call, key string) Outcome {
	sent, _, err := p.Ledger.Peek(ctx, key)
	if err != nil {
		log.Error(err, "Ledger unavailable")
		return OutcomeLedgerUnavailable
	}
	if sent {
		return OutcomeDuplicate
	}
	parked, err := p.Parked.Park(ctx, key, call.UserID, call.Event, p.now())
	switch {
	case errors.Is(err, ErrParkedFull):
		log.Info("No room to park a call; asking RudderStack to retry")
		return OutcomeParkFull
	case err != nil:
		log.Error(err, "Ledger unavailable")
		return OutcomeLedgerUnavailable
	case !parked:
		return OutcomeAlreadyParked
	}
	log.Info("Parked a call until it can be sent")
	return OutcomeParked
}

// dryRun logs what a call would do. It writes nothing, and a User it can't
// read never makes RudderStack retry.
func (p *Processor) dryRun(ctx context.Context, log logr.Logger, call Call) Outcome {
	if p.DryRunRecipients != nil {
		readCtx, cancel := context.WithTimeout(ctx, dryRunReadTimeout)
		defer cancel()
		allowed, known, err := p.DryRunRecipients.RecipientAllowed(readCtx, call.UserID)
		if err != nil || !known {
			reason := "the user is missing or has no email"
			if err != nil {
				reason = lookupErrorReason(err)
			}
			log.Info("Can't tell whether the event would be sent or skipped", "dryRun", true, "reason", reason)
			return OutcomeDryRun
		}
		if !allowed {
			log.Info("Would skip a person outside the allowed recipient domains", "dryRun", true)
			return OutcomeRecipientNotAllowed
		}
	}
	log.Info("Would send event", "dryRun", true)
	return OutcomeDryRun
}

func (p *Processor) markSent(ctx context.Context, log logr.Logger, claim Claim) {
	if err := p.Ledger.MarkSent(ctx, claim); err != nil {
		// The pending claim counts as sent once stale, so nothing is sent
		// again.
		log.Error(err, "Failed to record a send")
		p.Metrics.MarkFailed.Inc()
	}
}

// release takes its own time, whatever the caller spent parking the call.
func (p *Processor) release(ctx context.Context, log logr.Logger, claim Claim) {
	ctx, cancel := detached(ctx)
	defer cancel()
	if err := p.Ledger.Release(ctx, claim); err != nil {
		// The claim stays pending and no retry can send it.
		log.Error(err, "Failed to release a claim after a failed send")
		p.Metrics.Misses.WithLabelValues(missReleaseFailed).Inc()
	}
}

// machineAccountID is the form of a Milo ServiceAccount's UID, which is the
// userId of its calls. A person's is their User's name, all digits.
var machineAccountID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// isMachineAccountID reports whether userID has a machine account's form. Ask
// only about an ID no User has, so that no person's call is ever ignored.
func isMachineAccountID(userID string) bool {
	return machineAccountID.MatchString(userID)
}

// lookupErrorSource says which read failed. Neither the source nor the
// reason quotes a name or an address.
func lookupErrorSource(err error) string {
	if errors.Is(err, ErrResendRead) {
		return "resend"
	}
	return "milo"
}

// lookupErrorReason is a safe reason for a lookup error: Resend's status and
// error name, or the Kubernetes reason, which carry no address or name.
func lookupErrorReason(err error) string {
	var status *statusError
	if errors.As(err, &status) {
		return status.Error()
	}
	if reason := apierrors.ReasonForError(err); reason != "" && !errors.Is(err, ErrResendRead) {
		return string(reason)
	}
	return "request failed"
}

func (p *Processor) recordMessage(ctx context.Context, log logr.Logger, call Call) {
	if err := p.Ledger.RecordMessage(ctx, call.MessageID); err != nil {
		log.Error(err, "Failed to record the message ID")
	}
}
