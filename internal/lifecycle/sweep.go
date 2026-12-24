package lifecycle

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/go-logr/logr"
)

const (
	parkedSweepEvery = time.Minute
	// parkedSendBudget is how long a sweep may start sends for, so the list
	// it works from doesn't get too old.
	parkedSendBudget = 5 * time.Minute
	// parkedExpiryBudget bounds a sweep's expiries when NATS is slow.
	parkedExpiryBudget = time.Minute
	// parkedWarmUp is how long after starting nothing expires. A counter
	// raised before Prometheus first reads it shows no increase, so the
	// misses alert would never fire.
	parkedWarmUp = 5 * time.Minute
	// maxDeletedChecks and deletedCheckBudget bound a sweep's search for
	// deleted Users: each check is a live read of Milo.
	maxDeletedChecks   = 100
	deletedCheckBudget = 20 * time.Second
)

// ReadyUsers lists people whose parked calls may be ready to send.
type ReadyUsers interface {
	// ReadyUsers returns user IDs that are worth looking up. Contacts.Lookup
	// still decides.
	ReadyUsers(ctx context.Context) ([]string, error)
}

// People reads what became of a person from Milo, live. An error means it
// can't be told, never that they were deleted, not approved or unverified.
type People interface {
	// UserDeleted reports whether the User is gone for good.
	UserDeleted(ctx context.Context, userID string) (bool, error)
	// NeverApproved reports whether Milo shows that the User has not been
	// approved, now or before.
	NeverApproved(ctx context.Context, userID string) (bool, error)
	// Unverified reports whether Milo shows that the User was approved but
	// has no Contact for their address because it isn't verified.
	Unverified(ctx context.Context, userID string) (bool, error)
}

// RunParked sends and expires parked calls, now and every minute, until ctx
// ends. A send already under way is finished first.
func (p *Processor) RunParked(ctx context.Context, log logr.Logger) {
	started := p.now()
	// Until a sweep succeeds, count from the start, so an alert on the last
	// sweep's age also covers sweeps that never do.
	p.Metrics.ParkedLastSweep.Set(float64(started.Unix()))
	ticker := time.NewTicker(parkedSweepEvery)
	defer ticker.Stop()
	for ctx.Err() == nil {
		p.sweepParked(ctx, log, started)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

// sweepParked is one sweep, and records when it last succeeded. started is
// when the process started sweeping.
func (p *Processor) sweepParked(ctx context.Context, log logr.Logger, started time.Time) {
	if p.trySweep(ctx, log, started) {
		p.Metrics.ParkedLastSweep.Set(float64(p.now().Unix()))
	}
}

// trySweep reports whether the sweep worked: when NATS, Milo or Resend fails,
// events can wait with nothing else to show it. See sendTally for what counts.
// Running out of time with sends left still counts as working.
func (p *Processor) trySweep(ctx context.Context, log logr.Logger, started time.Time) bool {
	entries, err := p.Parked.List(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Error(err, "Failed to list parked calls")
		}
		return false
	}
	p.Metrics.Parked.Set(float64(len(entries)))
	if len(entries) == 0 {
		return true
	}
	users, err := p.ReadyUsers.ReadyUsers(ctx)
	if err != nil {
		// Nothing expires either: a person may be ready.
		log.Info("Failed to list the people who are ready", "reason", lookupErrorReason(err))
		return false
	}
	keep, tally := p.sendParked(ctx, log, entries, users)
	ok := tally.worked()
	if p.now().Sub(started) >= parkedWarmUp {
		ok = p.expireParked(ctx, log, entries, keep) && ok
	}
	ok = p.dropDeleted(ctx, log, entries, keep) && ok
	return ok && ctx.Err() == nil
}

// sendTally is how a sweep's sends went.
type sendTally struct {
	// storeFailed means NATS failed.
	storeFailed bool
	// succeeded means at least one entry was settled.
	succeeded bool
	// sendFailed means Resend refused or limited a send.
	sendFailed bool
	// readsFailed is how many people couldn't be looked up.
	readsFailed int
}

// worked is false if the store failed, or if no attempt succeeded and the
// cause looks shared. One person whose reads fail never makes it false: once
// everyone else is sent they are the only one tried, in every sweep until
// they expire. OutcomeParkedLookupError shows them instead.
func (t sendTally) worked() bool {
	return !t.storeFailed && (t.succeeded || !t.sendFailed && t.readsFailed < 2)
}

// sendParked sends the entries of users. Each user's possible keys are looked
// for among the entries, so one without a user ID is found too. It returns the keys
// that must not expire in this sweep: those it is done with, and those of
// ready people it didn't get to try.
func (p *Processor) sendParked(
	ctx context.Context, log logr.Logger, entries []ParkedEntry, users []string,
) (keep map[string]bool, tally sendTally) {
	byKey := make(map[string]int, len(entries))
	for i, entry := range entries {
		// Without a track there is nothing to send; the entry expires.
		if entry.Track != "" {
			byKey[entry.Key] = i
		}
	}
	keep = map[string]bool{}
	parked := map[string][]int{}
	for _, user := range users {
		for track := range tracks {
			plan, err := PlanCall(Call{Type: callTrack, Event: track})
			if err != nil {
				continue
			}
			key := SendKey(user, plan.Event, plan.DedupKey)
			// Two tracks can share a key.
			if i, ok := byKey[key]; ok && !keep[key] {
				keep[key] = true
				parked[user] = append(parked[user], i)
			}
		}
		slices.Sort(parked[user])
	}
	began := p.now()
	// In random order, so people who are stuck can't hold up the rest.
	rand.Shuffle(len(users), func(i, j int) { users[i], users[j] = users[j], users[i] })
	for _, user := range users {
		readFailed := false
		for _, i := range parked[user] {
			if ctx.Err() != nil || p.now().Sub(began) >= parkedSendBudget {
				return keep, tally
			}
			switch p.processParked(ctx, log, entries[i], user) {
			case OutcomeSent, OutcomeDuplicate, OutcomeRecipientNotAllowed, OutcomeStaleClaim, OutcomeAmbiguous,
				OutcomeRejected, OutcomeInvalid:
				tally.succeeded = true
				if !p.removeParked(ctx, log, entries[i]) {
					tally.storeFailed = true
				}
			case OutcomeHeld:
				// It stays, however old, and says nothing about the sweep.
			case OutcomeRateLimited:
				tally.sendFailed = true
				return keep, tally
			case OutcomeLedgerUnavailable:
				tally.storeFailed = true
				return keep, tally
			case OutcomeNotSent:
				tally.sendFailed = true
				delete(keep, entries[i].Key)
			case OutcomeParkedLookupError:
				if !readFailed {
					readFailed = true
					tally.readsFailed++
				}
				delete(keep, entries[i].Key)
			default:
				delete(keep, entries[i].Key)
			}
		}
	}
	return keep, tally
}

// processParked runs a parked call through the same checks and claim as a
// live one. It is never given up here: expiry is its give-up. An unclear send
// is never retried, whatever RetryAmbiguous says: an entry can outlast the 24
// hours Resend keeps an Idempotency-Key.
func (p *Processor) processParked(ctx context.Context, log logr.Logger, entry ParkedEntry, user string) Outcome {
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
	defer cancel()
	call := Call{Type: callTrack, Event: entry.Track, UserID: user}
	plan, err := PlanCall(call)
	once := *p
	once.RetryAmbiguous = false
	outcome := once.process(callCtx, log, call, plan, err, entry.At)
	if outcome == OutcomeLookupError {
		// Counted apart from live calls, so one person who stays stuck shows.
		outcome = OutcomeParkedLookupError
	}
	if outcome != OutcomeAlreadyParked && outcome != OutcomeHeld {
		p.count(plan, outcome)
	}
	return outcome
}

// expireParked ends entries parked for longer than ParkedFor, except those in
// keep. It reports whether NATS worked.
func (p *Processor) expireParked(
	ctx context.Context, log logr.Logger, entries []ParkedEntry, keep map[string]bool,
) bool {
	ok := true
	ctx, cancel := context.WithTimeout(ctx, parkedExpiryBudget)
	defer cancel()
	for _, entry := range entries {
		if keep[entry.Key] || !p.expired(entry) {
			continue
		}
		outcome := p.expiryOutcome(ctx, log, entry)
		// A read cut short by the budget or a shutdown says nothing about
		// the person; the next sweep asks again.
		if ctx.Err() != nil {
			return ok
		}
		ok = p.endParked(ctx, log, entry, outcome) && ok
	}
	return ok
}

func (p *Processor) expired(entry ParkedEntry) bool {
	return p.now().Sub(entry.At) >= ParkedFor
}

// expiryOutcome is a loss unless Milo shows otherwise.
func (p *Processor) expiryOutcome(ctx context.Context, log logr.Logger, entry ParkedEntry) Outcome {
	if entry.User == "" {
		return OutcomeParkedExpired
	}
	deleted, err := p.People.UserDeleted(ctx, entry.User)
	if err == nil && deleted {
		return OutcomeParkedUserDeleted
	}
	neverApproved, unverified := false, false
	if err == nil {
		neverApproved, err = p.People.NeverApproved(ctx, entry.User)
	}
	if err == nil && !neverApproved {
		unverified, err = p.People.Unverified(ctx, entry.User)
	}
	if err != nil {
		log.Info("Can't tell why the person of an expiring call never became ready; counting it as missed",
			"parkedIdHash", p.LogIDs.ID(entry.Key), "reason", lookupErrorReason(err))
		return OutcomeParkedExpired
	}
	if neverApproved {
		return OutcomeParkedNotApproved
	}
	if unverified {
		return OutcomeParkedUnverified
	}
	return OutcomeParkedExpired
}

// dropDeleted ends entries whose User was deleted, which frees their room.
// Being rejected is no reason to: a rejected person can still be approved. It
// reports whether NATS worked. A failed read of Milo ends it early and does
// no harm, as the entries still expire.
func (p *Processor) dropDeleted(
	ctx context.Context, log logr.Logger, entries []ParkedEntry, keep map[string]bool,
) bool {
	ok := true
	ctx, cancel := context.WithTimeout(ctx, deletedCheckBudget)
	defer cancel()
	checks := 0
	// In random order, so every entry gets its turn when there are many.
	for _, i := range rand.Perm(len(entries)) {
		entry := entries[i]
		if entry.User == "" || keep[entry.Key] || p.expired(entry) {
			continue
		}
		if checks == maxDeletedChecks {
			break
		}
		checks++
		deleted, err := p.People.UserDeleted(ctx, entry.User)
		if err != nil {
			if ctx.Err() == nil {
				log.Info("Failed to check whether a parked call's User was deleted",
					"parkedIdHash", p.LogIDs.ID(entry.Key), "reason", lookupErrorReason(err))
			}
			break
		}
		if deleted {
			ok = p.endParked(ctx, log, entry, OutcomeParkedUserDeleted) && ok
		}
	}
	return ok
}

// endParked counts an entry that will not be sent, and removes it. One the
// ledger has as sent is only removed, and one being sent is left alone. It
// reports whether NATS worked.
func (p *Processor) endParked(ctx context.Context, log logr.Logger, entry ParkedEntry, outcome Outcome) bool {
	sent, inFlight, err := p.Ledger.Peek(ctx, entry.Key)
	if err != nil {
		log.Error(err, "Failed to check a parked call before dropping it")
		return false
	}
	if inFlight {
		return true
	}
	if !sent {
		// Counted before it is removed: a failed removal counts it again,
		// but no loss goes uncounted.
		plan, _ := PlanCall(Call{Type: callTrack, Event: entry.Track})
		log.Info("Dropped a parked call", "event", plan.Event, "outcome", string(outcome),
			"parkedIdHash", p.LogIDs.ID(entry.Key), "parkedAt", entry.At)
		p.count(plan, outcome)
	}
	return p.removeParked(ctx, log, entry)
}

// removeParked reports whether the entry was removed.
func (p *Processor) removeParked(ctx context.Context, log logr.Logger, entry ParkedEntry) bool {
	writeCtx, cancel := detached(ctx)
	defer cancel()
	if err := p.Parked.Remove(writeCtx, entry); err != nil {
		log.Error(err, "Failed to remove a parked call", "parkedIdHash", p.LogIDs.ID(entry.Key))
		return false
	}
	return true
}
