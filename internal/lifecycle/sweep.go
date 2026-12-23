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
)

// missParkedExpired is the miss reason for a parked call whose person never
// became ready.
const missParkedExpired = "parked_expired"

// ReadyUsers lists people whose parked calls may be ready to send.
type ReadyUsers interface {
	// ReadyUsers returns user IDs that are worth looking up. Contacts.Lookup
	// still decides.
	ReadyUsers(ctx context.Context) ([]string, error)
}

// RunParked sends and expires parked calls, now and every minute, until ctx
// ends. A send already under way is finished first.
func (p *Processor) RunParked(ctx context.Context, log logr.Logger) {
	started := p.now()
	// Until the first sweep, count from the start, so an alert on the last
	// sweep's age also covers a sweep that never succeeds.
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

// sweepParked is one sweep. started is when the process started sweeping.
func (p *Processor) sweepParked(ctx context.Context, log logr.Logger, started time.Time) {
	entries, err := p.Parked.List(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Error(err, "Failed to list parked calls")
		}
		return
	}
	p.Metrics.Parked.Set(float64(len(entries)))
	p.Metrics.ParkedLastSweep.Set(float64(p.now().Unix()))
	if len(entries) == 0 {
		return
	}
	users, err := p.ReadyUsers.ReadyUsers(ctx)
	if err != nil {
		// Nothing expires either: a person may be ready.
		log.Info("Failed to list the people who are ready", "reason", lookupErrorReason(err))
		return
	}
	keep := p.sendParked(ctx, log, entries, users)
	if p.now().Sub(started) >= parkedWarmUp {
		p.expireParked(ctx, log, entries, keep)
	}
}

// sendParked sends the entries of users. An entry holds no user ID, so each
// user's possible keys are looked for among the entries. It returns the keys
// that must not expire in this sweep: those it is done with, and those of
// ready people it didn't get to try.
func (p *Processor) sendParked(
	ctx context.Context, log logr.Logger, entries []ParkedEntry, users []string,
) map[string]bool {
	byKey := make(map[string]int, len(entries))
	for i, entry := range entries {
		// Without a track there is nothing to send; the entry expires.
		if entry.Track != "" {
			byKey[entry.Key] = i
		}
	}
	keep := map[string]bool{}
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
		for _, i := range parked[user] {
			if ctx.Err() != nil || p.now().Sub(began) >= parkedSendBudget {
				return keep
			}
			switch p.processParked(ctx, log, entries[i], user) {
			case OutcomeSent, OutcomeDuplicate, OutcomeRecipientNotAllowed, OutcomeStaleClaim, OutcomeAmbiguous,
				OutcomeRejected, OutcomeInvalid:
				p.removeParked(ctx, log, entries[i])
			case OutcomeRateLimited, OutcomeLedgerUnavailable:
				return keep
			default:
				delete(keep, entries[i].Key)
			}
		}
	}
	return keep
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
	outcome := once.process(callCtx, log, call, plan, err)
	if outcome != OutcomeAlreadyParked {
		p.count(plan, outcome)
	}
	return outcome
}

// expireParked counts and removes entries parked for longer than ParkedFor,
// except those in keep.
func (p *Processor) expireParked(
	ctx context.Context, log logr.Logger, entries []ParkedEntry, keep map[string]bool,
) {
	ctx, cancel := context.WithTimeout(ctx, parkedExpiryBudget)
	defer cancel()
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		if keep[entry.Key] || p.now().Sub(entry.At) < ParkedFor {
			continue
		}
		sent, inFlight, err := p.Ledger.Peek(ctx, entry.Key)
		if err != nil {
			log.Error(err, "Failed to check a parked call before expiring it")
			continue
		}
		if inFlight {
			continue
		}
		if !sent {
			// Counted before it is removed: a failed removal counts it
			// again, but no loss goes uncounted.
			plan, _ := PlanCall(Call{Type: callTrack, Event: entry.Track})
			log.Info("A parked call expired; counting it as missed", "event", plan.Event,
				"parkedIdHash", p.LogIDs.ID(entry.Key), "parkedAt", entry.At)
			p.Metrics.Misses.WithLabelValues(missParkedExpired).Inc()
		}
		p.removeParked(ctx, log, entry)
	}
}

func (p *Processor) removeParked(ctx context.Context, log logr.Logger, entry ParkedEntry) {
	writeCtx, cancel := detached(ctx)
	defer cancel()
	if err := p.Parked.Remove(writeCtx, entry); err != nil {
		log.Error(err, "Failed to remove a parked call", "parkedIdHash", p.LogIDs.ID(entry.Key))
	}
}
