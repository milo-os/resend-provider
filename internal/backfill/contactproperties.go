// Package backfill holds one-off jobs that bring existing provider records up
// to date with what the controllers now write.
package backfill

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/resend/resend-go/v3"
	"golang.org/x/time/rate"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

// contactPageSize bounds how many Contacts are held in memory at once.
const contactPageSize = 100

// maxRateLimitRetries is how many times one contact's update is retried after
// Resend answers 429.
const maxRateLimitRetries = 5

// ContactPropertiesOptions configures ContactProperties.
type ContactPropertiesOptions struct {
	// Reader lists Contacts. It should read from the API server, not a cache.
	Reader client.Reader
	// Provider writes the properties.
	Provider emailprovider.EmailProvider
	// Apply makes the job write. Without it the job only reports what it
	// would write.
	Apply bool
	// Limiter paces the job's Resend requests. Resend's rate limit is shared
	// by every API key on the team, including the one that sends
	// transactional email, so the job should take only part of it.
	Limiter *rate.Limiter
	// Sleep waits between retries. It defaults to a context-aware sleep.
	Sleep func(context.Context, time.Duration) error
}

// ContactPropertiesResult counts what ContactProperties did.
type ContactPropertiesResult struct {
	// Updated is the number of contacts written, or that would be written in
	// a dry run.
	Updated int
	// Skipped is the number of Contacts with no provider contact or no User
	// subject, that are being deleted, or whose Resend contact an earlier
	// Contact already covers.
	Skipped int
	// Failed is the number of contacts whose update failed.
	Failed int
	// Conflicts is the number of Resend contacts left unwritten because
	// Contacts of different Users share them.
	Conflicts int
}

// ContactProperties sets the custom properties of every existing Resend
// contact that a Milo Contact owns, such as milo_user_id. It sends one
// property-only update per contact, so contacts' unsubscribe flags and
// topics are never touched, and running it again is safe.
//
// A failed contact is logged and counted, and the job carries on with the
// rest. An error is returned only when the Contacts can't be listed or the
// property definitions can't be created.
func ContactProperties(ctx context.Context, opts ContactPropertiesOptions) (ContactPropertiesResult, error) {
	log := logf.FromContext(ctx).WithName("backfill-contact-properties")
	result := ContactPropertiesResult{}
	if opts.Sleep == nil {
		opts.Sleep = sleep
	}
	if opts.Limiter == nil {
		opts.Limiter = rate.NewLimiter(rate.Inf, 1)
	}

	targets, skipped, err := listTargets(ctx, opts.Reader)
	if err != nil {
		return result, err
	}
	result.Skipped = skipped

	ensured := false
	for _, target := range targets {
		if target.conflict {
			// Two Users' Contacts share one Resend contact, which holds one
			// milo_user_id. Writing either would hide the other, so neither is
			// written; the conflict is left for a person to resolve.
			log.Info("Skipping Resend contact shared by Contacts of different Users",
				"contact", target.key, "providerID", target.providerID)
			result.Conflicts++
			continue
		}

		if !opts.Apply {
			log.Info("Would set contact properties", "contact", target.key,
				"providerID", target.providerID, "properties", propertyKeys(target.properties))
			result.Updated++
			continue
		}

		if !ensured {
			for key := range target.properties {
				if err := callWithRetry(ctx, pacing{Limiter: opts.Limiter, Sleep: opts.Sleep}, func() error {
					return opts.Provider.EnsureContactProperty(ctx, emailprovider.EnsureContactPropertyInput{Key: key})
				}); err != nil {
					return result, fmt.Errorf("failed to ensure contact property %s: %w", key, err)
				}
			}
			ensured = true
		}

		err := callWithRetry(ctx, pacing{Limiter: opts.Limiter, Sleep: opts.Sleep}, func() error {
			return opts.Provider.UpdateContactProperties(ctx, emailprovider.UpdateContactPropertiesInput{
				ContactId:  target.providerID,
				Properties: target.properties,
			})
		})
		if err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			log.Error(err, "Failed to set contact properties", "contact", target.key, "providerID", target.providerID)
			result.Failed++
			continue
		}
		log.Info("Set contact properties", "contact", target.key,
			"providerID", target.providerID, "properties", propertyKeys(target.properties))
		result.Updated++
	}
	return result, nil
}

// target is one Resend contact the backfill writes.
type target struct {
	key        string
	providerID string
	properties map[string]string
	// conflict marks a Resend contact that Contacts of different Users share.
	conflict bool
}

// listTargets reads every Contact and returns one target per Resend contact
// to write, in the order first seen, and how many Contacts were skipped.
// Contacts are all read before anything is written, so a Resend contact
// shared by Contacts on different pages is still caught.
func listTargets(ctx context.Context, reader client.Reader) ([]*target, int, error) {
	var targets []*target
	byProviderID := map[string]*target{}
	skipped := 0

	listOpts := []client.ListOption{client.Limit(contactPageSize)}
	for {
		contacts := &notificationmiloapiscomv1alpha1.ContactList{}
		if err := reader.List(ctx, contacts, listOpts...); err != nil {
			return nil, 0, fmt.Errorf("failed to list contacts: %w", err)
		}
		for i := range contacts.Items {
			contact := contacts.Items[i]
			properties := emailprovider.ContactProperties(contact)
			if contact.Status.ProviderID == "" || len(properties) == 0 || !contact.DeletionTimestamp.IsZero() {
				skipped++
				continue
			}
			if existing, ok := byProviderID[contact.Status.ProviderID]; ok {
				if !maps.Equal(existing.properties, properties) {
					existing.conflict = true
				}
				skipped++
				continue
			}
			t := &target{
				key:        client.ObjectKeyFromObject(&contact).String(),
				providerID: contact.Status.ProviderID,
				properties: properties,
			}
			byProviderID[t.providerID] = t
			targets = append(targets, t)
		}
		if contacts.Continue == "" {
			return targets, skipped, nil
		}
		listOpts = []client.ListOption{client.Limit(contactPageSize), client.Continue(contacts.Continue)}
	}
}

// pacing is how a backfill spaces its Resend requests.
type pacing struct {
	Limiter *rate.Limiter
	Sleep   func(context.Context, time.Duration) error
}

// callWithRetry waits for the limiter and calls fn, retrying after Resend's
// Retry-After when Resend answers 429.
func callWithRetry(ctx context.Context, opts pacing, fn func() error) error {
	for attempt := 0; ; attempt++ {
		if err := opts.Limiter.Wait(ctx); err != nil {
			return err
		}
		err := fn()
		var limited *resend.RateLimitError
		if !errors.As(err, &limited) || attempt >= maxRateLimitRetries {
			return err
		}
		if err := opts.Sleep(ctx, retryAfter(limited)); err != nil {
			return err
		}
	}
}

// retryAfter is how long Resend asked the caller to wait, or one second when
// it didn't say.
func retryAfter(err *resend.RateLimitError) time.Duration {
	if seconds, parseErr := strconv.Atoi(err.RetryAfter); parseErr == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return time.Second
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// propertyKeys lists the keys of properties, never their values, for logs.
func propertyKeys(properties map[string]string) []string {
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	return keys
}
