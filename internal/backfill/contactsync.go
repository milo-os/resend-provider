package backfill

import (
	"context"
	"fmt"
	"strings"
	"time"

	"golang.org/x/time/rate"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.miloapis.com/email-provider-resend/internal/controller"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

// ResendContactResyncRequestedReason marks a Contact the repair found out of
// date in Resend. Its ResendContactSynced observedGeneration is set to 0, so
// the Contact controller applies the Contact again through its normal update
// path, which keeps unsubscribes and topic choices.
const ResendContactResyncRequestedReason = "ResyncRequested"

// ContactSyncOptions configures ContactSync.
type ContactSyncOptions struct {
	// Client lists, reads and, with Apply, marks Contacts. It should read
	// from the API server, not a cache.
	Client client.Client
	// Provider reads Resend contacts.
	Provider emailprovider.EmailProvider
	// Apply marks out-of-date Contacts for the controller. Without it the
	// job only counts them.
	Apply bool
	// ReadLimiter paces the repair's own Resend reads.
	ReadLimiter *rate.Limiter
	// MarkLimiter paces marking. Each marked Contact makes the controller
	// call Resend several times, two or more per group membership on a
	// move, so this is much slower than ReadLimiter. Resend's rate limit is
	// shared with transactional email.
	MarkLimiter *rate.Limiter
	// Sleep waits between retries. It defaults to a context-aware sleep.
	Sleep func(context.Context, time.Duration) error
}

// ContactSyncResult counts what ContactSync found. It holds no names or
// addresses.
type ContactSyncResult struct {
	// Checked is the number of Contacts compared with their Resend contact.
	Checked int
	// InSync is the number whose Resend contact matches.
	InSync int
	// Stuck is the number whose Resend contact has another address or name.
	Stuck int
	// UnfinishedMoves is the number that moved to a new Resend contact, which
	// still exists, but whose old one was never deleted. They are marked like
	// Stuck ones; the controller then deletes the old contact.
	UnfinishedMoves int
	// Missing is the number whose Resend contact no longer exists. They are
	// never marked: the controller would create a new, subscribed contact
	// for someone who may have been removed on purpose.
	Missing int
	// Conflicting is the number that share a Resend contact with another
	// Contact giving it other names. They are never marked, since the
	// controller would rename the contact back and forth.
	Conflicting int
	// Marked is the number of Stuck and UnfinishedMoves marked for the
	// controller.
	Marked int
	// Skipped is the number not compared: being deleted, not yet in Resend,
	// recorded by the webhook as deleted in Resend, or with a change the
	// controller hasn't applied yet. Nothing clears the webhook's
	// ContactDeleted condition, so a Contact that has it is skipped on every
	// run, even if the controller later created a new Resend contact for it.
	Skipped int
	// Failed is the number whose Resend read or Kubernetes read or write
	// failed.
	Failed int
}

// ContactSync finds Contacts whose Resend contact doesn't match them, as
// #119 left some, and with Apply hands them back to the Contact controller.
// It compares the address, ignoring case since Resend may store it in
// another, and each name the Contact sets; a name the Contact leaves empty
// is not compared, because the update path can't clear one.
func ContactSync(ctx context.Context, opts ContactSyncOptions) (ContactSyncResult, error) {
	log := logf.FromContext(ctx).WithName("repair-contacts")
	result := ContactSyncResult{}
	read := pacing{Limiter: opts.ReadLimiter, Sleep: opts.Sleep}
	if read.Sleep == nil {
		read.Sleep = sleep
	}
	if read.Limiter == nil {
		read.Limiter = rate.NewLimiter(rate.Inf, 1)
	}
	markLimiter := opts.MarkLimiter
	if markLimiter == nil {
		markLimiter = rate.NewLimiter(rate.Inf, 1)
	}
	failed := func(stage string, err error) {
		result.Failed++
		// The class only: a message can carry an address.
		log.Info("A Contact could not be repaired", "stage", stage,
			"reason", string(apierrors.ReasonForError(err)), "type", fmt.Sprintf("%T", err))
	}

	// List everything before calling Resend, so a slow run never outlives
	// its list's continue token.
	keys, conflicting, err := listSyncKeys(ctx, opts.Client)
	if err != nil {
		return result, err
	}

	for _, key := range keys {
		// Read each Contact again: the list may be minutes old.
		contact := &notificationmiloapiscomv1alpha1.Contact{}
		if err := opts.Client.Get(ctx, key, contact); err != nil {
			if apierrors.IsNotFound(err) {
				result.Skipped++
			} else {
				failed("get", err)
			}
			continue
		}
		state := syncState(contact)
		if state == skip {
			result.Skipped++
			continue
		}

		// Every Contact, an unfinished move included, is read from Resend
		// first: one whose Resend contact is gone must never be marked.
		var resendContact emailprovider.GetContactOutput
		err := callWithRetry(ctx, read, func() error {
			var err error
			resendContact, err = opts.Provider.GetContact(ctx, emailprovider.GetContactInput{ID: contact.Status.ProviderID})
			return err
		})
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if apierrors.IsNotFound(err) {
			result.Missing++
			continue
		}
		if err != nil {
			failed("resend", err)
			continue
		}
		result.Checked++
		inSync := matches(contact, resendContact)
		switch {
		case !inSync && conflicting[contact.Status.ProviderID]:
			result.Conflicting++
			continue
		case state == unfinishedMove:
			result.UnfinishedMoves++
		case inSync:
			result.InSync++
			continue
		default:
			result.Stuck++
		}

		if !opts.Apply {
			continue
		}
		if err := markLimiter.Wait(ctx); err != nil {
			return result, err
		}
		if err := markForResync(ctx, opts.Client, contact); err != nil {
			failed("mark", err)
			continue
		}
		result.Marked++
	}

	log.Info("Compared Contacts with their Resend contacts", "apply", opts.Apply,
		"checked", result.Checked, "inSync", result.InSync, "stuck", result.Stuck,
		"unfinishedMoves", result.UnfinishedMoves, "missing", result.Missing,
		"conflicting", result.Conflicting, "marked", result.Marked,
		"skipped", result.Skipped, "failed", result.Failed)
	return result, nil
}

// listSyncKeys lists every Contact and returns their keys, and the Resend
// contact IDs that Contacts with different names share.
func listSyncKeys(ctx context.Context, reader client.Reader) ([]types.NamespacedName, map[string]bool, error) {
	var keys []types.NamespacedName
	names := map[string][2]string{}
	conflicting := map[string]bool{}
	listOpts := []client.ListOption{client.Limit(contactPageSize)}
	for {
		contacts := &notificationmiloapiscomv1alpha1.ContactList{}
		if err := reader.List(ctx, contacts, listOpts...); err != nil {
			return nil, nil, fmt.Errorf("failed to list contacts: %w", err)
		}
		for i := range contacts.Items {
			contact := &contacts.Items[i]
			keys = append(keys, client.ObjectKeyFromObject(contact))
			id := contact.Status.ProviderID
			if id == "" || !contact.DeletionTimestamp.IsZero() ||
				meta.IsStatusConditionTrue(contact.Status.Conditions, notificationmiloapiscomv1alpha1.ContactDeletedCondition) {
				continue
			}
			// The controller never sends an empty name, so only names both
			// Contacts set can conflict.
			seen := names[id]
			for field, name := range [2]string{contact.Spec.GivenName, contact.Spec.FamilyName} {
				if name == "" {
					continue
				}
				if seen[field] != "" && seen[field] != name {
					conflicting[id] = true
				}
				seen[field] = name
			}
			names[id] = seen
		}
		if contacts.Continue == "" {
			return keys, conflicting, nil
		}
		listOpts = []client.ListOption{client.Limit(contactPageSize), client.Continue(contacts.Continue)}
	}
}

type contactSyncState int

const (
	skip contactSyncState = iota
	compare
	unfinishedMove
)

// syncState decides what the repair does with a Contact. It compares one
// that has a Resend contact and that the controller considers applied; any
// other the controller handles anyway.
func syncState(contact *notificationmiloapiscomv1alpha1.Contact) contactSyncState {
	conditions := contact.Status.Conditions
	if !contact.DeletionTimestamp.IsZero() || contact.Status.ProviderID == "" ||
		meta.FindStatusCondition(conditions, controller.ResendContactReadyCondition) == nil ||
		meta.IsStatusConditionTrue(conditions, notificationmiloapiscomv1alpha1.ContactDeletedCondition) {
		return skip
	}
	synced := meta.FindStatusCondition(conditions, controller.ResendContactSyncedCondition)
	updated := meta.FindStatusCondition(conditions, notificationmiloapiscomv1alpha1.ContactUpdatedCondition)
	var applied bool
	switch {
	case synced != nil:
		applied = synced.ObservedGeneration == contact.Generation
	case updated != nil:
		applied = updated.ObservedGeneration == contact.Generation
	}
	if !applied {
		return skip
	}
	// A recorded move with nothing left to apply is one whose old contact
	// was never deleted.
	if meta.FindStatusCondition(conditions, controller.ResendContactMoveCondition) != nil {
		return unfinishedMove
	}
	return compare
}

func matches(contact *notificationmiloapiscomv1alpha1.Contact, resendContact emailprovider.GetContactOutput) bool {
	if !strings.EqualFold(contact.Spec.Email, resendContact.Email) {
		return false
	}
	if contact.Spec.GivenName != "" && contact.Spec.GivenName != resendContact.GivenName {
		return false
	}
	if contact.Spec.FamilyName != "" && contact.Spec.FamilyName != resendContact.FamilyName {
		return false
	}
	return true
}

// markForResync sets the Contact's ResendContactSynced observedGeneration to
// 0, under the optimistic lock, so the controller applies the Contact again.
func markForResync(ctx context.Context, c client.Client, contact *notificationmiloapiscomv1alpha1.Contact) error {
	original := contact.DeepCopy()
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type:               controller.ResendContactSyncedCondition,
		Status:             metav1.ConditionFalse,
		Reason:             ResendContactResyncRequestedReason,
		Message:            "The repair found the Resend contact out of date",
		ObservedGeneration: 0,
	})
	return c.Status().Patch(ctx, contact, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{}))
}
