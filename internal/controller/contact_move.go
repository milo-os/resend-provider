package controller

import (
	"context"
	"fmt"
	"regexp"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// ResendContactMoveCondition is True while a Resend contact the person's
	// choices were copied from still has to be deleted. Its message is that
	// contact's ID.
	//
	// The message is a stand-in for a real status field, such as a list of
	// provider contacts pending deletion on Milo's Contact type, which would
	// be a change to Milo's API. Contact status can't be written by
	// customers, so the ID in it can't be pointed at another person's
	// contact.
	ResendContactMoveCondition = "ResendContactMove"
	// ResendContactMovePendingReason is the reason while the delete is due.
	ResendContactMovePendingReason = "OldContactPendingDelete"
)

// resendContactIDPattern is the form of a Resend contact ID.
var resendContactIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// pendingMove returns the Resend contact an earlier move left for deletion,
// or "" if there is none. A message that isn't a Resend contact ID, or that
// names the contact the Contact points to, is an error, and nothing is
// deleted.
func pendingMove(contact *notificationmiloapiscomv1alpha1.Contact) (string, error) {
	cond := meta.FindStatusCondition(contact.Status.Conditions, ResendContactMoveCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		return "", nil
	}
	if !resendContactIDPattern.MatchString(cond.Message) {
		return "", fmt.Errorf("condition %s does not hold a Resend contact ID; deleting nothing", ResendContactMoveCondition)
	}
	if cond.Message == contact.Status.ProviderID {
		return "", fmt.Errorf("condition %s names the contact the Contact points to; deleting nothing",
			ResendContactMoveCondition)
	}
	return cond.Message, nil
}

// moveContact brings the Resend contact in line with a changed Contact and
// returns the Resend contact the Contact should point to. On an address
// change the person's choices are copied to a contact for the new address,
// and the old contact is deleted only after the Contact points to the new
// one, with the old one recorded, in a single status write:
//
//  1. Copy the choices (or update in place when the address is unchanged).
//     The source is the contact the Contact points to, or, if that one is
//     gone from Resend, the contact an earlier move left for deletion.
//  2. Delete the contact an earlier move left, if it is no longer the source
//     or the target; its choices are already on one of them.
//  3. Write status: the new contact as providerID, and the old one in
//     ResendContactMoveCondition.
//  4. Delete the old contact, and clear the condition with the caller's
//     status write.
//
// A failure at any step leaves the person's opt-outs on a contact the
// Contact can reach: before step 3 the Contact still points to the source,
// and the retry finds a new contact from this attempt by its address and
// only adds opt-outs; after it, the Contact points to the new contact and
// still records the old one.
func (r *ContactController) moveContact(
	ctx context.Context, contact, original *notificationmiloapiscomv1alpha1.Contact,
) (string, error) {
	pending, err := pendingMove(contact)
	if err != nil {
		return "", err
	}

	update, err := r.EmailProvider.UpdateContact(ctx, *contact, pending)
	if err != nil {
		return "", err
	}

	if pending != "" && pending != update.ContactID && pending != update.MovedFrom {
		if err := r.deleteUnused(ctx, contact, pending, update.ContactID); err != nil {
			return "", fmt.Errorf("failed to delete the contact an earlier move left: %w", err)
		}
	}

	deleteOld := update.MovedFrom != ""
	if deleteOld && update.MovedFrom == contact.Status.ProviderID {
		// Keep the old contact if another Contact still uses it.
		inUse, err := resendContactInUseByOthers(ctx, r.Client, contact)
		if err != nil {
			return "", err
		}
		deleteOld = !inUse
	}
	if !deleteOld {
		meta.RemoveStatusCondition(&contact.Status.Conditions, ResendContactMoveCondition)
		return update.ContactID, nil
	}

	contact.Status.ProviderID = update.ContactID
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type:               ResendContactMoveCondition,
		Status:             metav1.ConditionTrue,
		Reason:             ResendContactMovePendingReason,
		Message:            update.MovedFrom,
		ObservedGeneration: contact.GetGeneration(),
	})
	// Write through a copy: the response carries the latest spec and
	// generation, and the rest of this reconcile must keep describing the
	// address it moved to. The lock makes a concurrent writer's change fail
	// this write, before anything is deleted, rather than be overwritten.
	written := contact.DeepCopy()
	if err := r.Client.Status().Patch(ctx, written,
		client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{}),
		client.FieldOwner("contact-controller")); err != nil {
		return "", fmt.Errorf("failed to record the new contact before deleting the old one: %w", err)
	}
	// The caller's final status write is locked against this version.
	original.ResourceVersion = written.ResourceVersion
	contact.ResourceVersion = written.ResourceVersion

	if err := r.deleteUnused(ctx, contact, update.MovedFrom, update.ContactID); err != nil {
		return "", fmt.Errorf("failed to delete the old contact: %w", err)
	}
	meta.RemoveStatusCondition(&contact.Status.Conditions, ResendContactMoveCondition)
	return update.ContactID, nil
}

// deleteUnused deletes a Resend contact a move left, unless another Contact
// uses it. It first carries the contact's opt-outs to intoID, the contact the
// person moved to, since they may have unsubscribed from mail sent to the old
// address after their choices were copied; if that fails, nothing is
// deleted.
func (r *ContactController) deleteUnused(
	ctx context.Context, contact *notificationmiloapiscomv1alpha1.Contact, providerID, intoID string,
) error {
	inUse, err := resendContactIDInUseByOthers(ctx, r.Client, contact, providerID)
	if err != nil || inUse {
		return err
	}
	if err := r.EmailProvider.CarryOptOuts(ctx, providerID, intoID); err != nil {
		return err
	}
	return r.EmailProvider.DeleteContactByID(ctx, providerID)
}
