package controller

import (
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// ResendContactSyncedCondition records, in its observedGeneration, the
	// Contact generation this controller last applied to Resend. Only this
	// controller writes it.
	//
	// The controller used to decide from the Update condition, which the
	// contact webhook also writes: it stamps it with the Contact's current
	// generation when it handles a Resend event, so an event handled after a
	// spec change and before the reconcile hid that change for good (#119).
	// Deciding from a condition the webhook never writes also holds while an
	// older webhook build runs during a rollout.
	ResendContactSyncedCondition = "ResendContactSynced"
	// ResendContactAppliedReason is the reason once a generation is applied.
	ResendContactAppliedReason = "Applied"
)

// appliedGeneration returns the Contact generation this controller last
// applied to Resend. A Contact from before ResendContactSynced falls back to
// its Update condition. known is false for a Contact with neither, which has
// never been created in Resend.
func appliedGeneration(contact *notificationmiloapiscomv1alpha1.Contact) (generation int64, known bool) {
	if synced := meta.FindStatusCondition(contact.Status.Conditions, ResendContactSyncedCondition); synced != nil {
		return synced.ObservedGeneration, true
	}
	if updated := meta.FindStatusCondition(contact.Status.Conditions,
		notificationmiloapiscomv1alpha1.ContactUpdatedCondition); updated != nil {
		return updated.ObservedGeneration, true
	}
	return 0, false
}

// markApplied records that the Contact's current generation has been
// applied to Resend.
func markApplied(contact *notificationmiloapiscomv1alpha1.Contact) {
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type:               ResendContactSyncedCondition,
		Status:             metav1.ConditionTrue,
		Reason:             ResendContactAppliedReason,
		Message:            "The Contact's current spec is applied to Resend",
		ObservedGeneration: contact.GetGeneration(),
	})
}
