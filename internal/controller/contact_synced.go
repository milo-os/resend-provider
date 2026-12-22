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

// ResendContactRecordedReason is the reason when the generation was taken
// from the Update condition of a Contact handled before
// ResendContactSynced existed.
const ResendContactRecordedReason = "RecordedFromUpdate"

// appliedGeneration returns the Contact generation this controller last
// applied to Resend. known is false for a Contact without
// ResendContactSynced.
func appliedGeneration(contact *notificationmiloapiscomv1alpha1.Contact) (generation int64, known bool) {
	if synced := meta.FindStatusCondition(contact.Status.Conditions, ResendContactSyncedCondition); synced != nil {
		return synced.ObservedGeneration, true
	}
	return 0, false
}

// recordLegacyGeneration gives a Contact handled before ResendContactSynced
// existed that condition, at the generation its Update condition shows, and
// reports whether it did. That generation is the best record there is: if a
// webhook event already stamped it past what was applied, the change it hid
// is lost until repaired.
func recordLegacyGeneration(contact *notificationmiloapiscomv1alpha1.Contact) bool {
	if meta.FindStatusCondition(contact.Status.Conditions, ResendContactSyncedCondition) != nil {
		return false
	}
	updated := meta.FindStatusCondition(contact.Status.Conditions, notificationmiloapiscomv1alpha1.ContactUpdatedCondition)
	if updated == nil {
		return false
	}
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type:               ResendContactSyncedCondition,
		Status:             metav1.ConditionUnknown,
		Reason:             ResendContactRecordedReason,
		Message:            "Recorded from the Update condition of a Contact handled before this condition existed",
		ObservedGeneration: updated.ObservedGeneration,
	})
	return true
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
