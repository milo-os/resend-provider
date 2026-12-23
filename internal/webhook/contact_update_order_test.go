package webhook

import (
	"context"
	"errors"
	"testing"

	"go.miloapis.com/email-provider-resend/internal/controller"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/mockprovider"
	"go.miloapis.com/email-provider-resend/internal/resend"
	notificationv1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	crtclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	finalizerpkg "sigs.k8s.io/controller-runtime/pkg/finalizer"
)

const (
	orderOldID = "00000000-0000-4000-8000-000000000001"
	orderNewID = "00000000-0000-4000-8000-000000000002"
)

// orderHarness runs the contact webhook handler and the Contact controller
// against one fake API server and a mock Resend provider.
type orderHarness struct {
	t          *testing.T
	client     crtclient.Client
	provider   *mockprovider.MockEmailProvider
	controller *controller.ContactController
	key        types.NamespacedName
}

// newOrderHarness starts with a Contact whose generation 1 is in Resend. With
// legacy set it has only the Update condition, as Contacts handled before
// ResendContactSynced do.
func newOrderHarness(t *testing.T, legacy bool) *orderHarness {
	t.Helper()
	h := &orderHarness{t: t, key: types.NamespacedName{Namespace: "milo-system", Name: "user-1"}}
	contact := &notificationv1.Contact{
		ObjectMeta: metav1.ObjectMeta{Namespace: h.key.Namespace, Name: h.key.Name, Generation: 1},
		Spec:       notificationv1.ContactSpec{Email: "first@example.test", GivenName: "First"},
		Status:     notificationv1.ContactStatus{ProviderID: orderOldID},
	}
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type: controller.ResendContactReadyCondition, Status: metav1.ConditionTrue,
		Reason: controller.ResendContactCreatedReason,
	})
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type: notificationv1.ContactUpdatedCondition, Status: metav1.ConditionTrue,
		Reason: notificationv1.ContactUpdatedReason, ObservedGeneration: 1,
	})
	if !legacy {
		meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
			Type: controller.ResendContactSyncedCondition, Status: metav1.ConditionTrue,
			Reason: controller.ResendContactAppliedReason, ObservedGeneration: 1,
		})
	}
	h.client = fake.NewClientBuilder().WithScheme(buildContactScheme(t)).
		WithStatusSubresource(&notificationv1.Contact{}).
		WithIndex(&notificationv1.Contact{}, contactStatusProviderIDIndexKey, contactProviderIDIndex).
		WithIndex(&notificationv1.ContactGroupMembership{}, "contact-namespaced-index", func(o crtclient.Object) []string {
			m := o.(*notificationv1.ContactGroupMembership)
			return []string{m.Spec.ContactRef.Namespace + "|" + m.Spec.ContactRef.Name}
		}).
		WithObjects(contact).Build()
	// Resend still holds the first address.
	h.provider = &mockprovider.MockEmailProvider{
		GetContactOutput:    emailprovider.GetContactOutput{ContactId: orderOldID, Email: "first@example.test"},
		CreateContactOutput: emailprovider.CreateContactOutput{ContactId: orderNewID},
		DeleteContactOutput: emailprovider.DeleteContactOutput{Deleted: true},
	}
	h.controller = &controller.ContactController{Client: h.client, EmailProvider: *emailprovider.NewService(h.provider, "from", "")}
	h.controller.Finalizers = finalizerpkg.NewFinalizers()
	return h
}

func (h *orderHarness) contact() *notificationv1.Contact {
	h.t.Helper()
	c := &notificationv1.Contact{}
	if err := h.client.Get(context.Background(), h.key, c); err != nil {
		h.t.Fatal(err)
	}
	return c
}

// changeAddress moves the Contact to a second address and bumps its
// generation, as the API server does on a spec change.
func (h *orderHarness) changeAddress() {
	h.t.Helper()
	c := h.contact()
	c.Spec.Email = "second@example.test"
	c.Generation++
	if err := h.client.Update(context.Background(), c); err != nil {
		h.t.Fatal(err)
	}
}

// webhookEvent has the contact webhook handle a Resend event for the
// Contact's Resend contact, such as one caused by an unsubscribe click.
func (h *orderHarness) webhookEvent(eventType resend.ContactEventType) {
	h.t.Helper()
	resp := NewResendContactWebhookV1(h.client).Handler.Handle(context.Background(), Request{
		ContactEvent: &resend.ParsedContactEvent{
			Envelope: resend.ContactEventEnvelope{Type: eventType},
			Contact:  resend.ContactBase{ID: h.contact().Status.ProviderID},
		},
	})
	if resp.HttpStatus != 200 {
		h.t.Fatalf("webhook answered %d", resp.HttpStatus)
	}
}

func (h *orderHarness) reconcile() {
	h.t.Helper()
	if _, err := h.controller.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
}

func (h *orderHarness) synced() *metav1.Condition {
	return meta.FindStatusCondition(h.contact().Status.Conditions, controller.ResendContactSyncedCondition)
}

// #119: a Resend event handled after an address change and before the
// reconcile stamps the Update condition with the new generation. The
// controller still moves the person to the new address, whatever the event.
func TestContactChangeAppliedWhenWebhookRunsFirst(t *testing.T) {
	for _, tc := range []struct {
		event   resend.ContactEventType
		pending bool
	}{
		// Any contact.updated stamps the condition.
		{resend.ContactUpdated, false},
		// contact.created and contact.deleted stamp it while an earlier
		// update waits for confirmation.
		{resend.ContactCreated, true},
		{resend.ContactDeleted, true},
	} {
		t.Run(string(tc.event), func(t *testing.T) {
			h := newOrderHarness(t, false)
			if tc.pending {
				c := h.contact()
				meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
					Type: notificationv1.ContactUpdatedCondition, Status: metav1.ConditionFalse,
					Reason: notificationv1.ContactUpdatePendingReason, ObservedGeneration: 1,
				})
				if err := h.client.Status().Update(context.Background(), c); err != nil {
					t.Fatal(err)
				}
			}
			h.changeAddress()
			h.webhookEvent(tc.event)
			if cond := meta.FindStatusCondition(h.contact().Status.Conditions,
				notificationv1.ContactUpdatedCondition); cond.ObservedGeneration != h.contact().Generation {
				t.Fatalf("the webhook did not stamp the Update condition; the test proves nothing")
			}
			h.reconcile()

			got := h.contact()
			if got.Status.ProviderID != orderNewID || h.provider.CreateContactCallCount != 1 {
				t.Fatalf("the move was not applied: providerID %s, creates %d",
					got.Status.ProviderID, h.provider.CreateContactCallCount)
			}
			if s := h.synced(); s == nil || s.ObservedGeneration != got.Generation {
				t.Fatalf("Synced = %+v, want generation %d", s, got.Generation)
			}
		})
	}
}

// After a change is applied, the next event and reconcile change nothing.
func TestContactAppliedChangeIsNotRepeated(t *testing.T) {
	h := newOrderHarness(t, false)
	h.changeAddress()
	h.reconcile()
	creates, reads := h.provider.CreateContactCallCount, len(h.provider.GetContactInputs)
	h.webhookEvent(resend.ContactUpdated)
	h.reconcile()
	if h.provider.CreateContactCallCount != creates || len(h.provider.GetContactInputs) != reads {
		t.Fatalf("the applied change was repeated: creates %d, reads %d",
			h.provider.CreateContactCallCount, len(h.provider.GetContactInputs))
	}
}

// A Contact from before the fix, in sync, first records its generation from
// its Update condition, without calling Resend; after that a webhook event
// can no longer hide a change.
func TestLegacyContactRecordsItsGenerationThenIsProtected(t *testing.T) {
	h := newOrderHarness(t, true)
	h.reconcile()
	if s := h.synced(); s == nil || s.ObservedGeneration != 1 {
		t.Fatalf("Synced = %+v, want generation 1", s)
	}
	if len(h.provider.GetContactInputs) != 0 || h.provider.CreateContactCallCount != 0 {
		t.Fatal("recording the generation called Resend")
	}

	h.changeAddress()
	h.webhookEvent(resend.ContactUpdated)
	h.reconcile()
	if h.contact().Status.ProviderID != orderNewID {
		t.Fatal("the change was hidden by the webhook event")
	}
}

// A Contact from before the fix with a change not yet applied records the
// generation before trying it. If the apply fails and a webhook event then
// stamps the Update condition, the retry still applies the change.
func TestLegacyContactFailedApplyThenWebhookIsRetried(t *testing.T) {
	h := newOrderHarness(t, true)
	h.changeAddress()
	h.reconcile() // records generation 1

	h.provider.GetContactErr = errors.New("resend answered 503")
	if _, err := h.controller.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key}); err == nil {
		t.Fatal("want the apply to fail")
	}
	h.webhookEvent(resend.ContactUpdated)
	h.provider.GetContactErr = nil
	h.reconcile()
	if h.contact().Status.ProviderID != orderNewID {
		t.Fatal("the failed change was hidden by the webhook event")
	}
}

// A Contact from before the fix with a change not yet applied gets it
// applied, as before.
func TestLegacyContactWithPendingChangeIsApplied(t *testing.T) {
	h := newOrderHarness(t, true)
	h.changeAddress()
	h.reconcile()
	h.reconcile()
	if h.contact().Status.ProviderID != orderNewID {
		t.Fatal("the pending change was not applied")
	}
}
