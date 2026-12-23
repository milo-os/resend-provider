package controller

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	notificationv1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	finalizerpkg "sigs.k8s.io/controller-runtime/pkg/finalizer"

	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/resendfake"
)

const (
	moveOldID      = "00000000-0000-4000-8000-0000000000aa"
	moveOldAddress = "first-address@example.test"
	moveSecond     = "second-address@example.test"
	moveThird      = "third-address@example.test"
)

// moveHarness runs the Contact controller against a fake Resend and a fake
// API server whose status writes can be made to fail.
type moveHarness struct {
	t          *testing.T
	resend     *resendfake.Resend
	client     client.Client
	controller *ContactController
	key        types.NamespacedName
	// failStatus fails the next status writes for which it returns true.
	failStatus func(obj *notificationv1.Contact) bool
	// beforeStatus runs before each status write, with the unintercepted
	// client, to change the Contact while the reconcile is under way.
	beforeStatus func(c client.Client, obj *notificationv1.Contact)
}

func newMoveHarness(t *testing.T) *moveHarness {
	t.Helper()
	h := &moveHarness{t: t, resend: resendfake.New(), key: types.NamespacedName{Namespace: "milo-system", Name: "user-1"}}
	// The person opted out of everything on the first address.
	h.resend.Add(&resendfake.Contact{ID: moveOldID, Email: moveOldAddress, Unsubscribed: true,
		Topics: map[string]string{resendfake.TopicNews: "opt_out"}})

	contact := &notificationv1.Contact{
		ObjectMeta: metav1.ObjectMeta{Namespace: h.key.Namespace, Name: h.key.Name, Generation: 1},
		Spec: notificationv1.ContactSpec{Email: moveOldAddress, SubjectRef: &notificationv1.SubjectReference{
			APIGroup: "iam.miloapis.com", Kind: "User", Name: "user-1"}},
		Status: notificationv1.ContactStatus{ProviderID: moveOldID},
	}
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type: notificationv1.ContactUpdatedCondition, Status: metav1.ConditionTrue,
		Reason: notificationv1.ContactUpdatedReason, ObservedGeneration: 1,
	})
	markApplied(contact)
	meta.SetStatusCondition(&contact.Status.Conditions, metav1.Condition{
		Type: ResendContactReadyCondition, Status: metav1.ConditionTrue, Reason: ResendContactCreatedReason,
	})

	scheme := runtime.NewScheme()
	if err := notificationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h.client = fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&notificationv1.Contact{}).
		WithIndex(&notificationv1.Contact{}, contactProviderIDIndexKey, contactProviderIDIndex).
		WithIndex(&notificationv1.ContactGroupMembership{}, contactNamespacedIndexKey, func(o client.Object) []string {
			m := o.(*notificationv1.ContactGroupMembership)
			return []string{buildContactNamespacedIndexKey(m.Spec.ContactRef.Name, m.Spec.ContactRef.Namespace)}
		}).
		WithIndex(&notificationv1.ContactGroupMembershipRemoval{}, contactNamespacedIndexKey, func(o client.Object) []string {
			m := o.(*notificationv1.ContactGroupMembershipRemoval)
			return []string{buildContactNamespacedIndexKey(m.Spec.ContactRef.Name, m.Spec.ContactRef.Namespace)}
		}).
		WithObjects(contact).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object,
				patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if h.failStatus != nil && h.failStatus(obj.(*notificationv1.Contact)) {
					return errors.New("injected status write failure")
				}
				if h.beforeStatus != nil {
					h.beforeStatus(c, obj.(*notificationv1.Contact))
				}
				return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		}).Build()

	srv := httptest.NewServer(h.resend)
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	provider := emailprovider.NewResendEmailProviderWithBaseURL("re_test", base)
	h.controller = &ContactController{Client: h.client, EmailProvider: *emailprovider.NewService(provider, "from", "")}
	h.controller.Finalizers = finalizerpkg.NewFinalizers()
	return h
}

func (h *moveHarness) contact() *notificationv1.Contact {
	h.t.Helper()
	c := &notificationv1.Contact{}
	if err := h.client.Get(context.Background(), h.key, c); err != nil {
		h.t.Fatal(err)
	}
	return c
}

// changeAddress sets a new address and bumps the generation, as the API
// server does on a spec change.
func (h *moveHarness) changeAddress(address string) {
	h.t.Helper()
	c := h.contact()
	c.Spec.Email = address
	c.Generation++
	if err := h.client.Update(context.Background(), c); err != nil {
		h.t.Fatal(err)
	}
}

func (h *moveHarness) reconcile() error {
	_, err := h.controller.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
	return err
}

// assertOptOutsOn checks that the Contact points at a Resend contact for
// address holding the person's opt-outs, that no other contact is left, and
// that nothing ever subscribed anyone.
func (h *moveHarness) assertOptOutsOn(address string) {
	h.t.Helper()
	c := h.contact()
	h.resend.Mu.Lock()
	defer h.resend.Mu.Unlock()
	if len(h.resend.Resubscribed) > 0 {
		h.t.Fatalf("a write subscribed someone who had opted out: %v", h.resend.Resubscribed)
	}
	target := h.resend.Contacts[c.Status.ProviderID]
	if target == nil || !strings.EqualFold(target.Email, address) {
		h.t.Fatalf("the Contact points at %q, not a contact for %s; contacts: %+v", c.Status.ProviderID, address, h.resend.Contacts)
	}
	if !target.Unsubscribed || target.Topics[resendfake.TopicNews] != "opt_out" {
		h.t.Fatalf("the contact for %s lost the opt-outs: %+v", address, target)
	}
	if len(h.resend.Contacts) != 1 {
		h.t.Fatalf("want one Resend contact left, got %+v", h.resend.Contacts)
	}
	if meta.FindStatusCondition(c.Status.Conditions, ResendContactMoveCondition) != nil {
		h.t.Fatalf("a finished move left its condition: %+v", c.Status.Conditions)
	}
}

// The reviewers' sequence on #114: the old contact is deleted, the status
// write then fails, and the address changes again before the retry.
func TestMove_LostStatusWriteThenAnotherMove(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	// Fail the first status write made after the old contact is deleted.
	h.failStatus = func(*notificationv1.Contact) bool {
		h.resend.Mu.Lock()
		defer h.resend.Mu.Unlock()
		_, oldExists := h.resend.Contacts[moveOldID]
		return !oldExists
	}
	if err := h.reconcile(); err == nil {
		t.Fatal("want the injected failure")
	}
	h.failStatus = nil

	h.changeAddress(moveThird)
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	h.assertOptOutsOn(moveThird)
}

// The status write before the delete fails. The retry finds the contact
// made for the new address and only adds opt-outs.
func TestMove_StatusWriteBeforeDeleteFails(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	h.failStatus = func(c *notificationv1.Contact) bool {
		return meta.FindStatusCondition(c.Status.Conditions, ResendContactMoveCondition) != nil
	}
	if err := h.reconcile(); err == nil {
		t.Fatal("want the injected failure")
	}
	h.resend.Mu.Lock()
	_, oldKept := h.resend.Contacts[moveOldID]
	h.resend.Mu.Unlock()
	if !oldKept {
		t.Fatal("the old contact was deleted before the Contact recorded the new one")
	}
	h.failStatus = nil
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	h.assertOptOutsOn(moveSecond)
}

// The status write before the delete fails, then the address changes again:
// the old contact is still the source of the opt-outs.
func TestMove_StatusWriteBeforeDeleteFailsThenAnotherMove(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	h.failStatus = func(c *notificationv1.Contact) bool {
		return meta.FindStatusCondition(c.Status.Conditions, ResendContactMoveCondition) != nil
	}
	if err := h.reconcile(); err == nil {
		t.Fatal("want the injected failure")
	}
	h.failStatus = nil
	h.changeAddress(moveThird)
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	c := h.contact()
	h.resend.Mu.Lock()
	third := h.resend.Contacts[c.Status.ProviderID]
	h.resend.Mu.Unlock()
	if third == nil || third.Email != moveThird || !third.Unsubscribed {
		t.Fatalf("the third address's contact lacks the opt-outs: %+v", third)
	}
	// The contact made for the second address is left behind, with the
	// opt-outs and in no segment: nothing records it.
}

// The delete fails after the status write, then the address changes again.
func TestMove_DeleteFailsThenAnotherMove(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	h.resend.Fail["DELETE delete"] = 1
	if err := h.reconcile(); err == nil {
		t.Fatal("want the delete failure")
	}
	c := h.contact()
	cond := meta.FindStatusCondition(c.Status.Conditions, ResendContactMoveCondition)
	if cond == nil || cond.Message != moveOldID {
		t.Fatalf("the old contact is not recorded for deletion: %+v", c.Status.Conditions)
	}
	h.changeAddress(moveThird)
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	h.assertOptOutsOn(moveThird)
}

// The delete fails, and the recorded target is then deleted in Resend: the
// old contact is the source again.
func TestMove_RecordedTargetGoneFromResend(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	h.resend.Fail["DELETE delete"] = 1
	if err := h.reconcile(); err == nil {
		t.Fatal("want the delete failure")
	}
	target := h.contact().Status.ProviderID
	h.resend.Mu.Lock()
	delete(h.resend.Contacts, target)
	h.resend.Mu.Unlock()

	h.changeAddress(moveThird)
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	h.assertOptOutsOn(moveThird)
}

// The delete fails and the retry has nothing new to do: it finishes the
// delete.
func TestMove_DeleteFailsThenRetry(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	h.resend.Fail["DELETE delete"] = 1
	if err := h.reconcile(); err == nil {
		t.Fatal("want the delete failure")
	}
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	h.assertOptOutsOn(moveSecond)
}

// A condition that doesn't hold a Resend contact ID, or names the current
// contact, deletes nothing and fails the reconcile.
func TestMove_InvalidConditionDeletesNothing(t *testing.T) {
	for name, message := range map[string]string{
		"not an ID":       "user-2",
		"uppercase ID":    strings.ToUpper(moveOldID),
		"current contact": moveOldID,
	} {
		t.Run(name, func(t *testing.T) {
			h := newMoveHarness(t)
			c := h.contact()
			meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
				Type: ResendContactMoveCondition, Status: metav1.ConditionTrue,
				Reason: ResendContactMovePendingReason, Message: message,
			})
			if err := h.client.Status().Update(context.Background(), c); err != nil {
				t.Fatal(err)
			}
			h.changeAddress(moveSecond)
			err := h.reconcile()
			if err == nil || !strings.Contains(err.Error(), ResendContactMoveCondition) {
				t.Fatalf("got %v, want an error naming the condition", err)
			}
			h.resend.Mu.Lock()
			defer h.resend.Mu.Unlock()
			for _, call := range h.resend.Calls {
				if call == "DELETE delete" {
					t.Fatalf("deleted a contact: %v", h.resend.Calls)
				}
			}
		})
	}
}

// Deleting the Contact while a move is pending deletes both contacts.
func TestMove_FinalizerDeletesPendingContact(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	h.resend.Fail["DELETE delete"] = 1
	if err := h.reconcile(); err == nil {
		t.Fatal("want the delete failure")
	}
	f := &contactFinalizer{Client: h.client, EmailProvider: h.controller.EmailProvider}
	if _, err := f.Finalize(context.Background(), h.contact()); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	h.resend.Mu.Lock()
	defer h.resend.Mu.Unlock()
	if len(h.resend.Contacts) != 0 {
		t.Fatalf("contacts left after deleting the Contact: %+v", h.resend.Contacts)
	}
}

// changeAddressWith changes the address through c, bypassing the
// interceptor, as another client would while a reconcile is under way.
func (h *moveHarness) changeAddressWith(c client.Client, address string) {
	h.t.Helper()
	latest := &notificationv1.Contact{}
	if err := c.Get(context.Background(), h.key, latest); err != nil {
		h.t.Fatal(err)
	}
	latest.Spec.Email = address
	latest.Generation++
	if err := c.Update(context.Background(), latest); err != nil {
		h.t.Fatal(err)
	}
}

// The address changes again while the move is being recorded. The record
// fails on its lock before anything is deleted, and the next reconcile moves
// the person to the newest address.
func TestMove_AddressChangesDuringRecord(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	changed := false
	h.beforeStatus = func(c client.Client, obj *notificationv1.Contact) {
		if !changed && meta.FindStatusCondition(obj.Status.Conditions, ResendContactMoveCondition) != nil {
			changed = true
			h.changeAddressWith(c, moveThird)
		}
	}
	if err := h.reconcile(); err == nil {
		t.Fatal("want the recording write to fail on its lock")
	}
	h.resend.Mu.Lock()
	_, oldKept := h.resend.Contacts[moveOldID]
	h.resend.Mu.Unlock()
	if !oldKept {
		t.Fatal("the old contact was deleted although the move was not recorded")
	}
	h.beforeStatus = nil
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	// The contact made for the second address is left behind, unrecorded,
	// still holding the opt-outs.
	h.resend.Mu.Lock()
	for id, left := range h.resend.Contacts {
		if left.Email == moveSecond {
			if !left.Unsubscribed {
				t.Fatalf("the leftover contact for the second address is subscribed: %+v", left)
			}
			delete(h.resend.Contacts, id)
		}
	}
	h.resend.Mu.Unlock()
	h.assertNewestHandled(moveThird)
}

// The address changes again after the move is recorded and the old contact
// deleted, before the reconcile's last status write. That write must not
// mark the newer address as handled, so the next reconcile moves again.
func TestMove_AddressChangesBeforeFinalWrite(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	changed := false
	h.beforeStatus = func(c client.Client, obj *notificationv1.Contact) {
		if !changed && meta.FindStatusCondition(obj.Status.Conditions, ResendContactMoveCondition) == nil {
			changed = true
			h.changeAddressWith(c, moveThird)
		}
	}
	if err := h.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	h.beforeStatus = nil
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	h.assertNewestHandled(moveThird)
}

// assertNewestHandled checks that the Contact's newest address is the one
// handled and holds the opt-outs.
func (h *moveHarness) assertNewestHandled(address string) {
	h.t.Helper()
	c := h.contact()
	cond := meta.FindStatusCondition(c.Status.Conditions, notificationv1.ContactUpdatedCondition)
	if c.Spec.Email != address || cond == nil || cond.ObservedGeneration != c.Generation {
		h.t.Fatalf("generation %d with address %s is not marked handled: %+v", c.Generation, c.Spec.Email, cond)
	}
	h.assertOptOutsOn(address)
}

// Another writer, such as the Loops provider, sets its condition between
// this reconcile's read and its last status write. The write must not erase
// it: the lock fails the write, and the next reconcile keeps both.
func TestMove_FinalWriteKeepsAnotherWritersCondition(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	written := false
	h.beforeStatus = func(c client.Client, obj *notificationv1.Contact) {
		if written || meta.FindStatusCondition(obj.Status.Conditions, ResendContactMoveCondition) != nil {
			return
		}
		written = true
		latest := &notificationv1.Contact{}
		if err := c.Get(context.Background(), h.key, latest); err != nil {
			t.Fatal(err)
		}
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: LoopsContactReadyCondition, Status: metav1.ConditionTrue, Reason: "LoopsContactCreated",
		})
		if err := c.Status().Update(context.Background(), latest); err != nil {
			t.Fatal(err)
		}
	}
	result, err := h.controller.Reconcile(context.Background(), ctrl.Request{NamespacedName: h.key})
	if err != nil || !result.Requeue {
		t.Fatalf("got %+v, %v; want a requeue after the conflict", result, err)
	}
	h.beforeStatus = nil
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if meta.FindStatusCondition(h.contact().Status.Conditions, LoopsContactReadyCondition) == nil {
		t.Fatal("the other writer's condition was erased")
	}
	h.assertNewestHandled(moveSecond)
}

// The person unsubscribes from mail sent to the old address after their
// choices were copied and before the old contact is deleted: the delete
// failed and is retried, as when the repair hands back an unfinished move.
// The retry carries the opt-out to the new contact before deleting the old.
func TestMove_OptOutAfterCopyIsCarriedBeforeDelete(t *testing.T) {
	for name, optOut := range map[string]func(*resendfake.Contact){
		"global unsubscribe": func(c *resendfake.Contact) { c.Unsubscribed = true },
		"topic":              func(c *resendfake.Contact) { c.Topics[resendfake.TopicNews] = "opt_out" },
	} {
		t.Run(name, func(t *testing.T) {
			h := newMoveHarness(t)
			// Subscribed to everything when the move copies the choices.
			h.resend.Mu.Lock()
			old := h.resend.Contacts[moveOldID]
			old.Unsubscribed = false
			old.Topics = map[string]string{resendfake.TopicNews: "opt_in"}
			h.resend.Mu.Unlock()

			h.changeAddress(moveSecond)
			h.resend.Fail["DELETE delete"] = 1
			if err := h.reconcile(); err == nil {
				t.Fatal("want the delete failure")
			}

			h.resend.Mu.Lock()
			optOut(h.resend.Contacts[moveOldID])
			h.resend.Mu.Unlock()

			if err := h.reconcile(); err != nil {
				t.Fatalf("retry: %v", err)
			}
			c := h.contact()
			h.resend.Mu.Lock()
			defer h.resend.Mu.Unlock()
			if _, left := h.resend.Contacts[moveOldID]; left {
				t.Fatal("the old contact was not deleted")
			}
			got := h.resend.Contacts[c.Status.ProviderID]
			want := &resendfake.Contact{Topics: map[string]string{resendfake.TopicNews: "opt_in"}}
			optOut(want)
			if got == nil || got.Unsubscribed != want.Unsubscribed ||
				got.Topics[resendfake.TopicNews] != want.Topics[resendfake.TopicNews] {
				t.Fatalf("the opt-out was not carried: %+v", got)
			}
			if len(h.resend.Resubscribed) > 0 {
				t.Fatalf("a write subscribed someone: %v", h.resend.Resubscribed)
			}
		})
	}
}

// If the old contact's opt-outs can't be read again, it is not deleted.
func TestMove_CarryFailureKeepsOldContact(t *testing.T) {
	h := newMoveHarness(t)
	h.changeAddress(moveSecond)
	h.resend.Fail["DELETE delete"] = 1
	if err := h.reconcile(); err == nil {
		t.Fatal("want the delete failure")
	}
	h.resend.Fail["GET list-topics"] = 1
	if err := h.reconcile(); err == nil {
		t.Fatal("want the carry failure")
	}
	h.resend.Mu.Lock()
	_, left := h.resend.Contacts[moveOldID]
	h.resend.Mu.Unlock()
	if !left {
		t.Fatal("the old contact was deleted without its opt-outs carried")
	}
	if err := h.reconcile(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	h.assertOptOutsOn(moveSecond)
}

// The person unsubscribes from mail sent to the old address in the seconds
// between the copy and the delete of a single reconcile: the delete carries
// it over.
func TestMove_OptOutBetweenCopyAndDeleteIsCarried(t *testing.T) {
	h := newMoveHarness(t)
	h.resend.Mu.Lock()
	old := h.resend.Contacts[moveOldID]
	old.Unsubscribed = false
	old.Topics = map[string]string{resendfake.TopicNews: "opt_in"}
	h.resend.Mu.Unlock()
	// The record write comes after the copy and before the delete.
	h.beforeStatus = func(_ client.Client, obj *notificationv1.Contact) {
		if meta.FindStatusCondition(obj.Status.Conditions, ResendContactMoveCondition) == nil {
			return
		}
		h.resend.Mu.Lock()
		defer h.resend.Mu.Unlock()
		if c := h.resend.Contacts[moveOldID]; c != nil {
			c.Unsubscribed = true
			c.Topics[resendfake.TopicNews] = "opt_out"
		}
	}
	h.changeAddress(moveSecond)
	if err := h.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	h.assertOptOutsOn(moveSecond)
}
