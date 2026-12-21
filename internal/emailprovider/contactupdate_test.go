package emailprovider

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"go.miloapis.com/email-provider-resend/internal/emailprovider/resendfake"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	oldContactID      = "00000000-0000-4000-8000-0000000000aa"
	existingContactID = "00000000-0000-4000-8000-0000000000bb"
	oldAddress        = "old-address@example.test"
	newAddress        = "new-address@example.test"
	topicNews         = resendfake.TopicNews
	topicTips         = resendfake.TopicTips
)

type fakeContact = resendfake.Contact

type statefulResend = resendfake.Resend

func newStatefulResend() *statefulResend { return resendfake.New() }

func notFound(w http.ResponseWriter) {
	writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "Contact not found"})
}

// optedOutContact is the person's contact before the change: unsubscribed,
// opted out of news, with a property another system set.
func optedOutContact() *fakeContact {
	return &fakeContact{
		ID: oldContactID, Email: oldAddress, First: "Given", Last: "Family", Unsubscribed: true,
		Properties: map[string]string{MiloUserIDProperty: "user-1", "plan": "pro"},
		Topics:     map[string]string{topicNews: TopicOptOut, topicTips: TopicOptIn},
	}
}

func movedContact() notificationmiloapiscomv1alpha1.Contact {
	c := userContact("user-1", "user-1")
	c.Spec.Email = newAddress
	c.Status.ProviderID = oldContactID
	return c
}

func newStatefulService(t *testing.T, api *statefulResend) *Service {
	t.Helper()
	return NewService(newTestProvider(t, api.ServeHTTP), "from@example.com", "")
}

// assertKeepsChoices checks that the contact for the new address carries the
// old contact's opt-outs and properties, and that nothing subscribed anyone.
func assertKeepsChoices(t *testing.T, api *statefulResend, id string) {
	t.Helper()
	api.Mu.Lock()
	defer api.Mu.Unlock()
	if len(api.Resubscribed) > 0 {
		t.Fatalf("a write subscribed someone who had opted out: %v", api.Resubscribed)
	}
	c := api.Contacts[id]
	if c == nil || !strings.EqualFold(c.Email, newAddress) {
		t.Fatalf("no contact %s for the new address; contacts: %+v", id, api.Contacts)
	}
	if !c.Unsubscribed {
		t.Errorf("new contact is subscribed; the person had unsubscribed")
	}
	if c.Topics[topicNews] != TopicOptOut {
		t.Errorf("new contact news topic = %q, want opt_out", c.Topics[topicNews])
	}
	if c.Topics[topicTips] != TopicOptIn {
		t.Errorf("new contact tips topic = %q, want opt_in", c.Topics[topicTips])
	}
	if c.Properties[MiloUserIDProperty] != "user-1" || c.Properties["plan"] != "pro" {
		t.Errorf("new contact properties = %v, want milo_user_id and plan copied", c.Properties)
	}
}

// everyContactUnsubscribed reports whether every contact the fake holds is
// unsubscribed, which must hold after any failure partway through a move of
// an unsubscribed person.
func everyContactUnsubscribed(api *statefulResend) bool {
	api.Mu.Lock()
	defer api.Mu.Unlock()
	for _, c := range api.Contacts {
		if !c.Unsubscribed || c.Topics[topicNews] != TopicOptOut {
			return false
		}
	}
	return len(api.Contacts) > 0
}

func TestUpdateContact_AddressChangeKeepsChoices(t *testing.T) {
	api := newStatefulResend()
	api.Add(optedOutContact())
	svc := newStatefulService(t, api)

	out, err := updateAndDelete(svc, context.Background(), movedContact(), true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	assertKeepsChoices(t, api, out.ContactId)
	if _, ok := api.Contacts[oldContactID]; ok {
		t.Fatal("old contact was not deleted")
	}
	// The old contact is deleted last.
	if last := api.Calls[len(api.Calls)-1]; last != "DELETE delete" {
		t.Fatalf("last call = %q, want the delete; calls: %v", last, api.Calls)
	}
}

// Another Contact still uses the old Resend contact: the choices are copied
// and the old contact is kept.
func TestUpdateContact_AddressChangeKeepsSharedOldContact(t *testing.T) {
	api := newStatefulResend()
	api.Add(optedOutContact())
	svc := newStatefulService(t, api)

	out, err := updateAndDelete(svc, context.Background(), movedContact(), false)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	assertKeepsChoices(t, api, out.ContactId)
	if _, ok := api.Contacts[oldContactID]; !ok {
		t.Fatal("old contact was deleted although another Contact uses it")
	}
}

// Each step can fail. After any failure, every contact the person has is
// still unsubscribed, and the retry finishes the move with the choices kept.
func TestUpdateContact_FailureAtEachStepIsSafeAndRetryable(t *testing.T) {
	for _, step := range []string{
		"GET get", "GET list-topics", "POST create", "DELETE delete",
	} {
		t.Run(step, func(t *testing.T) {
			api := newStatefulResend()
			api.Add(optedOutContact())
			api.Fail[step] = 1
			svc := newStatefulService(t, api)
			ctx := context.Background()

			if _, err := updateAndDelete(svc, ctx, movedContact(), true); err == nil {
				t.Fatalf("want an error when %s fails", step)
			}
			if !everyContactUnsubscribed(api) {
				t.Fatalf("after %s failed, a contact is subscribed: %+v", step, api.Contacts)
			}
			if _, ok := api.Contacts[oldContactID]; !ok {
				t.Fatalf("old contact was deleted although %s failed", step)
			}

			// The reconcile retries with the Contact still pointing at the
			// old contact.
			out, err := updateAndDelete(svc, ctx, movedContact(), true)
			if err != nil {
				t.Fatalf("retry: %v", err)
			}
			assertKeepsChoices(t, api, out.ContactId)
			if _, ok := api.Contacts[oldContactID]; ok {
				t.Fatal("old contact was not deleted on retry")
			}
			if len(api.Contacts) != 1 {
				t.Fatalf("want one contact after the retry, got %+v", api.Contacts)
			}
		})
	}
}

// A crash after the old contact is deleted but before the Contact records the
// new ID: the retry finds the old contact gone and the new one already
// holding the choices.
func TestUpdateContact_RetryAfterOldDeletedKeepsChoices(t *testing.T) {
	api := newStatefulResend()
	api.Add(optedOutContact())
	svc := newStatefulService(t, api)
	ctx := context.Background()

	first, err := updateAndDelete(svc, ctx, movedContact(), true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	// The status write is lost, so the Contact still names the old contact.
	second, err := updateAndDelete(svc, ctx, movedContact(), true)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if second.ContactId != first.ContactId {
		t.Fatalf("retry returned %s, want %s", second.ContactId, first.ContactId)
	}
	assertKeepsChoices(t, api, second.ContactId)
}

// The new address already has a subscribed contact. The person's opt-outs
// are added to it, and its own opt-outs are never undone.
func TestUpdateContact_ExistingContactForNewAddressGetsOptOuts(t *testing.T) {
	api := newStatefulResend()
	api.Add(optedOutContact())
	api.Add(&fakeContact{ID: existingContactID, Email: newAddress,
		Topics: map[string]string{topicNews: TopicOptIn, topicTips: TopicOptIn}})
	svc := newStatefulService(t, api)

	out, err := updateAndDelete(svc, context.Background(), movedContact(), true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	if out.ContactId != existingContactID {
		t.Fatalf("ContactId = %s, want contact-existing", out.ContactId)
	}
	assertKeepsChoices(t, api, out.ContactId)
}

func TestUpdateContact_ExistingContactKeepsItsOwnOptOuts(t *testing.T) {
	api := newStatefulResend()
	old := optedOutContact()
	old.Unsubscribed = false
	old.Topics = map[string]string{topicNews: TopicOptIn, topicTips: TopicOptIn}
	api.Add(old)
	api.Add(&fakeContact{ID: existingContactID, Email: newAddress, Unsubscribed: true,
		Topics: map[string]string{topicNews: TopicOptOut, topicTips: TopicOptIn}})
	svc := newStatefulService(t, api)

	if _, err := updateAndDelete(svc, context.Background(), movedContact(), true); err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	c := api.Contacts[existingContactID]
	if !c.Unsubscribed || c.Topics[topicNews] != TopicOptOut || len(api.Resubscribed) > 0 {
		t.Fatalf("existing contact was subscribed: %+v, writes %v", c, api.Resubscribed)
	}
}

// Writes to an existing contact for the new address can fail too; the old
// contact stays until they succeed.
func TestUpdateContact_ExistingContactWriteFailureKeepsOldContact(t *testing.T) {
	for _, tc := range []struct {
		step string
		nth  int
	}{
		// The first topic list reads the old contact, the second the
		// existing one.
		{"GET list-topics", 2},
		{"PATCH update-topics", 1},
		{"PATCH update", 1},
	} {
		t.Run(tc.step, func(t *testing.T) {
			api := newStatefulResend()
			api.Add(optedOutContact())
			api.Add(&fakeContact{ID: existingContactID, Email: newAddress})
			api.FailNth[tc.step] = tc.nth
			svc := newStatefulService(t, api)
			ctx := context.Background()

			if _, err := updateAndDelete(svc, ctx, movedContact(), true); err == nil {
				t.Fatalf("want an error when %s fails", tc.step)
			}
			if _, ok := api.Contacts[oldContactID]; !ok {
				t.Fatalf("old contact was deleted although %s failed", tc.step)
			}
			out, err := updateAndDelete(svc, ctx, movedContact(), true)
			if err != nil {
				t.Fatalf("retry: %v", err)
			}
			assertKeepsChoices(t, api, out.ContactId)
		})
	}
}

// The address is unchanged, such as for a name change: the contact is
// updated in place, keeping everything, and nothing is created or deleted.
func TestUpdateContact_SameAddressUpdatesInPlace(t *testing.T) {
	api := newStatefulResend()
	api.Add(optedOutContact())
	svc := newStatefulService(t, api)

	contact := movedContact()
	contact.Spec.Email = strings.ToUpper(oldAddress)
	contact.Spec.GivenName = "Renamed"
	out, err := updateAndDelete(svc, context.Background(), contact, true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	if out.ContactId != oldContactID {
		t.Fatalf("ContactId = %s, want contact-old", out.ContactId)
	}
	c := api.Contacts[oldContactID]
	if c == nil || c.First != "Renamed" || !c.Unsubscribed || c.Topics[topicNews] != TopicOptOut {
		t.Fatalf("contact not updated in place with choices kept: %+v", c)
	}
	for _, call := range api.Calls {
		if call == "POST create" || call == "DELETE delete" || call == "PATCH update-topics" {
			t.Fatalf("same-address update made a %s call: %v", call, api.Calls)
		}
	}
}

func TestUpdateContact_UnreadableOldContactChangesNothing(t *testing.T) {
	api := newStatefulResend()
	api.Add(optedOutContact())
	api.Fail["GET get"] = 1
	svc := newStatefulService(t, api)

	_, err := updateAndDelete(svc, context.Background(), movedContact(), true)
	if err == nil || apierrors.IsNotFound(err) {
		t.Fatalf("want a non-NotFound error, got %v", err)
	}
	if len(api.Contacts) != 1 {
		t.Fatalf("contacts changed after a failed read: %+v", api.Contacts)
	}
}

// updateAndDelete does what the Contact controller does, without the status
// write in between: it updates the contact and, when the address moved and
// deleteOld is true, deletes the contact the choices came from.
func updateAndDelete(
	svc *Service, ctx context.Context, contact notificationmiloapiscomv1alpha1.Contact, deleteOld bool,
) (CreateContactOutput, error) {
	update, err := svc.UpdateContact(ctx, contact, "")
	if err != nil {
		return CreateContactOutput{}, err
	}
	if deleteOld && update.MovedFrom != "" {
		if err := svc.DeleteContactByID(ctx, update.MovedFrom); err != nil {
			return CreateContactOutput{}, err
		}
	}
	return CreateContactOutput{ContactId: update.ContactID}, nil
}
