package lifecycle

import (
	"context"
	"testing"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func milocontact(name, kind, subject, providerID string) client.Object {
	return &notificationmiloapiscomv1alpha1.Contact{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "milo-system"},
		Spec: notificationmiloapiscomv1alpha1.ContactSpec{
			Email:      name + "@example.test",
			SubjectRef: &notificationmiloapiscomv1alpha1.SubjectReference{Kind: kind, Name: subject},
		},
		Status: notificationmiloapiscomv1alpha1.ContactStatus{ProviderID: providerID},
	}
}

func TestMiloContactsLookup(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&notificationmiloapiscomv1alpha1.Contact{}, ContactSubjectIndex, ContactSubjectIndexer).
		WithObjects(
			milocontact("user-approved", "User", "approved", "resend-1"),
			milocontact("user-pending", "User", "pending", ""),
			milocontact("group-approved", "Group", "approved", "resend-group"),
			milocontact("user-b-two", "User", "two", "resend-b"),
			milocontact("user-a-two", "User", "two", "resend-a"),
		).Build()
	lookup := &MiloContacts{Reader: reader}

	for userID, want := range map[string]struct {
		id    string
		found bool
	}{
		"approved": {"resend-1", true},
		"pending":  {"", false}, // Contact without a Resend contact yet
		"unknown":  {"", false}, // no Contact: not approved
		"two":      {"resend-a", true},
		"":         {"", false},
	} {
		id, found, err := lookup.Lookup(context.Background(), userID)
		if err != nil || id != want.id || found != want.found {
			t.Errorf("Lookup(%q) = %q, %v, %v; want %q, %v", userID, id, found, err, want.id, want.found)
		}
	}
}

// The Resend entry in status.providers wins over the deprecated providerID.
func TestMiloContactsLookupPrefersProviders(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	contact := milocontact("user-new", "User", "new", "resend-deprecated").(*notificationmiloapiscomv1alpha1.Contact)
	contact.Status.Providers = []notificationmiloapiscomv1alpha1.ContactProviderStatus{
		{Name: "Loops", ID: "loops-1"}, {Name: "Resend", ID: "resend-current"},
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&notificationmiloapiscomv1alpha1.Contact{}, ContactSubjectIndex, ContactSubjectIndexer).
		WithObjects(contact).Build()
	id, found, err := (&MiloContacts{Reader: reader}).Lookup(context.Background(), "new")
	if err != nil || !found || id != "resend-current" {
		t.Fatalf("got %q, %v, %v", id, found, err)
	}
}

// The cache keeps no email address or names.
func TestTrimContact(t *testing.T) {
	contact := milocontact("user-a", "User", "a", "resend-a").(*notificationmiloapiscomv1alpha1.Contact)
	contact.Spec.GivenName, contact.Spec.FamilyName = "Given", "Family"
	contact.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "m"}}
	out, err := TrimContact(contact)
	trimmed := out.(*notificationmiloapiscomv1alpha1.Contact)
	if err != nil || trimmed.Spec.Email != "" || trimmed.Spec.GivenName != "" || trimmed.Spec.FamilyName != "" ||
		trimmed.ManagedFields != nil || trimmed.Spec.SubjectRef.Name != "a" || trimmed.Status.ProviderID != "resend-a" {
		t.Fatalf("unexpected trimmed contact %+v", trimmed)
	}
}
