package lifecycle

import (
	"context"
	"fmt"
	"sort"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ContactSubjectIndex indexes Milo Contacts by the name of the User they
// belong to. RudderStack's userId is that name.
const ContactSubjectIndex = "lifecycle-contact-user"

// ContactSubjectIndexer is the index function for ContactSubjectIndex.
func ContactSubjectIndexer(obj client.Object) []string {
	contact, ok := obj.(*notificationmiloapiscomv1alpha1.Contact)
	if !ok || contact.Spec.SubjectRef == nil || contact.Spec.SubjectRef.Kind != "User" || contact.Spec.SubjectRef.Name == "" {
		return nil
	}
	return []string{contact.Spec.SubjectRef.Name}
}

// TrimContact is a cache transform that keeps only what lookups need. It
// drops managed fields and the Contact's email address and names, so the
// intake's memory holds no personal data beyond the user's name.
func TrimContact(obj any) (any, error) {
	if contact, ok := obj.(*notificationmiloapiscomv1alpha1.Contact); ok {
		contact.ManagedFields = nil
		contact.Spec.Email = ""
		contact.Spec.GivenName = ""
		contact.Spec.FamilyName = ""
	}
	return obj, nil
}

// resendContactID is the Contact's Resend contact ID: its Resend entry in
// status.providers, or the deprecated status.providerID.
func resendContactID(contact *notificationmiloapiscomv1alpha1.Contact) string {
	for _, provider := range contact.Status.Providers {
		if provider.Name == "Resend" && provider.ID != "" {
			return provider.ID
		}
	}
	return contact.Status.ProviderID
}

// MiloContacts finds a person's Resend contact through their Milo Contact,
// read from a cache indexed by ContactSubjectIndex. A User gets a Contact
// only once approved, and the Contact gets a Resend contact ID once the
// Contact controller has created it.
type MiloContacts struct {
	Reader client.Reader
}

// Lookup satisfies ContactLookup. Of several Contacts for one User, the one
// with the first name that has a Resend contact is used, so the choice is
// stable.
func (m *MiloContacts) Lookup(ctx context.Context, userID string) (string, bool, error) {
	if userID == "" {
		return "", false, nil
	}
	contacts := &notificationmiloapiscomv1alpha1.ContactList{}
	if err := m.Reader.List(ctx, contacts, client.MatchingFields{ContactSubjectIndex: userID}); err != nil {
		return "", false, fmt.Errorf("listing contacts: %w", err)
	}
	items := contacts.Items
	sort.Slice(items, func(i, j int) bool {
		if items[i].Namespace != items[j].Namespace {
			return items[i].Namespace < items[j].Namespace
		}
		return items[i].Name < items[j].Name
	})
	for i := range items {
		if id := resendContactID(&items[i]); items[i].DeletionTimestamp.IsZero() && id != "" {
			return id, true, nil
		}
	}
	return "", false, nil
}
