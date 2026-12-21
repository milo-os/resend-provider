package emailprovider

import (
	"context"
	"fmt"
	"sync"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

// MiloUserIDProperty is the Resend contact property that holds the name of
// the Milo User a Contact belongs to. Lifecycle events carry that name and no
// email address, so it is how they find the person's contact.
const MiloUserIDProperty = "milo_user_id"

// ContactProperties returns the custom properties the provider contact for
// contact should carry. A Contact whose subject is not a User has none.
//
// A Resend contact holds one milo_user_id, so if Contacts of two Users shared
// an address, the last one synced would win. Milo gives an address to one
// User's Contact only (reason EmailHeldByAnotherUser), so this doesn't arise
// from Milo's own Contacts; the backfill skips any it finds.
func ContactProperties(contact notificationmiloapiscomv1alpha1.Contact) map[string]string {
	ref := contact.Spec.SubjectRef
	if ref == nil || ref.Kind != "User" || ref.Name == "" {
		return nil
	}
	return map[string]string{MiloUserIDProperty: ref.Name}
}

// contactPropertyDefinitions remembers which property definitions this
// process has made sure exist, so each is checked once rather than on every
// contact write. A failed check is not remembered, so it is retried.
type contactPropertyDefinitions struct {
	mu      sync.Mutex
	ensured map[string]bool
}

func (d *contactPropertyDefinitions) ensure(ctx context.Context, provider EmailProvider, key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ensured[key] {
		return nil
	}
	if err := provider.EnsureContactProperty(ctx, EnsureContactPropertyInput{Key: key}); err != nil {
		return err
	}
	if d.ensured == nil {
		d.ensured = map[string]bool{}
	}
	d.ensured[key] = true
	return nil
}

func (d *contactPropertyDefinitions) forget(key string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.ensured, key)
}

// SetContactProperties sets contact's custom properties on the provider
// contact contactID, creating their definitions first if they are missing.
// The update carries only the properties, so the contact's unsubscribe flag
// and topics are never touched. A Contact with no properties makes no calls.
func (s *Service) SetContactProperties(ctx context.Context, contactID string, contact notificationmiloapiscomv1alpha1.Contact) error {
	properties := ContactProperties(contact)
	if len(properties) == 0 || contactID == "" {
		return nil
	}
	definitions := s.properties
	if definitions == nil {
		// A Service built without NewService checks every time.
		definitions = &contactPropertyDefinitions{}
	}
	for key := range properties {
		if err := definitions.ensure(ctx, s.provider, key); err != nil {
			return fmt.Errorf("failed to ensure contact property %s: %w", key, err)
		}
	}
	if err := s.provider.UpdateContactProperties(ctx, UpdateContactPropertiesInput{
		ContactId:  contactID,
		Properties: properties,
	}); err != nil {
		// The definition may have been deleted since it was checked, so check
		// it again on the next attempt.
		for key := range properties {
			definitions.forget(key)
		}
		return fmt.Errorf("failed to set contact properties: %w", err)
	}
	return nil
}
