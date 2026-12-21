package emailprovider

import (
	"context"
	"fmt"
	"maps"
	"strings"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"k8s.io/apimachinery/pkg/api/errors"
)

// UpdateContactIdempotent brings the provider contact in line with a changed
// Contact and returns the ID of the provider contact the Contact should now
// point to. The caller passes deleteOld=false when another Contact still uses
// the old provider contact.
//
// When the address is unchanged, the contact is updated in place. A name
// cleared on the Contact stays set in Resend, because the SDK leaves empty
// names out of the request.
//
// Resend can't change a contact's address, so for a new address the person's
// choices move to a contact for that address, in this order:
//
//  1. Read the old contact's unsubscribe flag, topic subscriptions and
//     properties.
//  2. Create the new contact with all of them in one request. If a contact
//     with the new address already exists, unsubscribe it if the old one was,
//     opt it out of every topic the old one opted out of, and copy the
//     properties. Nothing on it is ever subscribed or opted in.
//  3. Delete the old contact.
//
// The old contact is deleted only after the new one holds every opt-out, so a
// failure or crash at any step leaves at least one contact with them, and the
// Contact keeps pointing at the old one until the update succeeds. Running it
// again repeats only what is left: a new contact from an earlier attempt is
// found by address and its opt-outs are already set, and an old contact
// already deleted is treated as moved.
func (s *Service) UpdateContactIdempotent(
	ctx context.Context, contact notificationmiloapiscomv1alpha1.Contact, deleteOld bool,
) (CreateContactOutput, error) {
	oldID := contact.Status.ProviderID
	if oldID == "" {
		return s.CreateContactIdempotent(ctx, contact)
	}

	old, err := s.provider.GetContact(ctx, GetContactInput{ID: oldID})
	if errors.IsNotFound(err) {
		// An earlier attempt already deleted the old contact, after the new
		// one had its choices, or the contact was deleted in Resend. Either
		// way there is nothing left to copy.
		return s.CreateContactIdempotent(ctx, contact)
	}
	if err != nil {
		return CreateContactOutput{}, fmt.Errorf("failed to read contact before update: %w", err)
	}

	if strings.EqualFold(old.Email, contact.Spec.Email) {
		return s.updateContactInPlace(ctx, oldID, contact)
	}

	out, err := s.copyContact(ctx, oldID, old, contact)
	if err != nil {
		return CreateContactOutput{}, err
	}

	if deleteOld {
		deleted, err := s.provider.DeleteContact(ctx, DeleteContactInput{ContactId: oldID})
		if err != nil && !errors.IsNotFound(err) {
			return CreateContactOutput{}, fmt.Errorf("failed to delete old contact after copying it: %w", err)
		}
		if err == nil && !deleted.Deleted {
			return CreateContactOutput{}, fmt.Errorf("failed to delete old contact after copying it")
		}
	}
	return out, nil
}

// updateContactInPlace updates the name and properties of the contact the
// Contact already points to. It never sends the unsubscribe flag or topics.
func (s *Service) updateContactInPlace(
	ctx context.Context, contactID string, contact notificationmiloapiscomv1alpha1.Contact,
) (CreateContactOutput, error) {
	properties := ContactProperties(contact)
	if err := s.ensureDefinitions(ctx, properties); err != nil {
		return CreateContactOutput{}, err
	}
	if err := s.provider.UpdateContact(ctx, UpdateContactInput{
		ContactId:  contactID,
		GivenName:  contact.Spec.GivenName,
		FamilyName: contact.Spec.FamilyName,
		Properties: properties,
	}); err != nil {
		s.forgetDefinitions(properties)
		return CreateContactOutput{}, fmt.Errorf("failed to update contact: %w", err)
	}
	return CreateContactOutput{ContactId: contactID}, nil
}

// copyContact gives the contact for the Contact's new address the old
// contact's unsubscribe flag, topic subscriptions and properties.
func (s *Service) copyContact(
	ctx context.Context, oldID string, old GetContactOutput, contact notificationmiloapiscomv1alpha1.Contact,
) (CreateContactOutput, error) {
	topics, err := s.provider.ListContactTopics(ctx, ListContactTopicsInput{ContactId: oldID})
	if err != nil {
		return CreateContactOutput{}, fmt.Errorf("failed to read topics before update: %w", err)
	}
	properties := map[string]string{}
	maps.Copy(properties, old.Properties)
	ours := ContactProperties(contact)
	maps.Copy(properties, ours)
	// The old contact's properties already have definitions; ours may not.
	if err := s.ensureDefinitions(ctx, ours); err != nil {
		return CreateContactOutput{}, err
	}

	out, err := s.provider.CreateContact(ctx, CreateContactInput{
		Email:        contact.Spec.Email,
		GivenName:    contact.Spec.GivenName,
		FamilyName:   contact.Spec.FamilyName,
		Unsubscribed: old.Unsubscribed,
		Topics:       topics,
		Properties:   properties,
	})
	if err != nil {
		return CreateContactOutput{}, fmt.Errorf("failed to create contact for new address: %w", err)
	}
	if !out.Existing {
		return out, nil
	}

	// The new address already had a contact, perhaps from an earlier attempt,
	// so the create applied nothing. Carry over the opt-outs without
	// subscribing it to anything.
	current, err := s.provider.ListContactTopics(ctx, ListContactTopicsInput{ContactId: out.ContactId})
	if err != nil {
		return CreateContactOutput{}, fmt.Errorf("failed to read topics of existing contact: %w", err)
	}
	if optOuts := missingOptOuts(topics, current); len(optOuts) > 0 {
		if err := s.provider.UpdateContactTopics(ctx, UpdateContactTopicsInput{
			ContactId: out.ContactId, Topics: optOuts,
		}); err != nil {
			return CreateContactOutput{}, fmt.Errorf("failed to copy topic opt-outs: %w", err)
		}
	}
	if err := s.provider.UpdateContact(ctx, UpdateContactInput{
		ContactId:   out.ContactId,
		GivenName:   contact.Spec.GivenName,
		FamilyName:  contact.Spec.FamilyName,
		Unsubscribe: old.Unsubscribed,
		Properties:  properties,
	}); err != nil {
		s.forgetDefinitions(ours)
		return CreateContactOutput{}, fmt.Errorf("failed to copy contact choices: %w", err)
	}
	return out, nil
}

// missingOptOuts returns an opt-out for every topic the old contact opted out
// of that the new contact hasn't.
func missingOptOuts(old, current []TopicSubscription) []TopicSubscription {
	currentByID := make(map[string]string, len(current))
	for _, topic := range current {
		currentByID[topic.ID] = topic.Subscription
	}
	var optOuts []TopicSubscription
	for _, topic := range old {
		if topic.Subscription == TopicOptOut && currentByID[topic.ID] != TopicOptOut {
			optOuts = append(optOuts, TopicSubscription{ID: topic.ID, Subscription: TopicOptOut})
		}
	}
	return optOuts
}
