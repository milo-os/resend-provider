package emailprovider

import (
	"context"
	"fmt"
	"maps"
	"strings"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	"k8s.io/apimachinery/pkg/api/errors"
)

// ContactUpdate is the result of UpdateContact.
type ContactUpdate struct {
	// ContactID is the provider contact the Contact should now point to.
	ContactID string
	// MovedFrom is the provider contact the person's choices were copied
	// from, when the address changed. The caller deletes it once the Contact
	// points to ContactID. It is empty when nothing moved.
	MovedFrom string
}

// UpdateContact brings the provider contact in line with a changed Contact.
// It never deletes a contact: the caller records the new contact on the
// Contact first and then deletes ContactUpdate.MovedFrom, so a failure at
// any point leaves the person's opt-outs on a contact the Contact can still
// reach.
//
// pendingSource is a contact a move from an earlier reconcile left for
// deletion. It is the source of the person's choices if the contact the
// Contact points to is gone from Resend. Pass "" when there is none.
//
// When the address is unchanged, the contact is updated in place. A name
// cleared on the Contact stays set in Resend, because the SDK leaves empty
// names out of the request.
//
// Resend can't change a contact's address, so for a new address the person's
// choices are copied:
//
//  1. Read the source contact's unsubscribe flag, topic subscriptions and
//     properties.
//  2. Create the new contact with all of them in one request. If a contact
//     with the new address already exists, unsubscribe it if the source was,
//     opt it out of every topic the source opted out of, and copy the
//     properties. Nothing on it is ever subscribed or opted in.
//
// Running it again repeats only what is left: a new contact from an earlier
// attempt is found by address and its opt-outs are already set.
func (s *Service) UpdateContact(
	ctx context.Context, contact notificationmiloapiscomv1alpha1.Contact, pendingSource string,
) (ContactUpdate, error) {
	sourceID, source, found, err := s.findSource(ctx, contact.Status.ProviderID, pendingSource)
	if err != nil {
		return ContactUpdate{}, err
	}
	if !found {
		// Neither contact is left, so there is nothing to copy.
		out, err := s.CreateContactIdempotent(ctx, contact)
		return ContactUpdate{ContactID: out.ContactId}, err
	}

	if strings.EqualFold(source.Email, contact.Spec.Email) {
		out, err := s.updateContactInPlace(ctx, sourceID, contact)
		return ContactUpdate{ContactID: out.ContactId}, err
	}

	out, err := s.copyContact(ctx, sourceID, source, contact)
	if err != nil {
		return ContactUpdate{}, err
	}
	return ContactUpdate{ContactID: out.ContactId, MovedFrom: sourceID}, nil
}

// findSource reads the contact the Contact points to, or pendingSource when
// that one is gone.
func (s *Service) findSource(
	ctx context.Context, currentID, pendingSource string,
) (string, GetContactOutput, bool, error) {
	for _, id := range []string{currentID, pendingSource} {
		if id == "" {
			continue
		}
		contact, err := s.provider.GetContact(ctx, GetContactInput{ID: id})
		if errors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return "", GetContactOutput{}, false, fmt.Errorf("failed to read contact before update: %w", err)
		}
		return id, contact, true, nil
	}
	return "", GetContactOutput{}, false, nil
}

// DeleteContactByID deletes a provider contact. A contact already gone
// counts as deleted.
func (s *Service) DeleteContactByID(ctx context.Context, contactID string) error {
	deleted, err := s.provider.DeleteContact(ctx, DeleteContactInput{ContactId: contactID})
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("failed to delete contact: %w", err)
	}
	if err == nil && !deleted.Deleted {
		return fmt.Errorf("failed to delete contact")
	}
	return nil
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

// CarryOptOuts gives the contact intoID every opt-out the contact fromID has
// that it lacks: the unsubscribe flag and each topic opt-out. It never
// subscribes or opts in. Call it just before deleting fromID: the person may
// have unsubscribed from mail sent to the old address after their choices
// were copied, and that would otherwise be lost with the old contact. A
// fromID already gone from Resend has nothing to carry.
//
// It can't tell a new opt-out from one already copied, so every opt-out
// still on fromID wins: someone who opted back in on intoID after the copy
// is opted out again if fromID is deleted only later, as when a failed
// delete is retried.
func (s *Service) CarryOptOuts(ctx context.Context, fromID, intoID string) error {
	from, err := s.provider.GetContact(ctx, GetContactInput{ID: fromID})
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read the old contact's opt-outs: %w", err)
	}
	fromTopics, err := s.provider.ListContactTopics(ctx, ListContactTopicsInput{ContactId: fromID})
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read the old contact's topics: %w", err)
	}
	if hasOptOut(fromTopics) {
		intoTopics, err := s.provider.ListContactTopics(ctx, ListContactTopicsInput{ContactId: intoID})
		if err != nil {
			return fmt.Errorf("failed to read the new contact's topics: %w", err)
		}
		if optOuts := missingOptOuts(fromTopics, intoTopics); len(optOuts) > 0 {
			if err := s.provider.UpdateContactTopics(ctx, UpdateContactTopicsInput{
				ContactId: intoID, Topics: optOuts,
			}); err != nil {
				return fmt.Errorf("failed to carry topic opt-outs: %w", err)
			}
		}
	}
	if from.Unsubscribed {
		if err := s.provider.UpdateContact(ctx, UpdateContactInput{ContactId: intoID, Unsubscribe: true}); err != nil {
			return fmt.Errorf("failed to carry the unsubscribe: %w", err)
		}
	}
	return nil
}

func hasOptOut(topics []TopicSubscription) bool {
	for _, topic := range topics {
		if topic.Subscription == TopicOptOut {
			return true
		}
	}
	return false
}
