package resend

import (
	"encoding/json"
	"fmt"
)

// Event types that Milo's API has no field to record yet. The webhook
// acknowledges them so Resend doesn't retry them, and logs what they carry
// apart from the contact's address.
const (
	// ContactTopicsUpdated reports that a contact opted in to or out of topics.
	ContactTopicsUpdated = "contact.topics.updated"
	// SuppressionAdded reports that an address was added to the account's
	// suppression list.
	SuppressionAdded = "suppression.added"
)

// TopicSubscription is one topic whose subscription changed in a
// contact.topics.updated event.
type TopicSubscription struct {
	ID string `json:"id"`
	// Subscription is opt_in or opt_out.
	Subscription string `json:"subscription"`
}

// ContactTopicsData is the data block of a contact.topics.updated event. It
// identifies the contact by address only.
type ContactTopicsData struct {
	Email  string              `json:"email"`
	Topics []TopicSubscription `json:"topics"`
}

// SuppressionData is the data block of a suppression.added event.
type SuppressionData struct {
	ID    string `json:"id"`
	Email string `json:"email"`
	// Origin is bounce, complaint or manual.
	Origin string `json:"origin"`
	// SourceID is the ID of the email that caused the suppression. It is empty
	// for manual suppressions.
	SourceID  string     `json:"source_id"`
	CreatedAt ResendTime `json:"created_at"`
}

// ParseEventType returns the type of a Resend webhook payload.
func ParseEventType(body []byte) (string, error) {
	var env struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return "", fmt.Errorf("failed to unmarshal event envelope: %w", err)
	}
	return env.Type, nil
}

// ParseContactTopicsEvent decodes the data block of a contact.topics.updated
// payload.
func ParseContactTopicsEvent(body []byte) (*ContactTopicsData, error) {
	var env struct {
		Data ContactTopicsData `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("failed to unmarshal %s event: %w", ContactTopicsUpdated, err)
	}
	return &env.Data, nil
}

// ParseSuppressionEvent decodes the data block of a suppression.added payload.
func ParseSuppressionEvent(body []byte) (*SuppressionData, error) {
	var env struct {
		Data SuppressionData `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("failed to unmarshal %s event: %w", SuppressionAdded, err)
	}
	return &env.Data, nil
}
