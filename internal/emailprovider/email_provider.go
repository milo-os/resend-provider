package emailprovider

import (
	"context"
	"time"

	rtime "go.miloapis.com/email-provider-resend/internal/resend"
)

// SendEmailInput contains all the data required to send an email regardless of the underlying provider.
type SendEmailInput struct {
	From           string
	ReplyTo        string
	IdempotencyKey string
	To             []string
	Cc             []string
	Bcc            []string
	Subject        string
	HtmlBody       string
	TextBody       string
	// Tags are attached to the email and echoed back in webhook events.
	Tags []rtime.Tag
	// Template, when set, asks the provider to render a template it hosts.
	// Subject, HtmlBody and TextBody are then left empty and the provider
	// uses the hosted template's own.
	Template *SendEmailTemplate
}

// SendEmailTemplate names a provider-hosted template and the values for its variables.
type SendEmailTemplate struct {
	// ID is the provider's template ID or alias.
	ID string
	// Variables maps each variable name to its value.
	Variables map[string]string
}

// GetTemplateInput identifies a provider-hosted template.
type GetTemplateInput struct {
	// ID is the provider's template ID or alias.
	ID string
}

// GetTemplateOutput describes a provider-hosted template.
type GetTemplateOutput struct {
	ID        string
	Alias     string
	Published bool
	// Subject, HtmlBody and TextBody are the template's content, with its
	// variable placeholders still in them.
	Subject   string
	HtmlBody  string
	TextBody  string
	Variables []TemplateVariable
}

// TemplateVariable is a variable that a provider-hosted template declares.
type TemplateVariable struct {
	Key string
	// Type is the provider's type for the variable, such as "string" or "number".
	Type string
	// HasFallback reports whether the provider renders a fallback value when
	// the email leaves the variable out.
	HasFallback bool
	// Fallback is the value the provider renders when the email leaves the
	// variable out. It is set only when HasFallback is.
	Fallback string
}

// SendEmailOutput contains the output of the email provider
type SendEmailOutput struct {
	DeliveryID string
}

// CreateContactGroupInput contains the input of the email provider
type CreateContactGroupInput struct {
	DisplayName string
}

// CreateContactGroupOutput contains the output of the email provider
type CreateContactGroupOutput struct {
	ContactGroupID string
}

// GetContactGroupInput contains the input of the email provider
type GetContactGroupInput struct {
	ContactGroupID string
}

// GetContactGroupOutput contains the output of the email provider
type GetContactGroupOutput struct {
	ContactGroupID string
	DisplayName    string
	CreatedAt      time.Time
}

// DeleteContactGroupInput contains the input of the email provider
type DeleteContactGroupInput struct {
	ContactGroupID string
}

// DeleteContactGroupOutput contains the output of the email provider
type DeleteContactGroupOutput struct {
	ContactGroupID string
	Deleted        bool
}

// ListContactGroupsOutput contains the output of the email provider
type ListContactGroupsOutput struct {
	ContactGroups []GetContactGroupOutput
}

// CreateContactGroupMembershipInput contains the input of the email provider
type CreateContactGroupMembershipInput struct {
	ContactId      string
	ContactGroupId string
}

// CreateContactGroupMembershipOutput contains the output of the email provider
type CreateContactGroupMembershipOutput struct {
	ContactGroupMembershipID string
}

// DeleteContactGroupMembershipInput contains the input of the email provider
type DeleteContactGroupMembershipInput struct {
	ContactId      string
	ContactGroupId string
}

// DeleteContactGroupMembershipOutput contains the output of the email provider
type DeleteContactGroupMembershipOutput struct {
	ContactGroupMembershipID string
	Deleted                  bool
}

// CreateContactInput contains the input of the email provider
type CreateContactInput struct {
	Email      string
	GivenName  string
	FamilyName string
	// Unsubscribed, Topics and Properties are set only when a contact's
	// choices are copied to a new address. Unsubscribed is sent only when
	// true, so a create never subscribes anyone.
	Unsubscribed bool
	Topics       []TopicSubscription
	Properties   map[string]string
}

// CreateContactOutput contains the output of the email provider
type CreateContactOutput struct {
	ContactId string
	// Existing reports that a contact with the address already existed, so
	// nothing was created and the input's Unsubscribed, Topics and
	// Properties were not applied.
	Existing bool
}

// TopicSubscription is a contact's choice for one topic.
type TopicSubscription struct {
	ID string
	// Subscription is TopicOptIn or TopicOptOut.
	Subscription string
}

// Topic subscription values.
const (
	TopicOptIn  = "opt_in"
	TopicOptOut = "opt_out"
)

// GetContactInput identifies a provider contact by ID or email address.
type GetContactInput struct {
	ID string
}

// GetContactOutput describes a provider contact.
type GetContactOutput struct {
	ContactId    string
	Email        string
	GivenName    string
	FamilyName   string
	Unsubscribed bool
	Properties   map[string]string
}

// ListContactTopicsInput identifies the contact whose topics are listed.
type ListContactTopicsInput struct {
	ContactId string
}

// UpdateContactTopicsInput sets the given topics' subscriptions on a contact.
// Topics it leaves out are unchanged.
type UpdateContactTopicsInput struct {
	ContactId string
	Topics    []TopicSubscription
}

// UpdateContactInput changes a contact's name and properties, and can
// unsubscribe it. It can't subscribe a contact: there is no way to send
// unsubscribed=false through it.
type UpdateContactInput struct {
	ContactId   string
	GivenName   string
	FamilyName  string
	Unsubscribe bool
	Properties  map[string]string
}

// DeleteContactInput contains the input of the email provider
type DeleteContactInput struct {
	ContactId string
}

// DeleteContactOutput contains the output of the email provider
type DeleteContactOutput struct {
	Deleted bool
}

// EnsureContactPropertyInput names a contact property definition that must
// exist on the email provider.
type EnsureContactPropertyInput struct {
	Key string
}

// UpdateContactPropertiesInput sets custom properties on a contact. Only the
// given properties change; the contact's email, name, unsubscribe flag and
// topics are left as they are.
type UpdateContactPropertiesInput struct {
	ContactId  string
	Properties map[string]string
}

// EmailProvider defines the contract every e-mail provider (Resend, SES, Mailgun, …) must fulfil.
type EmailProvider interface {
	SendEmail(ctx context.Context, input SendEmailInput) (SendEmailOutput, error)
	CreateContactGroup(ctx context.Context, input CreateContactGroupInput) (CreateContactGroupOutput, error)
	GetContactGroup(ctx context.Context, input GetContactGroupInput) (GetContactGroupOutput, error)
	DeleteContactGroup(ctx context.Context, input DeleteContactGroupInput) (DeleteContactGroupOutput, error)
	ListContactGroups(ctx context.Context) (ListContactGroupsOutput, error)
	CreateContactGroupMembership(ctx context.Context, input CreateContactGroupMembershipInput) (CreateContactGroupMembershipOutput, error)
	DeleteContactGroupMembership(ctx context.Context, input DeleteContactGroupMembershipInput) (DeleteContactGroupMembershipOutput, error)
	CreateContact(ctx context.Context, input CreateContactInput) (CreateContactOutput, error)
	DeleteContact(ctx context.Context, input DeleteContactInput) (DeleteContactOutput, error)
	// EnsureContactProperty creates a string contact property definition
	// unless one with that key already exists. It never changes or deletes an
	// existing definition.
	EnsureContactProperty(ctx context.Context, input EnsureContactPropertyInput) error
	// UpdateContactProperties sets only the given properties on a contact.
	UpdateContactProperties(ctx context.Context, input UpdateContactPropertiesInput) error
	// GetContact returns a contact. It returns a NotFound error when the
	// provider has no such contact.
	GetContact(ctx context.Context, input GetContactInput) (GetContactOutput, error)
	// ListContactTopics returns every topic's subscription for a contact.
	ListContactTopics(ctx context.Context, input ListContactTopicsInput) ([]TopicSubscription, error)
	// UpdateContactTopics sets the given topics' subscriptions on a contact.
	UpdateContactTopics(ctx context.Context, input UpdateContactTopicsInput) error
	// UpdateContact changes a contact's name and properties, and can
	// unsubscribe it, but never subscribe it.
	UpdateContact(ctx context.Context, input UpdateContactInput) error
	// GetTemplate returns a provider-hosted template. It returns a NotFound
	// error when the provider has no template with that ID or alias.
	GetTemplate(ctx context.Context, input GetTemplateInput) (GetTemplateOutput, error)
}
