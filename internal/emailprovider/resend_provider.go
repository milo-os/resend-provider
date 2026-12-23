package emailprovider

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/resend/resend-go/v3"
	rtime "go.miloapis.com/email-provider-resend/internal/resend"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ResendEmailProvider is an implementation of EmailProvider that delivers e-mails
// using Resend (https://resend.com/).
type ResendEmailProvider struct {
	client *resend.Client
}

// contactGroupsPageSize is how many segments each list request asks for.
const contactGroupsPageSize = 100

// NewResendEmailProvider instantiates the provider from the given API key.
func NewResendEmailProvider(apiKey string) *ResendEmailProvider {
	return newResendEmailProvider(apiKey, nil)
}

// NewResendEmailProviderWithBaseURL is NewResendEmailProvider talking to the
// Resend API at baseURL, such as a test server. It keeps the transport that
// reports Resend 404s as NotFound.
func NewResendEmailProviderWithBaseURL(apiKey string, baseURL *url.URL) *ResendEmailProvider {
	return newResendEmailProvider(apiKey, baseURL)
}

// newResendEmailProvider is NewResendEmailProvider with the API base URL
// overridable for tests. A nil baseURL keeps the SDK's default.
func newResendEmailProvider(apiKey string, baseURL *url.URL) *ResendEmailProvider {
	httpClient := &http.Client{
		Timeout:   time.Minute,
		Transport: notFoundTransport{base: http.DefaultTransport},
	}
	client := resend.NewCustomClient(httpClient, apiKey)
	if baseURL != nil {
		client.BaseURL = baseURL
	}
	return &ResendEmailProvider{client: client}
}

// SendEmail satisfies the EmailProvider interface. It returns the resend delivery id of the email,
// or a RecipientRefusedError if Resend refused the recipient address.
func (r *ResendEmailProvider) SendEmail(ctx context.Context, input SendEmailInput) (SendEmailOutput, error) {
	output := SendEmailOutput{
		DeliveryID: "",
	}

	tags := make([]resend.Tag, 0, len(input.Tags))
	for _, tag := range input.Tags {
		tags = append(tags, resend.Tag{Name: tag.Name, Value: tag.Value})
	}

	// The idempotency key goes in Resend's Idempotency-Key request header, so a
	// retry within Resend's 24-hour window returns the original email instead
	// of sending it again. SendEmailRequest.Headers would add it to the
	// delivered message instead.
	request := &resend.SendEmailRequest{
		From:    input.From,
		ReplyTo: input.ReplyTo,
		To:      input.To,
		Cc:      input.Cc,
		Bcc:     input.Bcc,
		Subject: input.Subject,
		Html:    input.HtmlBody,
		Text:    input.TextBody,
		Tags:    tags,
	}
	if input.Template != nil {
		// Resend renders the hosted template's subject and bodies. An empty
		// subject is treated as unset, so the template's subject applies.
		variables := make(map[string]interface{}, len(input.Template.Variables))
		for name, value := range input.Template.Variables {
			variables[name] = value
		}
		request.Subject = ""
		request.Html = ""
		request.Text = ""
		request.Template = &resend.EmailTemplate{Id: input.Template.ID, Variables: variables}
	}
	var failure sendFailure
	resp, err := r.client.Emails.SendWithOptions(withSendFailure(ctx, &failure), request, &resend.SendEmailOptions{IdempotencyKey: input.IdempotencyKey})
	if err != nil {
		err = fmt.Errorf("failed to send email using resend: %w", err)
		if failure.recipientRefused() {
			return output, &RecipientRefusedError{Err: err}
		}
		return output, err
	}

	output.DeliveryID = resp.Id

	return output, nil
}

// CreateContactGroup satisfies the EmailProvider interface. It returns the resend contact group id of the contact group.
func (r *ResendEmailProvider) CreateContactGroup(ctx context.Context, input CreateContactGroupInput) (CreateContactGroupOutput, error) {
	output := CreateContactGroupOutput{
		ContactGroupID: "",
	}

	resp, err := r.client.Segments.Create(&resend.CreateSegmentRequest{
		Name: input.DisplayName,
	})
	if err != nil {
		return output, fmt.Errorf("failed to create contact group using resend: %w", err)
	}

	output.ContactGroupID = resp.Id

	return output, nil
}

// GetContactGroup satisfies the EmailProvider interface. It returns the resend contact group id of the contact group.
func (r *ResendEmailProvider) GetContactGroup(ctx context.Context, input GetContactGroupInput) (GetContactGroupOutput, error) {
	output := GetContactGroupOutput{}

	resp, err := r.client.Segments.GetWithContext(ctx, input.ContactGroupID)
	if err != nil {
		return output, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "segments"}, input.ContactGroupID)
	}

	output.ContactGroupID = resp.Id
	output.DisplayName = resp.Name

	// Parse the timestamp returned by Resend using the resilient ResendTime helper.
	var rt rtime.ResendTime
	if err := rt.UnmarshalJSON([]byte(fmt.Sprintf("%q", resp.CreatedAt))); err != nil {
		return output, fmt.Errorf("failed to parse created at get contact group using resend: %w", err)
	}
	output.CreatedAt = rt.Time

	return output, nil
}

// DeleteContactGroup satisfies the EmailProvider interface. It returns the resend contact group id of the contact group.
func (r *ResendEmailProvider) DeleteContactGroup(ctx context.Context, input DeleteContactGroupInput) (DeleteContactGroupOutput, error) {
	output := DeleteContactGroupOutput{}

	resp, err := r.client.Segments.RemoveWithContext(ctx, input.ContactGroupID)
	if err != nil {
		return output, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "segments"}, input.ContactGroupID)
	}

	output.Deleted = resp.Deleted
	output.ContactGroupID = input.ContactGroupID

	return output, nil
}

// ListContactGroups satisfies the EmailProvider interface. It returns every
// contact group, following Resend's pagination until the last page.
func (r *ResendEmailProvider) ListContactGroups(ctx context.Context) (ListContactGroupsOutput, error) {
	output := ListContactGroupsOutput{}

	limit := contactGroupsPageSize
	options := &resend.ListOptions{Limit: &limit}
	for {
		resp, err := r.client.Segments.ListWithOptions(ctx, options)
		if err != nil {
			return output, fmt.Errorf("failed to list contact groups using resend: %w", err)
		}

		for _, segment := range resp.Data {
			output.ContactGroups = append(output.ContactGroups, GetContactGroupOutput{
				ContactGroupID: segment.Id,
				DisplayName:    segment.Name,
			})
		}

		if !resp.HasMore || len(resp.Data) == 0 {
			return output, nil
		}
		after := resp.Data[len(resp.Data)-1].Id
		options = &resend.ListOptions{Limit: &limit, After: &after}
	}
}

// CreateContactGroupMembership satisfies the EmailProvider interface. It adds
// the contact to the segment unless it is already a member, so a retry after a
// failed status write doesn't add it twice. It returns the segment's ID, which
// is what Resend returns when adding a contact.
func (r *ResendEmailProvider) CreateContactGroupMembership(ctx context.Context, input CreateContactGroupMembershipInput) (CreateContactGroupMembershipOutput, error) {
	output := CreateContactGroupMembershipOutput{
		ContactGroupMembershipID: "",
	}

	member, err := r.isSegmentMember(ctx, input.ContactId, input.ContactGroupId)
	if err != nil {
		return output, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactId)
	}
	if member {
		output.ContactGroupMembershipID = input.ContactGroupId
		return output, nil
	}

	resp, err := r.client.Contacts.Segments.AddWithContext(ctx, &resend.AddContactSegmentRequest{
		ContactId: input.ContactId,
		SegmentId: input.ContactGroupId,
	})
	if err != nil {
		return output, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactGroupId)
	}

	output.ContactGroupMembershipID = resp.Id

	return output, nil
}

// isSegmentMember reports whether the contact is already in the segment.
func (r *ResendEmailProvider) isSegmentMember(ctx context.Context, contactID, segmentID string) (bool, error) {
	limit := contactGroupsPageSize
	options := &resend.ListOptions{Limit: &limit}
	for {
		resp, err := r.client.Contacts.Segments.ListWithOptions(ctx,
			&resend.ListContactSegmentsRequest{ContactId: contactID}, options)
		if err != nil {
			return false, err
		}
		for _, segment := range resp.Data {
			if segment.Id == segmentID {
				return true, nil
			}
		}
		if !resp.HasMore || len(resp.Data) == 0 {
			return false, nil
		}
		after := resp.Data[len(resp.Data)-1].Id
		options = &resend.ListOptions{Limit: &limit, After: &after}
	}
}

// DeleteContactGroupMembership satisfies the EmailProvider interface. It returns the resend contact group membership id of the contact group membership.
// This is an idempotent operation.
func (r *ResendEmailProvider) DeleteContactGroupMembership(ctx context.Context, input DeleteContactGroupMembershipInput) (DeleteContactGroupMembershipOutput, error) {
	output := DeleteContactGroupMembershipOutput{
		ContactGroupMembershipID: "",
		Deleted:                  false,
	}

	resp, err := r.client.Contacts.Segments.RemoveWithContext(ctx, &resend.RemoveContactSegmentRequest{
		ContactId: input.ContactId,
		SegmentId: input.ContactGroupId,
	})
	if err != nil {
		return output, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactGroupId)
	}

	output.Deleted = resp.Deleted
	return output, nil
}

// CreateContact satisfies the EmailProvider interface. It returns the ID of
// the Resend contact with the input's email address, creating the contact only
// if Resend answers the lookup with a 404, so a retry after a failed status
// write doesn't create it twice. Any other lookup failure is returned, since
// the contact may exist.
func (r *ResendEmailProvider) CreateContact(ctx context.Context, input CreateContactInput) (CreateContactOutput, error) {
	output := CreateContactOutput{}

	existing, err := r.client.Contacts.GetWithContext(ctx, &resend.GetContactOptions{
		Id: url.PathEscape(input.Email),
	})
	switch {
	case err == nil && existing.Id != "":
		output.ContactId = existing.Id
		output.Existing = true
		return output, nil
	case err != nil && !apierrors.IsNotFound(TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.Email)):
		return output, fmt.Errorf("failed to look up contact using resend: %w", err)
	}

	// The SDK omits Unsubscribed when it is false, and topics and
	// properties when empty, so a create carries subscription choices only
	// when they are copied from a contact's old address.
	request := &resend.CreateContactRequest{
		Email:        input.Email,
		FirstName:    input.GivenName,
		LastName:     input.FamilyName,
		Unsubscribed: input.Unsubscribed,
		Topics:       topicUpdates(input.Topics),
	}
	if len(input.Properties) > 0 {
		request.Properties = anyProperties(input.Properties)
	}
	resp, err := r.client.Contacts.CreateWithContext(ctx, request)
	if err != nil {
		return output, fmt.Errorf("failed to create contact using resend: %w", err)
	}

	output.ContactId = resp.Id

	return output, nil
}

// DeleteContact satisfies the EmailProvider interface. It returns the resend contact id of the contact.
func (r *ResendEmailProvider) DeleteContact(ctx context.Context, input DeleteContactInput) (DeleteContactOutput, error) {
	output := DeleteContactOutput{}

	resp, err := r.client.Contacts.RemoveWithContext(ctx, &resend.RemoveContactOptions{
		Id: input.ContactId,
	})
	if err != nil {
		return output, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactId)
	}

	output.Deleted = resp.Deleted
	return output, nil
}

// EnsureContactProperty satisfies the EmailProvider interface. It lists the
// account's contact properties and creates the key as a string property if it
// is missing. If the create fails, for example because another process created
// the key first, the list is read again and the key being there counts as
// success.
func (r *ResendEmailProvider) EnsureContactProperty(ctx context.Context, input EnsureContactPropertyInput) error {
	exists, err := r.contactPropertyExists(ctx, input.Key)
	if err != nil {
		return fmt.Errorf("failed to list contact properties using resend: %w", err)
	}
	if exists {
		return nil
	}

	_, createErr := r.client.Contacts.Properties.CreateWithContext(ctx, &resend.CreateContactPropertyRequest{
		Key:  input.Key,
		Type: "string",
		// The fallback must match the type, so an empty string rather than null.
		FallbackValue: "",
	})
	if createErr == nil {
		return nil
	}
	exists, err = r.contactPropertyExists(ctx, input.Key)
	if err == nil && exists {
		return nil
	}
	return fmt.Errorf("failed to create contact property %q using resend: %w", input.Key, createErr)
}

// contactPropertyExists reports whether the account has a contact property
// with the given key, following Resend's pagination.
func (r *ResendEmailProvider) contactPropertyExists(ctx context.Context, key string) (bool, error) {
	limit := contactGroupsPageSize
	options := &resend.ListOptions{Limit: &limit}
	for {
		resp, err := r.client.Contacts.Properties.ListWithOptions(ctx, options)
		if err != nil {
			return false, err
		}
		for _, property := range resp.Data {
			if property.Key == key {
				return true, nil
			}
		}
		if !resp.HasMore || len(resp.Data) == 0 {
			return false, nil
		}
		after := resp.Data[len(resp.Data)-1].Id
		options = &resend.ListOptions{Limit: &limit, After: &after}
	}
}

// UpdateContactProperties satisfies the EmailProvider interface. The request
// carries only the contact ID and the properties: the SDK leaves out empty
// names and sends unsubscribed only when SetUnsubscribed is called, which this
// provider never does.
func (r *ResendEmailProvider) UpdateContactProperties(ctx context.Context, input UpdateContactPropertiesInput) error {
	_, err := r.client.Contacts.UpdateWithContext(ctx, &resend.UpdateContactRequest{
		Id:         input.ContactId,
		Properties: anyProperties(input.Properties),
	})
	if err != nil {
		return TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactId)
	}
	return nil
}

// GetContact satisfies the EmailProvider interface. Property values that are
// not strings are left out; Resend returns only strings.
func (r *ResendEmailProvider) GetContact(ctx context.Context, input GetContactInput) (GetContactOutput, error) {
	resp, err := r.client.Contacts.GetWithContext(ctx, &resend.GetContactOptions{Id: url.PathEscape(input.ID)})
	if err != nil {
		return GetContactOutput{}, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ID)
	}
	output := GetContactOutput{
		ContactId:    resp.Id,
		Email:        resp.Email,
		GivenName:    resp.FirstName,
		FamilyName:   resp.LastName,
		Unsubscribed: resp.Unsubscribed,
	}
	for key, value := range resp.Properties {
		if str, ok := value.(string); ok {
			if output.Properties == nil {
				output.Properties = map[string]string{}
			}
			output.Properties[key] = str
		}
	}
	return output, nil
}

// ListContactTopics satisfies the EmailProvider interface, following
// Resend's pagination.
func (r *ResendEmailProvider) ListContactTopics(ctx context.Context, input ListContactTopicsInput) ([]TopicSubscription, error) {
	var topics []TopicSubscription
	limit := contactGroupsPageSize
	options := &resend.ListOptions{Limit: &limit}
	for {
		resp, err := r.client.Contacts.Topics.ListWithOptions(ctx, input.ContactId, options)
		if err != nil {
			return nil, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactId)
		}
		for _, topic := range resp.Data {
			topics = append(topics, TopicSubscription{ID: topic.Id, Subscription: topic.Subscription})
		}
		if !resp.HasMore || len(resp.Data) == 0 {
			return topics, nil
		}
		after := resp.Data[len(resp.Data)-1].Id
		options = &resend.ListOptions{Limit: &limit, After: &after}
	}
}

// UpdateContactTopics satisfies the EmailProvider interface.
func (r *ResendEmailProvider) UpdateContactTopics(ctx context.Context, input UpdateContactTopicsInput) error {
	_, err := r.client.Contacts.Topics.UpdateWithContext(ctx, &resend.UpdateContactTopicsRequest{
		Id:     input.ContactId,
		Topics: topicUpdates(input.Topics),
	})
	if err != nil {
		return TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactId)
	}
	return nil
}

// UpdateContact satisfies the EmailProvider interface. SetUnsubscribed is
// called only to unsubscribe, so the request never carries
// unsubscribed=false.
func (r *ResendEmailProvider) UpdateContact(ctx context.Context, input UpdateContactInput) error {
	request := &resend.UpdateContactRequest{
		Id:        input.ContactId,
		FirstName: input.GivenName,
		LastName:  input.FamilyName,
	}
	if len(input.Properties) > 0 {
		request.Properties = anyProperties(input.Properties)
	}
	if input.Unsubscribe {
		request.SetUnsubscribed(true)
	}
	if _, err := r.client.Contacts.UpdateWithContext(ctx, request); err != nil {
		return TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "contacts"}, input.ContactId)
	}
	return nil
}

func topicUpdates(topics []TopicSubscription) []resend.TopicSubscriptionUpdate {
	if len(topics) == 0 {
		return nil
	}
	updates := make([]resend.TopicSubscriptionUpdate, 0, len(topics))
	for _, topic := range topics {
		updates = append(updates, resend.TopicSubscriptionUpdate{Id: topic.ID, Subscription: topic.Subscription})
	}
	return updates
}

func anyProperties(properties map[string]string) map[string]any {
	out := make(map[string]any, len(properties))
	for key, value := range properties {
		out[key] = value
	}
	return out
}

// GetTemplate satisfies the EmailProvider interface. It looks the template up
// by ID or alias and returns a NotFound error when Resend has no such template.
func (r *ResendEmailProvider) GetTemplate(ctx context.Context, input GetTemplateInput) (GetTemplateOutput, error) {
	output := GetTemplateOutput{}

	// The identifier comes from the EmailTemplate, so escape it: it becomes a
	// path segment of the request URL.
	resp, err := r.client.Templates.GetWithContext(ctx, url.PathEscape(input.ID))
	if err != nil {
		return output, TranslateResendError(err, schema.GroupResource{Group: "resend", Resource: "templates"}, input.ID)
	}

	output.ID = resp.Id
	output.Alias = resp.Alias
	output.Published = resp.PublishedAt != ""
	output.Subject = resp.Subject
	output.HtmlBody = resp.Html
	output.TextBody = resp.Text
	for _, v := range resp.Variables {
		if v == nil {
			continue
		}
		variable := TemplateVariable{
			Key:         v.Key,
			Type:        string(v.Type),
			HasFallback: v.FallbackValue != nil,
		}
		if variable.HasFallback {
			variable.Fallback = fallbackString(v.FallbackValue)
		}
		output.Variables = append(output.Variables, variable)
	}

	return output, nil
}

// fallbackString writes a template variable's fallback value as Resend renders
// it. Resend returns a string or a JSON number; a number is written in plain
// decimal, such as 25 or 1000000000000000000000, never in exponent form.
func fallbackString(value interface{}) string {
	switch v := value.(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}
