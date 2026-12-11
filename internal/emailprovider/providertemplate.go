package emailprovider

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"go.miloapis.com/email-provider-resend/internal/resend"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// Reasons set on an Email's Delivered condition when a send in provider
// template mode fails before anything reaches Resend. Each one also requeues
// the Email: the fix is a change to the EmailTemplate or the Resend template,
// and the next attempt picks it up. There is no fallback to the inline HTML;
// rolling back means removing providerTemplateRef from the EmailTemplate.
const (
	// ProviderTemplateUnsupportedReason means providerTemplateRef names a
	// provider other than Resend.
	ProviderTemplateUnsupportedReason = "ProviderTemplateUnsupported"
	// ProviderTemplateNotFoundReason means Resend has no template with the
	// referenced ID or alias.
	ProviderTemplateNotFoundReason = "ProviderTemplateNotFound"
	// ProviderTemplateNotPublishedReason means the Resend template exists but
	// has never been published, so Resend can't send it.
	ProviderTemplateNotPublishedReason = "ProviderTemplateNotPublished"
	// ProviderTemplateVariableDriftReason means the EmailTemplate's declared
	// variables don't match the variables the Resend template declares.
	ProviderTemplateVariableDriftReason = "ProviderTemplateVariableDrift"
)

// providerTemplateCacheTTL is how long a Resend template lookup is reused.
// Resend rate-limits its API per account, and without the cache every send
// would cost a second request. A fix to the Resend template is seen at most
// this long after it is published.
const providerTemplateCacheTTL = time.Minute

// ProviderTemplateError is a provider template mode failure that the
// controller records on the Email's Delivered condition with Reason.
type ProviderTemplateError struct {
	Reason  string
	Message string
}

func (e *ProviderTemplateError) Error() string {
	return e.Message
}

// providerTemplateCache keeps recent Resend template lookups, keyed by ID or alias.
type providerTemplateCache struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]providerTemplateCacheEntry
}

type providerTemplateCacheEntry struct {
	template GetTemplateOutput
	expires  time.Time
}

func newProviderTemplateCache() *providerTemplateCache {
	return &providerTemplateCache{now: time.Now, entries: map[string]providerTemplateCacheEntry{}}
}

func (c *providerTemplateCache) get(id string) (GetTemplateOutput, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[id]
	if !ok || !c.now().Before(entry.expires) {
		delete(c.entries, id)
		return GetTemplateOutput{}, false
	}
	return entry.template, true
}

func (c *providerTemplateCache) put(id string, template GetTemplateOutput) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[id] = providerTemplateCacheEntry{template: template, expires: c.now().Add(providerTemplateCacheTTL)}
}

// SendProviderTemplate sends the Email through the provider-hosted template
// that the EmailTemplate's spec.providerTemplateRef names, instead of
// rendering its inline bodies. The caller checks that the field is set.
//
// Before sending, it checks that the hosted template exists, is published, and
// declares the same variables as the EmailTemplate. Any failure is returned as
// a *ProviderTemplateError and nothing is sent. The output carries no rendered
// subject or bodies, since Resend renders them.
func (s *Service) SendProviderTemplate(ctx context.Context,
	email *notificationmiloapiscomv1alpha1.Email,
	template *notificationmiloapiscomv1alpha1.EmailTemplate,
	recipientEmailAddress string,
) (SendEmailRenderedOutput, error) {
	output := SendEmailRenderedOutput{
		RecipientEmailAddress: recipientEmailAddress,
	}

	ref := template.Spec.ProviderTemplateRef
	if ref == nil {
		return output, fmt.Errorf("EmailTemplate %q has no providerTemplateRef", template.Name)
	}
	if ref.Provider != notificationmiloapiscomv1alpha1.EmailTemplateProviderResend {
		return output, &ProviderTemplateError{
			Reason:  ProviderTemplateUnsupportedReason,
			Message: fmt.Sprintf("EmailTemplate %q names provider %q in providerTemplateRef; this controller sends only %q templates", template.Name, ref.Provider, notificationmiloapiscomv1alpha1.EmailTemplateProviderResend),
		}
	}

	hosted, err := s.getProviderTemplate(ctx, ref.ID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return output, &ProviderTemplateError{
				Reason:  ProviderTemplateNotFoundReason,
				Message: fmt.Sprintf("Resend has no template %q, which EmailTemplate %q references", ref.ID, template.Name),
			}
		}
		return output, fmt.Errorf("get Resend template %q: %w", ref.ID, err)
	}

	if !hosted.Published {
		return output, &ProviderTemplateError{
			Reason:  ProviderTemplateNotPublishedReason,
			Message: fmt.Sprintf("Resend template %q, which EmailTemplate %q references, is not published", ref.ID, template.Name),
		}
	}

	if drift := VariableDrift(template.Spec.Variables, hosted.Variables); len(drift) > 0 {
		return output, &ProviderTemplateError{
			Reason: ProviderTemplateVariableDriftReason,
			Message: fmt.Sprintf("EmailTemplate %q variables don't match Resend template %q: %s",
				template.Name, ref.ID, strings.Join(drift, "; ")),
		}
	}

	// Variables are already validated by Milo webhooks to match the
	// EmailTemplate's declared variables, which the drift check above matched
	// to the Resend template's.
	variables := make(map[string]string, len(email.Spec.Variables))
	for _, v := range email.Spec.Variables {
		variables[v.Name] = v.Value
	}

	providerOutput, err := s.provider.SendEmail(ctx, SendEmailInput{
		From:           s.from,
		ReplyTo:        s.replyTo,
		To:             []string{recipientEmailAddress},
		Cc:             email.Spec.CC,
		Bcc:            email.Spec.BCC,
		IdempotencyKey: string(email.UID),
		Tags:           resend.EmailRefTags(email.Namespace, email.Name),
		Template:       &SendEmailTemplate{ID: ref.ID, Variables: variables},
	})
	if err != nil {
		return output, fmt.Errorf("error sending email: %w", err)
	}
	output.DeliveryID = providerOutput.DeliveryID

	return output, nil
}

// getProviderTemplate returns the hosted template, from the cache when a
// recent lookup is there. Failed lookups are not cached.
func (s *Service) getProviderTemplate(ctx context.Context, id string) (GetTemplateOutput, error) {
	if s.templates != nil {
		if cached, ok := s.templates.get(id); ok {
			return cached, nil
		}
	}
	hosted, err := s.provider.GetTemplate(ctx, GetTemplateInput{ID: id})
	if err != nil {
		return hosted, err
	}
	if s.templates != nil {
		s.templates.put(id, hosted)
	}
	return hosted, nil
}

// VariableDrift compares the variables an EmailTemplate declares with the
// ones its provider-hosted template declares, and describes each mismatch
// that would make a send fail or render a blank field. It returns nil when
// they match. A hosted variable with a fallback value may be missing from the
// EmailTemplate, since the provider renders the fallback.
func VariableDrift(declared []notificationmiloapiscomv1alpha1.TemplateVariable, hosted []TemplateVariable) []string {
	hostedByKey := make(map[string]TemplateVariable, len(hosted))
	for _, v := range hosted {
		hostedByKey[v.Key] = v
	}
	declaredByName := make(map[string]notificationmiloapiscomv1alpha1.TemplateVariable, len(declared))
	for _, v := range declared {
		declaredByName[v.Name] = v
	}

	var drift []string
	for _, v := range declared {
		h, ok := hostedByKey[v.Name]
		switch {
		case !ok:
			drift = append(drift, fmt.Sprintf("%q is declared on the EmailTemplate but not on the Resend template", v.Name))
		case h.Type != "" && h.Type != "string":
			drift = append(drift, fmt.Sprintf("%q has type %q on the Resend template, but EmailTemplate variables are strings", v.Name, h.Type))
		case !v.Required && !h.HasFallback:
			drift = append(drift, fmt.Sprintf("%q is optional on the EmailTemplate but has no fallback value on the Resend template", v.Name))
		}
	}
	for _, h := range hosted {
		if _, ok := declaredByName[h.Key]; !ok && !h.HasFallback {
			drift = append(drift, fmt.Sprintf("%q is declared on the Resend template without a fallback value but not on the EmailTemplate", h.Key))
		}
	}
	sort.Strings(drift)
	return drift
}
