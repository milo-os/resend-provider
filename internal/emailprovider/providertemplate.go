package emailprovider

import (
	"context"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"go.miloapis.com/email-provider-resend/internal/resend"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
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
	// ProviderTemplateInvalidVariableReason means an Email variable of type
	// url holds something other than an absolute http or https URL.
	ProviderTemplateInvalidVariableReason = "ProviderTemplateInvalidVariable"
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
// a *ProviderTemplateError and nothing is sent.
//
// Resend renders the email, and can't return it straight after accepting it.
// So after a successful send, the output's subject and bodies are rendered
// here from the hosted template already looked up for the checks above, with
// the same variable values Resend received. This costs no Resend request.
// The lookup may come from the cache, up to providerTemplateCacheTTL old, so
// a template republished within that window records its previous version.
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
	variables, err := providerTemplateVariables(email, template)
	if err != nil {
		return output, err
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

	values := providerTemplateValues(hosted.Variables, variables)
	output.Subject = renderProviderTemplate(hosted.Subject, values)
	output.HTMLBody = renderProviderTemplate(hosted.HtmlBody, values)
	output.TextBody = renderProviderTemplate(hosted.TextBody, values)
	if output.HTMLBody == "" && output.TextBody == "" {
		logf.FromContext(ctx).Info("Resend template has no body to record; the Email status keeps empty bodies",
			"providerTemplateID", ref.ID, "deliveryID", output.DeliveryID)
	}

	return output, nil
}

// providerPlaceholder matches a Resend template variable placeholder. Resend
// documents {{{NAME}}}; {{NAME}} is matched too, in case a template uses it.
var providerPlaceholder = regexp.MustCompile(`\{\{\{\s*([^{}\s]+)\s*\}\}\}|\{\{\s*([^{}\s]+)\s*\}\}`)

// providerTemplateValues returns the value each placeholder renders as: the
// value sent to Resend when the Email sets the variable, otherwise the hosted
// template's fallback, which Resend uses for a variable the send leaves out.
func providerTemplateValues(hosted []TemplateVariable, sent map[string]string) map[string]string {
	values := make(map[string]string, len(hosted)+len(sent))
	for _, v := range hosted {
		if v.HasFallback {
			values[v.Key] = v.Fallback
		}
	}
	for name, value := range sent {
		values[name] = value
	}
	return values
}

// renderProviderTemplate replaces each placeholder in content with its value,
// the way Resend renders the email. The values are the ones Resend received,
// so a variable value is HTML-escaped in the subject and text as well as in
// the HTML, as it is in the email Resend sends. A placeholder with no value,
// such as one of Resend's reserved contact variables, is left as it is.
func renderProviderTemplate(content string, values map[string]string) string {
	return providerPlaceholder.ReplaceAllStringFunc(content, func(placeholder string) string {
		match := providerPlaceholder.FindStringSubmatch(placeholder)
		name := match[1]
		if name == "" {
			name = match[2]
		}
		if value, ok := values[name]; ok {
			return value
		}
		return placeholder
	})
}

// providerTemplateVariables returns the Email's variables as Resend should
// receive them. Resend inserts variables with {{{VAR}}}, Mustache's unescaped
// form, so each value is HTML-escaped here; otherwise a value such as an
// organization name could add its own markup and links to the email. Escaping
// happens even for url variables, since an escaped URL is still correct inside
// an href attribute.
//
// A url variable must also be an absolute http or https URL, so a value such
// as javascript: or data: never reaches an href. Milo's Email webhook already
// requires https, and this check holds even if that changes.
func providerTemplateVariables(
	email *notificationmiloapiscomv1alpha1.Email,
	template *notificationmiloapiscomv1alpha1.EmailTemplate,
) (map[string]string, error) {
	types := make(map[string]notificationmiloapiscomv1alpha1.EmailTemplateVariableType, len(template.Spec.Variables))
	for _, v := range template.Spec.Variables {
		types[v.Name] = v.Type
	}

	variables := make(map[string]string, len(email.Spec.Variables))
	for _, v := range email.Spec.Variables {
		if types[v.Name] == notificationmiloapiscomv1alpha1.EmailTemplateVariableTypeURL && !isHTTPURL(v.Value) {
			return nil, &ProviderTemplateError{
				Reason: ProviderTemplateInvalidVariableReason,
				Message: fmt.Sprintf("Email variable %q has type url in EmailTemplate %q, but its value is not an absolute http or https URL",
					v.Name, template.Name),
			}
		}
		variables[v.Name] = html.EscapeString(v.Value)
	}
	return variables, nil
}

// isHTTPURL reports whether value is an absolute http or https URL with a host.
func isHTTPURL(value string) bool {
	parsed, err := url.Parse(value)
	if err != nil {
		return false
	}
	// url.Parse lowercases the scheme, so HTTPS: and JavaScript: are caught too.
	return (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Hostname() != ""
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
