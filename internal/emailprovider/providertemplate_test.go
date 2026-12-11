package emailprovider_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/mockprovider"
)

func declared(name string, required bool) notificationmiloapiscomv1alpha1.TemplateVariable {
	return notificationmiloapiscomv1alpha1.TemplateVariable{Name: name, Required: required, Type: notificationmiloapiscomv1alpha1.EmailTemplateVariableTypeString}
}

func TestVariableDrift(t *testing.T) {
	tests := []struct {
		name     string
		declared []notificationmiloapiscomv1alpha1.TemplateVariable
		hosted   []emailprovider.TemplateVariable
		want     []string // substrings, one per expected drift entry
	}{
		{
			name:     "match",
			declared: []notificationmiloapiscomv1alpha1.TemplateVariable{declared("UserName", true), declared("Link", false)},
			hosted:   []emailprovider.TemplateVariable{{Key: "UserName", Type: "string"}, {Key: "Link", Type: "string", HasFallback: true}},
		},
		{
			name:     "hosted variable with fallback may be undeclared",
			declared: []notificationmiloapiscomv1alpha1.TemplateVariable{declared("UserName", true)},
			hosted:   []emailprovider.TemplateVariable{{Key: "UserName", Type: "string"}, {Key: "Footer", Type: "string", HasFallback: true}},
		},
		{
			name:     "declared variable missing from hosted",
			declared: []notificationmiloapiscomv1alpha1.TemplateVariable{declared("UserName", true)},
			want:     []string{`"UserName" is declared on the EmailTemplate but not on the Resend template`},
		},
		{
			name:   "hosted variable without fallback missing from declared",
			hosted: []emailprovider.TemplateVariable{{Key: "USER_NAME", Type: "string"}},
			want:   []string{`"USER_NAME" is declared on the Resend template without a fallback value but not on the EmailTemplate`},
		},
		{
			name:     "optional declared variable without hosted fallback",
			declared: []notificationmiloapiscomv1alpha1.TemplateVariable{declared("Link", false)},
			hosted:   []emailprovider.TemplateVariable{{Key: "Link", Type: "string"}},
			want:     []string{`"Link" is optional on the EmailTemplate but has no fallback value`},
		},
		{
			name:     "number type",
			declared: []notificationmiloapiscomv1alpha1.TemplateVariable{declared("Count", true)},
			hosted:   []emailprovider.TemplateVariable{{Key: "Count", Type: "number"}},
			want:     []string{`"Count" has type "number"`},
		},
		{
			name:     "names are case sensitive",
			declared: []notificationmiloapiscomv1alpha1.TemplateVariable{declared("UserName", true)},
			hosted:   []emailprovider.TemplateVariable{{Key: "username", Type: "string"}},
			want: []string{
				`"UserName" is declared on the EmailTemplate but not on the Resend template`,
				`"username" is declared on the Resend template without a fallback value`,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := emailprovider.VariableDrift(tt.declared, tt.hosted)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d drift entries %q, want %d", len(got), got, len(tt.want))
			}
			for _, want := range tt.want {
				found := false
				for _, g := range got {
					if strings.Contains(g, want) {
						found = true
					}
				}
				if !found {
					t.Errorf("no drift entry contains %q; got %q", want, got)
				}
			}
		})
	}
}

func templateModeFixtures() (*notificationmiloapiscomv1alpha1.Email, *notificationmiloapiscomv1alpha1.EmailTemplate) {
	email := &notificationmiloapiscomv1alpha1.Email{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "welcome-1", UID: types.UID("uid-1")},
		Spec: notificationmiloapiscomv1alpha1.EmailSpec{
			TemplateRef: notificationmiloapiscomv1alpha1.TemplateReference{Name: "welcome"},
			Variables:   []notificationmiloapiscomv1alpha1.EmailVariable{{Name: "UserName", Value: "Ada"}},
			CC:          []string{"cc@example.com"},
		},
	}
	template := &notificationmiloapiscomv1alpha1.EmailTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "welcome"},
		Spec: notificationmiloapiscomv1alpha1.EmailTemplateSpec{
			Subject:   "Inline {{.UserName}}",
			HTMLBody:  "<p>Inline {{.UserName}}</p>",
			TextBody:  "Inline {{.UserName}}",
			Variables: []notificationmiloapiscomv1alpha1.TemplateVariable{declared("UserName", true)},
		},
	}
	return email, template
}

func publishedHosted() emailprovider.GetTemplateOutput {
	return emailprovider.GetTemplateOutput{
		ID: "tmpl-1", Alias: "user-welcome", Published: true,
		Variables: []emailprovider.TemplateVariable{{Key: "UserName", Type: "string"}},
	}
}

var resendRef = notificationmiloapiscomv1alpha1.EmailTemplateProviderTemplateRef{Provider: notificationmiloapiscomv1alpha1.EmailTemplateProviderResend, ID: "user-welcome"}

// withRef returns the template in provider template mode with ref.
func withRef(template *notificationmiloapiscomv1alpha1.EmailTemplate, ref notificationmiloapiscomv1alpha1.EmailTemplateProviderTemplateRef) *notificationmiloapiscomv1alpha1.EmailTemplate {
	template.Spec.ProviderTemplateRef = &ref
	return template
}

func TestSendProviderTemplate_SendsTemplateAndVariables(t *testing.T) {
	prov := &mockprovider.MockEmailProvider{
		GetTemplateOutput: publishedHosted(),
		SendEmailOutput:   emailprovider.SendEmailOutput{DeliveryID: "delivery-1"},
	}
	svc := emailprovider.NewService(prov, "from@example.com", "reply@example.com")
	email, template := templateModeFixtures()

	out, err := svc.SendProviderTemplate(context.Background(), email, withRef(template, resendRef), "to@example.com")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.DeliveryID != "delivery-1" || out.RecipientEmailAddress != "to@example.com" {
		t.Errorf("unexpected output %+v", out)
	}
	if out.HTMLBody != "" || out.TextBody != "" || out.Subject != "" {
		t.Errorf("template mode must not report inline renders, got %+v", out)
	}

	in := prov.LastSendEmailInput
	if in.Template == nil || in.Template.ID != "user-welcome" {
		t.Fatalf("expected template user-welcome, got %+v", in.Template)
	}
	if got := in.Template.Variables["UserName"]; got != "Ada" || len(in.Template.Variables) != 1 {
		t.Errorf("unexpected variables %v", in.Template.Variables)
	}
	if in.HtmlBody != "" || in.TextBody != "" || in.Subject != "" {
		t.Errorf("template mode must not send inline bodies, got html=%q text=%q subject=%q", in.HtmlBody, in.TextBody, in.Subject)
	}
	if in.From != "from@example.com" || in.ReplyTo != "reply@example.com" || in.IdempotencyKey != "uid-1" {
		t.Errorf("unexpected envelope %+v", in)
	}
	if len(in.Tags) == 0 || len(in.Cc) != 1 || in.To[0] != "to@example.com" {
		t.Errorf("unexpected recipients or tags %+v", in)
	}
	if prov.LastGetTemplateInput.ID != "user-welcome" {
		t.Errorf("looked up %q, want user-welcome", prov.LastGetTemplateInput.ID)
	}
}

func TestSendProviderTemplate_CachesLookup(t *testing.T) {
	prov := &mockprovider.MockEmailProvider{GetTemplateOutput: publishedHosted()}
	svc := emailprovider.NewService(prov, "from@example.com", "")
	email, template := templateModeFixtures()

	// Copies of the Service, as each controller holds, share the cache.
	copied := *svc
	for _, s := range []*emailprovider.Service{svc, &copied, svc} {
		if _, err := s.SendProviderTemplate(context.Background(), email, withRef(template, resendRef), "to@example.com"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if prov.GetTemplateCallCount != 1 {
		t.Errorf("GetTemplate called %d times, want 1", prov.GetTemplateCallCount)
	}
	if prov.SendEmailCallCount != 3 {
		t.Errorf("SendEmail called %d times, want 3", prov.SendEmailCallCount)
	}
}

func TestSendProviderTemplate_FailsLoudlyWithoutSending(t *testing.T) {
	drifted := publishedHosted()
	drifted.Variables = []emailprovider.TemplateVariable{{Key: "USER_NAME", Type: "string"}}
	unpublished := publishedHosted()
	unpublished.Published = false

	tests := []struct {
		name       string
		ref        notificationmiloapiscomv1alpha1.EmailTemplateProviderTemplateRef
		hosted     emailprovider.GetTemplateOutput
		getErr     error
		wantReason string
		wantText   string
	}{
		{
			name:       "unsupported provider",
			ref:        notificationmiloapiscomv1alpha1.EmailTemplateProviderTemplateRef{Provider: "Mailgun", ID: "user-welcome"},
			wantReason: emailprovider.ProviderTemplateUnsupportedReason,
			wantText:   `"Mailgun"`,
		},
		{
			name:       "template not found",
			ref:        resendRef,
			getErr:     apierrors.NewNotFound(schema.GroupResource{Group: "resend", Resource: "templates"}, "user-welcome"),
			wantReason: emailprovider.ProviderTemplateNotFoundReason,
			wantText:   `no template "user-welcome"`,
		},
		{
			name:       "template not published",
			ref:        resendRef,
			hosted:     unpublished,
			wantReason: emailprovider.ProviderTemplateNotPublishedReason,
			wantText:   "is not published",
		},
		{
			name:       "variable drift",
			ref:        resendRef,
			hosted:     drifted,
			wantReason: emailprovider.ProviderTemplateVariableDriftReason,
			wantText:   `"UserName" is declared on the EmailTemplate but not on the Resend template`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prov := &mockprovider.MockEmailProvider{GetTemplateOutput: tt.hosted, GetTemplateErr: tt.getErr}
			svc := emailprovider.NewService(prov, "from@example.com", "")
			email, template := templateModeFixtures()

			_, err := svc.SendProviderTemplate(context.Background(), email, withRef(template, tt.ref), "to@example.com")
			var templateErr *emailprovider.ProviderTemplateError
			if !errors.As(err, &templateErr) {
				t.Fatalf("expected a ProviderTemplateError, got %v", err)
			}
			if templateErr.Reason != tt.wantReason {
				t.Errorf("reason %q, want %q", templateErr.Reason, tt.wantReason)
			}
			if !strings.Contains(err.Error(), tt.wantText) {
				t.Errorf("message %q does not contain %q", err.Error(), tt.wantText)
			}
			if prov.SendEmailCallCount != 0 {
				t.Errorf("SendEmail called %d times; a provider template failure must not send, inline or otherwise", prov.SendEmailCallCount)
			}
		})
	}
}

func TestSendProviderTemplate_LookupErrorIsNotCached(t *testing.T) {
	prov := &mockprovider.MockEmailProvider{GetTemplateErr: fmt.Errorf("resend is unavailable")}
	svc := emailprovider.NewService(prov, "from@example.com", "")
	email, template := templateModeFixtures()

	_, err := svc.SendProviderTemplate(context.Background(), email, withRef(template, resendRef), "to@example.com")
	var templateErr *emailprovider.ProviderTemplateError
	if err == nil || errors.As(err, &templateErr) {
		t.Fatalf("expected a plain lookup error, got %v", err)
	}

	prov.GetTemplateErr = nil
	prov.GetTemplateOutput = publishedHosted()
	if _, err := svc.SendProviderTemplate(context.Background(), email, withRef(template, resendRef), "to@example.com"); err != nil {
		t.Fatalf("unexpected error after recovery: %v", err)
	}
	if prov.GetTemplateCallCount != 2 || prov.SendEmailCallCount != 1 {
		t.Errorf("GetTemplate=%d SendEmail=%d, want 2 and 1", prov.GetTemplateCallCount, prov.SendEmailCallCount)
	}
}

func TestSend_InlineModeUnchanged(t *testing.T) {
	prov := &mockprovider.MockEmailProvider{SendEmailOutput: emailprovider.SendEmailOutput{DeliveryID: "delivery-1"}}
	svc := emailprovider.NewService(prov, "from@example.com", "")
	email, template := templateModeFixtures()

	out, err := svc.Send(context.Background(), email, template, "to@example.com")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.HTMLBody != "<p>Inline Ada</p>" || out.Subject != "Inline Ada" || out.TextBody != "Inline Ada" {
		t.Errorf("unexpected render %+v", out)
	}
	if prov.LastSendEmailInput.Template != nil || prov.GetTemplateCallCount != 0 {
		t.Errorf("inline mode must not use a provider template")
	}
}
