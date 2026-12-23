package emailprovider_test

import (
	"context"
	"errors"
	"testing"

	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/mockprovider"
)

// The controller finds a refusal with errors.As, so the Service must keep it
// in the error chain on both send paths.
func TestService_KeepsRecipientRefusedError(t *testing.T) {
	refusal := &emailprovider.RecipientRefusedError{Err: errors.New("refused by Resend")}
	prov := &mockprovider.MockEmailProvider{GetTemplateOutput: publishedHosted(), SendEmailErr: refusal}
	svc := emailprovider.NewService(prov, "from@example.com", "reply@example.com")
	email, template := templateModeFixtures()

	_, inlineErr := svc.Send(context.Background(), email, template, "to@example.com")
	_, hostedErr := svc.SendProviderTemplate(context.Background(), email, withRef(template, resendRef), "to@example.com")

	for name, err := range map[string]error{"Send": inlineErr, "SendProviderTemplate": hostedErr} {
		var got *emailprovider.RecipientRefusedError
		if !errors.As(err, &got) || got != refusal {
			t.Errorf("%s: RecipientRefusedError lost: %v", name, err)
		}
	}
	if prov.SendEmailCallCount != 2 {
		t.Errorf("got %d sends, want 2", prov.SendEmailCallCount)
	}
}
