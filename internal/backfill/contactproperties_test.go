package backfill

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/resend/resend-go/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/mockprovider"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

func contact(name, providerID, userName string) *notificationmiloapiscomv1alpha1.Contact {
	c := &notificationmiloapiscomv1alpha1.Contact{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "milo-system"},
		Spec:       notificationmiloapiscomv1alpha1.ContactSpec{Email: name + "@example.test"},
		Status:     notificationmiloapiscomv1alpha1.ContactStatus{ProviderID: providerID},
	}
	if userName != "" {
		c.Spec.SubjectRef = &notificationmiloapiscomv1alpha1.SubjectReference{
			APIGroup: "iam.miloapis.com", Kind: "User", Name: userName,
		}
	}
	return c
}

func newReader(t *testing.T, objs ...client.Object) client.Reader {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

func fixture(t *testing.T) client.Reader {
	return newReader(t,
		contact("user-1", "resend-1", "1"),
		contact("user-2", "resend-2", "2"),
		contact("user-pending", "", "3"),      // no Resend contact yet
		contact("no-subject", "resend-4", ""), // no User subject
	)
}

func TestContactProperties_DryRunWritesNothing(t *testing.T) {
	prov := &mockprovider.MockEmailProvider{}
	result, err := ContactProperties(context.Background(), ContactPropertiesOptions{Reader: fixture(t), Provider: prov})
	if err != nil {
		t.Fatalf("ContactProperties: %v", err)
	}
	if result.Updated != 2 || result.Skipped != 2 || result.Failed != 0 {
		t.Fatalf("unexpected result %+v", result)
	}
	if len(prov.EnsureContactPropertyInputs) != 0 || len(prov.UpdateContactPropertiesInputs) != 0 {
		t.Fatalf("dry run called the provider: %+v %+v", prov.EnsureContactPropertyInputs, prov.UpdateContactPropertiesInputs)
	}
}

func TestContactProperties_ApplySetsMiloUserID(t *testing.T) {
	prov := &mockprovider.MockEmailProvider{}
	result, err := ContactProperties(context.Background(), ContactPropertiesOptions{Reader: fixture(t), Provider: prov, Apply: true})
	if err != nil {
		t.Fatalf("ContactProperties: %v", err)
	}
	if result.Updated != 2 || result.Skipped != 2 {
		t.Fatalf("unexpected result %+v", result)
	}
	if len(prov.EnsureContactPropertyInputs) != 1 || prov.EnsureContactPropertyInputs[0].Key != emailprovider.MiloUserIDProperty {
		t.Fatalf("want the definition ensured once, got %+v", prov.EnsureContactPropertyInputs)
	}
	got := map[string]string{}
	for _, in := range prov.UpdateContactPropertiesInputs {
		if len(in.Properties) != 1 {
			t.Fatalf("update carries more than milo_user_id: %+v", in)
		}
		got[in.ContactId] = in.Properties[emailprovider.MiloUserIDProperty]
	}
	if len(got) != 2 || got["resend-1"] != "1" || got["resend-2"] != "2" {
		t.Fatalf("unexpected updates %+v", got)
	}
}

// pagingReader serves Contacts one per page, as the API server does with a
// small limit, which the fake client does not.
type pagingReader struct {
	client.Reader
	pages int
}

func (r *pagingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	all := &notificationmiloapiscomv1alpha1.ContactList{}
	if err := r.Reader.List(ctx, all); err != nil {
		return err
	}
	listOpts := (&client.ListOptions{}).ApplyOptions(opts)
	start := 0
	if listOpts.Continue != "" {
		_, _ = fmt.Sscan(listOpts.Continue, &start)
	}
	out := list.(*notificationmiloapiscomv1alpha1.ContactList)
	out.Items = all.Items[start : start+1]
	out.Continue = ""
	if start+1 < len(all.Items) {
		out.Continue = fmt.Sprint(start + 1)
	}
	r.pages++
	return nil
}

func TestContactProperties_FollowsPagination(t *testing.T) {
	reader := &pagingReader{Reader: fixture(t)}
	prov := &mockprovider.MockEmailProvider{}
	result, err := ContactProperties(context.Background(), ContactPropertiesOptions{Reader: reader, Provider: prov, Apply: true})
	if err != nil {
		t.Fatalf("ContactProperties: %v", err)
	}
	if reader.pages != 4 || result.Updated != 2 {
		t.Fatalf("pages=%d result=%+v", reader.pages, result)
	}
}

// flakyProvider answers 429 a set number of times before succeeding, or
// fails one contact outright.
type flakyProvider struct {
	mockprovider.MockEmailProvider
	limited  int
	failFor  string
	attempts map[string]int
}

func (f *flakyProvider) UpdateContactProperties(ctx context.Context, in emailprovider.UpdateContactPropertiesInput) error {
	if f.attempts == nil {
		f.attempts = map[string]int{}
	}
	f.attempts[in.ContactId]++
	if in.ContactId == f.failFor {
		return errors.New("resend: bad request")
	}
	if f.limited > 0 {
		f.limited--
		return &resend.RateLimitError{Message: "rate limit exceeded", RetryAfter: "2"}
	}
	return f.MockEmailProvider.UpdateContactProperties(ctx, in)
}

func TestContactProperties_RetriesRateLimitAfterRetryAfter(t *testing.T) {
	prov := &flakyProvider{limited: 2}
	var waits []time.Duration
	result, err := ContactProperties(context.Background(), ContactPropertiesOptions{
		Reader: fixture(t), Provider: prov, Apply: true,
		Sleep: func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil },
	})
	if err != nil {
		t.Fatalf("ContactProperties: %v", err)
	}
	if result.Updated != 2 || result.Failed != 0 {
		t.Fatalf("unexpected result %+v", result)
	}
	if len(waits) != 2 || waits[0] != 2*time.Second {
		t.Fatalf("waits = %v, want two 2s waits", waits)
	}
}

// A contact that fails is counted, and the rest are still written.
func TestContactProperties_FailureDoesNotStopTheRest(t *testing.T) {
	prov := &flakyProvider{failFor: "resend-1"}
	result, err := ContactProperties(context.Background(), ContactPropertiesOptions{Reader: fixture(t), Provider: prov, Apply: true})
	if err != nil {
		t.Fatalf("ContactProperties: %v", err)
	}
	if result.Updated != 1 || result.Failed != 1 {
		t.Fatalf("unexpected result %+v", result)
	}
	if prov.attempts["resend-1"] != 1 {
		t.Fatalf("a non-429 error was retried %d times", prov.attempts["resend-1"])
	}
}

func TestContactProperties_DefinitionFailureStops(t *testing.T) {
	prov := &mockprovider.MockEmailProvider{EnsureContactPropertyErr: errors.New("boom")}
	if _, err := ContactProperties(context.Background(), ContactPropertiesOptions{Reader: fixture(t), Provider: prov, Apply: true}); err == nil {
		t.Fatal("want the definition error")
	}
	if len(prov.UpdateContactPropertiesInputs) != 0 {
		t.Fatal("updated contacts before their property definition existed")
	}
}

// A Resend contact holds one milo_user_id. When Contacts of two Users share
// it, neither is written; the same User's Contacts sharing it is fine.
func TestContactProperties_SharedResendContactOfDifferentUsersIsLeftAlone(t *testing.T) {
	reader := &pagingReader{Reader: newReader(t,
		contact("a-user-1", "resend-shared", "1"),
		contact("b-user-2", "resend-shared", "2"), // on a later page
		contact("c-user-3", "resend-3", "3"),
		contact("d-user-3-copy", "resend-3", "3"),
	)}
	prov := &mockprovider.MockEmailProvider{}
	result, err := ContactProperties(context.Background(), ContactPropertiesOptions{Reader: reader, Provider: prov, Apply: true})
	if err != nil {
		t.Fatalf("ContactProperties: %v", err)
	}
	if result.Conflicts != 1 || result.Updated != 1 || result.Skipped != 2 {
		t.Fatalf("unexpected result %+v", result)
	}
	if len(prov.UpdateContactPropertiesInputs) != 1 || prov.UpdateContactPropertiesInputs[0].ContactId != "resend-3" {
		t.Fatalf("unexpected updates %+v", prov.UpdateContactPropertiesInputs)
	}
}
