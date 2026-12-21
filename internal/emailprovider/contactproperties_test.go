package emailprovider

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const testContactAddress = "person@example.test"

func userContact(name, userName string) notificationmiloapiscomv1alpha1.Contact {
	contact := notificationmiloapiscomv1alpha1.Contact{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "milo-system", Generation: 1},
		Spec: notificationmiloapiscomv1alpha1.ContactSpec{
			Email: testContactAddress, GivenName: "Given", FamilyName: "Family",
		},
		Status: notificationmiloapiscomv1alpha1.ContactStatus{ProviderID: "contact-old"},
	}
	if userName != "" {
		contact.Spec.SubjectRef = &notificationmiloapiscomv1alpha1.SubjectReference{
			APIGroup: "iam.miloapis.com", Kind: "User", Name: userName,
		}
	}
	return contact
}

// fakeContactsAPI answers the Resend contact and contact property endpoints.
type fakeContactsAPI struct {
	properties   []string
	createPropFn func(w http.ResponseWriter)
}

func (f *fakeContactsAPI) handle(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/contact-properties":
		data := make([]map[string]string, 0, len(f.properties))
		for _, key := range f.properties {
			data = append(data, map[string]string{"id": "prop-" + key, "key": key, "type": "string"})
		}
		writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data, "has_more": false})
	case r.Method == http.MethodPost && r.URL.Path == "/contact-properties":
		if f.createPropFn != nil {
			f.createPropFn(w)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"id": "prop-new", "object": "contact_property"})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/contacts/"):
		writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "missing"})
	case r.Method == http.MethodPost && r.URL.Path == "/contacts":
		writeJSON(w, http.StatusOK, map[string]string{"id": "contact-new", "object": "contact"})
	case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/contacts/"):
		writeJSON(w, http.StatusOK, map[string]any{"data": map[string]string{"id": "contact-new"}})
	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/contacts/"):
		writeJSON(w, http.StatusOK, map[string]any{"id": "contact-old", "object": "contact", "deleted": true})
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "unexpected " + r.Method + " " + r.URL.Path})
	}
}

func TestEnsureContactProperty_ExistingIsNotCreated(t *testing.T) {
	var log requestLog
	api := &fakeContactsAPI{properties: []string{"plan", MiloUserIDProperty}}
	p := newTestProvider(t, log.wrap(t, api.handle))

	if err := p.EnsureContactProperty(context.Background(), EnsureContactPropertyInput{Key: MiloUserIDProperty}); err != nil {
		t.Fatalf("EnsureContactProperty: %v", err)
	}
	if n := log.posts("/contact-properties"); n != 0 {
		t.Fatalf("created the property %d times; it already existed", n)
	}
}

func TestEnsureContactProperty_CreatesMissingStringProperty(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, (&fakeContactsAPI{}).handle))

	if err := p.EnsureContactProperty(context.Background(), EnsureContactPropertyInput{Key: MiloUserIDProperty}); err != nil {
		t.Fatalf("EnsureContactProperty: %v", err)
	}
	if n := log.posts("/contact-properties"); n != 1 {
		t.Fatalf("created the property %d times, want 1", n)
	}
	for _, req := range log.requests {
		if req.method != http.MethodPost {
			continue
		}
		var body map[string]any
		if err := json.Unmarshal(req.body, &body); err != nil {
			t.Fatalf("decoding body: %v", err)
		}
		if body["key"] != MiloUserIDProperty || body["type"] != "string" || body["fallback_value"] != "" {
			t.Fatalf("unexpected create body %s", req.body)
		}
	}
}

// When another process creates the key first, Resend refuses the create; the
// key being there afterwards counts as success.
func TestEnsureContactProperty_AlreadyExistsIsSuccess(t *testing.T) {
	api := &fakeContactsAPI{}
	api.createPropFn = func(w http.ResponseWriter) {
		api.properties = []string{MiloUserIDProperty}
		writeJSON(w, http.StatusConflict, map[string]any{"statusCode": 409, "name": "conflict", "message": "Property already exists"})
	}
	p := newTestProvider(t, api.handle)

	if err := p.EnsureContactProperty(context.Background(), EnsureContactPropertyInput{Key: MiloUserIDProperty}); err != nil {
		t.Fatalf("EnsureContactProperty: %v", err)
	}
}

func TestEnsureContactProperty_CreateFailureIsReturned(t *testing.T) {
	api := &fakeContactsAPI{createPropFn: func(w http.ResponseWriter) {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"statusCode": 500, "name": "error", "message": "boom"})
	}}
	p := newTestProvider(t, api.handle)

	if err := p.EnsureContactProperty(context.Background(), EnsureContactPropertyInput{Key: MiloUserIDProperty}); err == nil {
		t.Fatal("EnsureContactProperty succeeded; want the create error")
	}
}

// Opt-outs and topic choices belong to the person. No request this service
// makes to Resend's contact endpoints may carry unsubscribed or topics, so
// syncing a Contact can never subscribe anyone again.
func TestContactRequestsNeverCarrySubscriptionFields(t *testing.T) {
	var log requestLog
	api := &fakeContactsAPI{}
	p := newTestProvider(t, log.wrap(t, api.handle))
	svc := NewService(p, "from@example.com", "")
	ctx := context.Background()

	contact := userContact("user-1", "1234")
	if _, err := svc.CreateContactIdempotent(ctx, contact); err != nil {
		t.Fatalf("CreateContactIdempotent: %v", err)
	}
	if _, err := svc.UpdateContactIdempotent(ctx, contact, false); err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	if err := svc.SetContactProperties(ctx, "contact-new", contact); err != nil {
		t.Fatalf("SetContactProperties: %v", err)
	}

	writes := 0
	for _, req := range log.requests {
		if !strings.HasPrefix(req.path, "/contacts") || len(req.body) == 0 {
			continue
		}
		writes++
		var body map[string]any
		if err := json.Unmarshal(req.body, &body); err != nil {
			t.Fatalf("%s %s: decoding body: %v", req.method, req.path, err)
		}
		for _, field := range []string{"unsubscribed", "topics"} {
			if _, ok := body[field]; ok {
				t.Errorf("%s %s carries %q: %s", req.method, req.path, field, req.body)
			}
		}
	}
	if writes == 0 {
		t.Fatal("no contact request bodies were sent; the test checked nothing")
	}
}

// The property update carries only the contact ID and the properties.
func TestSetContactProperties_SendsPropertyOnlyUpdate(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, (&fakeContactsAPI{properties: []string{MiloUserIDProperty}}).handle))
	svc := NewService(p, "from@example.com", "")

	if err := svc.SetContactProperties(context.Background(), "contact-1", userContact("user-1", "1234")); err != nil {
		t.Fatalf("SetContactProperties: %v", err)
	}
	var patches []loggedRequest
	for _, req := range log.requests {
		if req.method == http.MethodPatch {
			patches = append(patches, req)
		}
	}
	if len(patches) != 1 || patches[0].path != "/contacts/contact-1" {
		t.Fatalf("want one PATCH /contacts/contact-1, got %+v", patches)
	}
	var body map[string]any
	if err := json.Unmarshal(patches[0].body, &body); err != nil {
		t.Fatalf("decoding body: %v", err)
	}
	want := map[string]any{"id": "contact-1", "properties": map[string]any{MiloUserIDProperty: "1234"}}
	got, _ := json.Marshal(body)
	wantJSON, _ := json.Marshal(want)
	if string(got) != string(wantJSON) {
		t.Fatalf("body = %s, want %s", got, wantJSON)
	}
}

// countingProvider counts property calls and can fail them.
type countingProvider struct {
	EmailProvider
	ensureCalls, updateCalls int
	ensureErr                error
	updated                  []UpdateContactPropertiesInput
	created                  CreateContactOutput
}

func (c *countingProvider) EnsureContactProperty(context.Context, EnsureContactPropertyInput) error {
	c.ensureCalls++
	return c.ensureErr
}

func (c *countingProvider) UpdateContactProperties(_ context.Context, in UpdateContactPropertiesInput) error {
	c.updateCalls++
	c.updated = append(c.updated, in)
	return nil
}

func (c *countingProvider) CreateContact(context.Context, CreateContactInput) (CreateContactOutput, error) {
	return c.created, nil
}

func TestCreateContactIdempotent_SetsMiloUserID(t *testing.T) {
	prov := &countingProvider{created: CreateContactOutput{ContactId: "contact-9"}}
	svc := NewService(prov, "from", "")

	out, err := svc.CreateContactIdempotent(context.Background(), userContact("user-1", "1234"))
	if err != nil {
		t.Fatalf("CreateContactIdempotent: %v", err)
	}
	if out.ContactId != "contact-9" {
		t.Fatalf("ContactId = %q", out.ContactId)
	}
	if len(prov.updated) != 1 || prov.updated[0].ContactId != "contact-9" ||
		prov.updated[0].Properties[MiloUserIDProperty] != "1234" || len(prov.updated[0].Properties) != 1 {
		t.Fatalf("unexpected property updates %+v", prov.updated)
	}
}

func TestSetContactProperties_NoUserSubjectMakesNoCalls(t *testing.T) {
	prov := &countingProvider{}
	svc := NewService(prov, "from", "")

	contact := userContact("other", "")
	if err := svc.SetContactProperties(context.Background(), "contact-1", contact); err != nil {
		t.Fatalf("SetContactProperties: %v", err)
	}
	contact.Spec.SubjectRef = &notificationmiloapiscomv1alpha1.SubjectReference{Kind: "Group", Name: "g"}
	if err := svc.SetContactProperties(context.Background(), "contact-1", contact); err != nil {
		t.Fatalf("SetContactProperties: %v", err)
	}
	if prov.ensureCalls != 0 || prov.updateCalls != 0 {
		t.Fatalf("made %d ensure and %d update calls, want none", prov.ensureCalls, prov.updateCalls)
	}
}

// The definition is checked once per process, and a failed check is retried.
func TestSetContactProperties_EnsuresDefinitionOnce(t *testing.T) {
	prov := &countingProvider{ensureErr: errors.New("resend down")}
	svc := NewService(prov, "from", "")
	ctx := context.Background()

	if err := svc.SetContactProperties(ctx, "contact-1", userContact("user-1", "1")); err == nil {
		t.Fatal("want the ensure error")
	}
	if prov.updateCalls != 0 {
		t.Fatalf("updated a contact before its property definition existed")
	}
	prov.ensureErr = nil
	// A copy of the Service shares what it has checked.
	copied := *svc
	for i, name := range []string{"1", "2", "3"} {
		if err := copied.SetContactProperties(ctx, "contact-"+name, userContact("user-"+name, name)); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if prov.ensureCalls != 2 {
		t.Fatalf("ensure called %d times, want 2 (one failure, one success)", prov.ensureCalls)
	}
	if prov.updateCalls != 3 {
		t.Fatalf("update called %d times, want 3", prov.updateCalls)
	}
}

// failingUpdateProvider fails property updates until told otherwise.
type failingUpdateProvider struct {
	countingProvider
	failUpdates bool
}

func (f *failingUpdateProvider) UpdateContactProperties(ctx context.Context, in UpdateContactPropertiesInput) error {
	if f.failUpdates {
		f.updateCalls++
		return errors.New("property does not exist")
	}
	return f.countingProvider.UpdateContactProperties(ctx, in)
}

// A failed update, such as one after someone deleted the definition, makes
// the next write check the definition again.
func TestSetContactProperties_FailedUpdateRechecksDefinition(t *testing.T) {
	prov := &failingUpdateProvider{failUpdates: true}
	svc := NewService(prov, "from", "")
	ctx := context.Background()

	if err := svc.SetContactProperties(ctx, "contact-1", userContact("user-1", "1")); err == nil {
		t.Fatal("want the update error")
	}
	prov.failUpdates = false
	if err := svc.SetContactProperties(ctx, "contact-1", userContact("user-1", "1")); err != nil {
		t.Fatalf("SetContactProperties: %v", err)
	}
	if prov.ensureCalls != 2 {
		t.Fatalf("ensure called %d times, want 2", prov.ensureCalls)
	}
}
