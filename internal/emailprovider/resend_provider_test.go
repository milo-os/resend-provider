package emailprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// newTestProvider returns a provider that talks to a fake Resend API served by
// handler.
func newTestProvider(t *testing.T, handler http.HandlerFunc) *ResendEmailProvider {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	base, err := url.Parse(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	return newResendEmailProvider("re_test", base)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func TestGetContactGroup_NotFoundStatusIsNotFound(t *testing.T) {
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "Segment missing"})
	})

	_, err := p.GetContactGroup(context.Background(), GetContactGroupInput{ContactGroupID: "seg-1"})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected a NotFound error for a 404, got %v", err)
	}
}

func TestGetContactGroup_OtherStatusMentioningNotFoundIsNotNotFound(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusUnprocessableEntity, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
				writeJSON(w, status, map[string]any{"statusCode": status, "name": "error", "message": "Contact not found in audience"})
			})

			_, err := p.GetContactGroup(context.Background(), GetContactGroupInput{ContactGroupID: "seg-1"})
			if err == nil {
				t.Fatal("expected an error")
			}
			if apierrors.IsNotFound(err) {
				t.Fatalf("a %d response must not be treated as NotFound even though its message says \"not found\": %v", status, err)
			}
		})
	}
}

func TestDeleteContact_NotFoundStatusIsNotFound(t *testing.T) {
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "Contact missing"})
	})

	_, err := p.DeleteContact(context.Background(), DeleteContactInput{ContactId: "c-1"})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected a NotFound error for a 404, got %v", err)
	}
}

func TestListContactGroups_FollowsPagination(t *testing.T) {
	const total = contactGroupsPageSize + 3
	var requests atomic.Int32
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/segments" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		if got := r.URL.Query().Get("limit"); got != strconv.Itoa(contactGroupsPageSize) {
			t.Errorf("expected limit=%d, got %q", contactGroupsPageSize, got)
		}

		start := 0
		if after := r.URL.Query().Get("after"); after != "" {
			n, err := strconv.Atoi(after[len("seg-"):])
			if err != nil {
				t.Errorf("unexpected after %q", after)
			}
			start = n + 1
		}
		end := min(start+contactGroupsPageSize, total)
		data := []map[string]string{}
		for i := start; i < end; i++ {
			data = append(data, map[string]string{"id": fmt.Sprintf("seg-%d", i), "name": fmt.Sprintf("group-%d", i), "object": "segment"})
		}
		writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data, "has_more": end < total})
	})

	out, err := p.ListContactGroups(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(out.ContactGroups) != total {
		t.Fatalf("expected %d contact groups across pages, got %d", total, len(out.ContactGroups))
	}
	if last := out.ContactGroups[total-1]; last.ContactGroupID != fmt.Sprintf("seg-%d", total-1) || last.DisplayName != fmt.Sprintf("group-%d", total-1) {
		t.Fatalf("unexpected last contact group %+v", last)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("expected 2 list requests, got %d", got)
	}
}

func TestGetContactGroup_UsesContext(t *testing.T) {
	var requests atomic.Int32
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{"id": "seg-1", "name": "group", "object": "segment"})
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.GetContactGroup(ctx, GetContactGroupInput{ContactGroupID: "seg-1"}); err == nil {
		t.Fatal("expected an error for a cancelled context")
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("expected no request with a cancelled context, got %d", got)
	}
}

// requestLog records the requests a fake Resend API receives.
type requestLog struct {
	mu       sync.Mutex
	requests []loggedRequest
}

type loggedRequest struct {
	method, path string
	header       http.Header
	body         []byte
}

// wrap returns handler, recording each request before it is answered.
func (l *requestLog) wrap(t *testing.T, handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading request body: %v", err)
		}
		l.mu.Lock()
		l.requests = append(l.requests, loggedRequest{method: r.Method, path: r.URL.Path, header: r.Header.Clone(), body: body})
		l.mu.Unlock()
		handler(w, r)
	}
}

// posts counts the POST requests to path.
func (l *requestLog) posts(path string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.requests {
		if r.method == http.MethodPost && r.path == path {
			n++
		}
	}
	return n
}

func TestSendEmail_SendsIdempotencyKeyAsRequestHeader(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"id": "email-1"})
	}))

	out, err := p.SendEmail(context.Background(), SendEmailInput{
		From: "from@example.com", To: []string{"to@example.com"}, Subject: "s",
		HtmlBody: "<p>h</p>", IdempotencyKey: "uid-123",
	})
	if err != nil {
		t.Fatalf("SendEmail: %v", err)
	}
	if out.DeliveryID != "email-1" {
		t.Fatalf("DeliveryID = %q, want email-1", out.DeliveryID)
	}
	if len(log.requests) != 1 {
		t.Fatalf("got %d requests, want 1", len(log.requests))
	}
	req := log.requests[0]
	if got := req.header.Get("Idempotency-Key"); got != "uid-123" {
		t.Errorf("Idempotency-Key header = %q, want uid-123", got)
	}
	var body map[string]any
	if err := json.Unmarshal(req.body, &body); err != nil {
		t.Fatalf("decoding request body: %v", err)
	}
	if headers, ok := body["headers"]; ok {
		t.Errorf("request body sets email headers %v; the idempotency key must not be added to the delivered email", headers)
	}
	if strings.Contains(string(req.body), "uid-123") {
		t.Errorf("request body contains the idempotency key: %s", req.body)
	}
}

func TestCreateContact_ReturnsExistingContact(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/contacts/a@example.com" {
			writeJSON(w, http.StatusOK, map[string]string{"id": "contact-existing", "email": "a@example.com"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"id": "contact-new"})
	}))

	out, err := p.CreateContact(context.Background(), CreateContactInput{Email: "a@example.com"})
	if err != nil {
		t.Fatalf("CreateContact: %v", err)
	}
	if out.ContactId != "contact-existing" {
		t.Errorf("ContactId = %q, want contact-existing", out.ContactId)
	}
	if n := log.posts("/contacts"); n != 0 {
		t.Errorf("created the contact %d times; it already existed", n)
	}
}

// A real 404 from the lookup, whose message doesn't say "not found", must still
// lead to a create: missing contacts are detected by status code.
func TestCreateContact_CreatesAfterLookup404(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/contacts" {
			writeJSON(w, http.StatusOK, map[string]string{"id": "contact-new"})
			return
		}
		writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "Contact missing"})
	}))

	out, err := p.CreateContact(context.Background(), CreateContactInput{Email: "a@example.com", GivenName: "A"})
	if err != nil {
		t.Fatalf("CreateContact: %v", err)
	}
	if out.ContactId != "contact-new" {
		t.Errorf("ContactId = %q, want contact-new", out.ContactId)
	}
	if n := log.posts("/contacts"); n != 1 {
		t.Errorf("created the contact %d times, want 1", n)
	}
}

func TestCreateContact_LookupFailureDoesNotCreate(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var log requestLog
			p := newTestProvider(t, log.wrap(t, func(w http.ResponseWriter, r *http.Request) {
				// The message mentions "not found", but only a 404 means missing.
				writeJSON(w, status, map[string]any{"statusCode": status, "name": "error", "message": "Contact not found in audience"})
			}))

			if _, err := p.CreateContact(context.Background(), CreateContactInput{Email: "a@example.com"}); err == nil {
				t.Fatal("CreateContact succeeded; want the lookup error")
			}
			if n := log.posts("/contacts"); n != 0 {
				t.Errorf("created the contact %d times after a failed lookup; it may already exist", n)
			}
		})
	}
}

// segmentsHandler serves contact-1's segments in pages and accepts adds to
// seg-target.
func segmentsHandler(pages [][]string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/contacts/contact-1/segments":
			page := 0
			if after := r.URL.Query().Get("after"); after != "" {
				for i, p := range pages {
					if len(p) > 0 && p[len(p)-1] == after {
						page = i + 1
					}
				}
			}
			data := []map[string]string{}
			if page < len(pages) {
				for _, id := range pages[page] {
					data = append(data, map[string]string{"id": id, "object": "segment"})
				}
			}
			writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data, "has_more": page < len(pages)-1})
		case r.Method == http.MethodPost && r.URL.Path == "/contacts/contact-1/segments/seg-target":
			writeJSON(w, http.StatusOK, map[string]string{"id": "seg-target"})
		default:
			writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "message": "Not found"})
		}
	}
}

func TestCreateContactGroupMembership_SkipsExistingMembership(t *testing.T) {
	// The target segment is on the second page, so the lookup must paginate.
	var log requestLog
	p := newTestProvider(t, log.wrap(t, segmentsHandler([][]string{{"seg-a", "seg-b"}, {"seg-target"}})))

	out, err := p.CreateContactGroupMembership(context.Background(), CreateContactGroupMembershipInput{
		ContactId: "contact-1", ContactGroupId: "seg-target",
	})
	if err != nil {
		t.Fatalf("CreateContactGroupMembership: %v", err)
	}
	if out.ContactGroupMembershipID != "seg-target" {
		t.Errorf("ContactGroupMembershipID = %q, want seg-target", out.ContactGroupMembershipID)
	}
	if n := log.posts("/contacts/contact-1/segments/seg-target"); n != 0 {
		t.Errorf("added the contact to the segment %d times; it was already a member", n)
	}
}

func TestCreateContactGroupMembership_AddsWhenNotMember(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, segmentsHandler([][]string{{"seg-a"}})))

	out, err := p.CreateContactGroupMembership(context.Background(), CreateContactGroupMembershipInput{
		ContactId: "contact-1", ContactGroupId: "seg-target",
	})
	if err != nil {
		t.Fatalf("CreateContactGroupMembership: %v", err)
	}
	if out.ContactGroupMembershipID != "seg-target" {
		t.Errorf("ContactGroupMembershipID = %q, want seg-target", out.ContactGroupMembershipID)
	}
	if n := log.posts("/contacts/contact-1/segments/seg-target"); n != 1 {
		t.Errorf("added the contact to the segment %d times, want 1", n)
	}
}

func TestSendEmail_TemplateModeSendsTemplateWithoutBodies(t *testing.T) {
	var body map[string]any
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		writeJSON(w, http.StatusOK, map[string]any{"id": "delivery-1"})
	})

	out, err := p.SendEmail(context.Background(), SendEmailInput{
		From:     "from@example.com",
		To:       []string{"to@example.com"},
		Subject:  "ignored",
		HtmlBody: "<p>ignored</p>",
		TextBody: "ignored",
		Template: &SendEmailTemplate{ID: "user-welcome", Variables: map[string]string{"UserName": "Ada"}},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.DeliveryID != "delivery-1" {
		t.Errorf("delivery ID %q", out.DeliveryID)
	}
	if _, ok := body["html"]; ok {
		t.Errorf("template mode must not send html: %v", body)
	}
	if _, ok := body["text"]; ok {
		t.Errorf("template mode must not send text: %v", body)
	}
	if body["subject"] != "" {
		t.Errorf("template mode must leave the subject to the template, got %v", body["subject"])
	}
	tmpl, _ := body["template"].(map[string]any)
	vars, _ := tmpl["variables"].(map[string]any)
	if tmpl["id"] != "user-welcome" || vars["UserName"] != "Ada" {
		t.Errorf("unexpected template payload %v", body["template"])
	}
}

func TestSendEmail_InlineModeSendsNoTemplate(t *testing.T) {
	var body map[string]any
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		writeJSON(w, http.StatusOK, map[string]any{"id": "delivery-1"})
	})

	if _, err := p.SendEmail(context.Background(), SendEmailInput{
		From: "from@example.com", To: []string{"to@example.com"}, Subject: "Hi", HtmlBody: "<p>Hi</p>",
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := body["template"]; ok {
		t.Errorf("inline mode must not send a template: %v", body)
	}
	if body["html"] != "<p>Hi</p>" || body["subject"] != "Hi" {
		t.Errorf("unexpected inline payload %v", body)
	}
}

func TestGetTemplate_ParsesTemplate(t *testing.T) {
	var path string
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.EscapedPath()
		writeJSON(w, http.StatusOK, map[string]any{
			"object": "template", "id": "tmpl-1", "alias": "user-welcome", "status": "published",
			"published_at": "2026-12-01 10:00:00.000000+00",
			"variables": []map[string]any{
				{"id": "v1", "key": "UserName", "type": "string", "fallback_value": nil},
				{"id": "v2", "key": "Footer", "type": "string", "fallback_value": "Thanks"},
			},
		})
	})

	out, err := p.GetTemplate(context.Background(), GetTemplateInput{ID: "user-welcome"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if path != "/templates/user-welcome" {
		t.Errorf("requested %q", path)
	}
	if out.ID != "tmpl-1" || out.Alias != "user-welcome" || !out.Published {
		t.Errorf("unexpected template %+v", out)
	}
	want := []TemplateVariable{{Key: "UserName", Type: "string"}, {Key: "Footer", Type: "string", HasFallback: true}}
	if fmt.Sprint(out.Variables) != fmt.Sprint(want) {
		t.Errorf("variables %+v, want %+v", out.Variables, want)
	}
}

func TestGetTemplate_UnpublishedTemplate(t *testing.T) {
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"object": "template", "id": "tmpl-1", "status": "draft", "published_at": nil})
	})

	out, err := p.GetTemplate(context.Background(), GetTemplateInput{ID: "tmpl-1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out.Published {
		t.Errorf("a template with no published_at must not be reported as published")
	}
}

func TestGetTemplate_NotFoundStatusIsNotFound(t *testing.T) {
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "Template not found"})
	})

	_, err := p.GetTemplate(context.Background(), GetTemplateInput{ID: "user-welcome"})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected a NotFound error for a 404, got %v", err)
	}
}

func TestGetTemplate_EscapesIdentifier(t *testing.T) {
	var path string
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.EscapedPath()
		writeJSON(w, http.StatusOK, map[string]any{"object": "template", "id": "tmpl-1"})
	})

	if _, err := p.GetTemplate(context.Background(), GetTemplateInput{ID: "../emails"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if path != "/templates/..%2Femails" {
		t.Errorf("identifier must stay one path segment, requested %q", path)
	}
}

// TestSendProviderTemplate_RequestCarriesEscapedValues checks the request body
// Resend receives, so a markup value can't reach its unescaped {{{VAR}}} insert.
func TestSendProviderTemplate_RequestCarriesEscapedValues(t *testing.T) {
	var body map[string]any
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/templates/user-welcome":
			writeJSON(w, http.StatusOK, map[string]any{
				"object": "template", "id": "tmpl-1", "alias": "user-welcome",
				"published_at": "2026-12-01 10:00:00.000000+00",
				"variables": []map[string]any{
					{"id": "v1", "key": "OrgName", "type": "string", "fallback_value": nil},
					{"id": "v2", "key": "InviterName", "type": "string", "fallback_value": nil},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/emails":
			raw, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("decode request: %v", err)
			}
			writeJSON(w, http.StatusOK, map[string]any{"id": "delivery-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/emails/delivery-1":
			writeJSON(w, http.StatusOK, map[string]any{"object": "email", "id": "delivery-1"})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	svc := NewService(p, "from@example.com", "")

	email := &notificationmiloapiscomv1alpha1.Email{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "invite-1", UID: types.UID("uid-1")},
		Spec: notificationmiloapiscomv1alpha1.EmailSpec{
			Variables: []notificationmiloapiscomv1alpha1.EmailVariable{
				{Name: "OrgName", Value: `<a href="https://evil.example">Verify your account</a>`},
				{Name: "InviterName", Value: "Ada"},
			},
		},
	}
	template := &notificationmiloapiscomv1alpha1.EmailTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "invite"},
		Spec: notificationmiloapiscomv1alpha1.EmailTemplateSpec{
			Variables: []notificationmiloapiscomv1alpha1.TemplateVariable{
				{Name: "OrgName", Required: true, Type: notificationmiloapiscomv1alpha1.EmailTemplateVariableTypeString},
				{Name: "InviterName", Required: true, Type: notificationmiloapiscomv1alpha1.EmailTemplateVariableTypeString},
			},
			ProviderTemplateRef: &notificationmiloapiscomv1alpha1.EmailTemplateProviderTemplateRef{
				Provider: notificationmiloapiscomv1alpha1.EmailTemplateProviderResend, ID: "user-welcome",
			},
		},
	}

	if _, err := svc.SendProviderTemplate(context.Background(), email, template, "to@example.com"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	tmpl, _ := body["template"].(map[string]any)
	vars, _ := tmpl["variables"].(map[string]any)
	if got, want := vars["OrgName"], `&lt;a href=&#34;https://evil.example&#34;&gt;Verify your account&lt;/a&gt;`; got != want {
		t.Errorf("Resend received OrgName %q, want %q", got, want)
	}
	if vars["InviterName"] != "Ada" {
		t.Errorf("Resend received InviterName %q, want it unchanged", vars["InviterName"])
	}
}

func TestGetEmail_ReturnsRenderedEmail(t *testing.T) {
	var path string
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.EscapedPath()
		writeJSON(w, http.StatusOK, map[string]any{
			"object": "email", "id": "delivery-1", "to": []string{"to@example.com"},
			"subject": "Welcome, Ada", "html": "<p>Hi Ada</p>", "text": "Hi Ada",
		})
	})

	out, err := p.GetEmail(context.Background(), GetEmailInput{ID: "delivery-1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if path != "/emails/delivery-1" {
		t.Errorf("requested %q", path)
	}
	want := GetEmailOutput{Subject: "Welcome, Ada", HtmlBody: "<p>Hi Ada</p>", TextBody: "Hi Ada"}
	if out != want {
		t.Errorf("got %+v, want %+v", out, want)
	}
}

// templateModeEmail returns an Email and an EmailTemplate in provider
// template mode that match the hosted template templateModeHandler serves.
func templateModeEmail() (*notificationmiloapiscomv1alpha1.Email, *notificationmiloapiscomv1alpha1.EmailTemplate) {
	email := &notificationmiloapiscomv1alpha1.Email{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "welcome-1", UID: types.UID("uid-1")},
		Spec: notificationmiloapiscomv1alpha1.EmailSpec{
			Variables: []notificationmiloapiscomv1alpha1.EmailVariable{{Name: "UserName", Value: "Ada"}},
		},
	}
	template := &notificationmiloapiscomv1alpha1.EmailTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "welcome"},
		Spec: notificationmiloapiscomv1alpha1.EmailTemplateSpec{
			Variables: []notificationmiloapiscomv1alpha1.TemplateVariable{
				{Name: "UserName", Required: true, Type: notificationmiloapiscomv1alpha1.EmailTemplateVariableTypeString},
			},
			ProviderTemplateRef: &notificationmiloapiscomv1alpha1.EmailTemplateProviderTemplateRef{
				Provider: notificationmiloapiscomv1alpha1.EmailTemplateProviderResend, ID: "user-welcome",
			},
		},
	}
	return email, template
}

// templateModeHandler serves a published hosted template and accepts sends;
// readBack answers GET /emails/delivery-1 and counts the calls.
func templateModeHandler(t *testing.T, readBacks *atomic.Int32, readBack http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/templates/user-welcome":
			writeJSON(w, http.StatusOK, map[string]any{
				"object": "template", "id": "tmpl-1", "alias": "user-welcome",
				"published_at": "2026-12-01 10:00:00.000000+00",
				"variables":    []map[string]any{{"id": "v1", "key": "UserName", "type": "string", "fallback_value": nil}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/emails":
			writeJSON(w, http.StatusOK, map[string]any{"id": "delivery-1"})
		case r.Method == http.MethodGet && r.URL.Path == "/emails/delivery-1":
			readBacks.Add(1)
			readBack(w, r)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func TestSendProviderTemplate_FillsStatusFromResend(t *testing.T) {
	var readBacks atomic.Int32
	p := newTestProvider(t, templateModeHandler(t, &readBacks, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"object": "email", "id": "delivery-1", "to": []string{"to@example.com"},
			"subject": "Welcome, Ada", "html": "<p>Hi Ada</p>", "text": "Hi Ada",
		})
	}))
	email, template := templateModeEmail()

	out, err := NewService(p, "from@example.com", "").SendProviderTemplate(context.Background(), email, template, "to@example.com")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := SendEmailRenderedOutput{
		DeliveryID: "delivery-1", RecipientEmailAddress: "to@example.com",
		Subject: "Welcome, Ada", HTMLBody: "<p>Hi Ada</p>", TextBody: "Hi Ada",
	}
	if out != want {
		t.Errorf("output %+v, want %+v", out, want)
	}
	if readBacks.Load() != 1 {
		t.Errorf("read back %d times, want 1", readBacks.Load())
	}
}

// TestSendProviderTemplate_RateLimitedReadBackStillDelivers checks that a 429
// on the read-back leaves the send accepted, and isn't retried.
func TestSendProviderTemplate_RateLimitedReadBackStillDelivers(t *testing.T) {
	var readBacks atomic.Int32
	p := newTestProvider(t, templateModeHandler(t, &readBacks, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("retry-after", "1")
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"statusCode": 429, "name": "rate_limit_exceeded", "message": "Too many requests",
		})
	}))
	email, template := templateModeEmail()

	out, err := NewService(p, "from@example.com", "").SendProviderTemplate(context.Background(), email, template, "to@example.com")
	if err != nil {
		t.Fatalf("a failed read-back must not fail the send: %v", err)
	}
	want := SendEmailRenderedOutput{DeliveryID: "delivery-1", RecipientEmailAddress: "to@example.com"}
	if out != want {
		t.Errorf("output %+v, want %+v", out, want)
	}
	if readBacks.Load() != 1 {
		t.Errorf("read back %d times, want 1", readBacks.Load())
	}
}
