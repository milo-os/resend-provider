package emailprovider

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// decodeBody decodes the single request of method a test expects.
func decodeBody(t *testing.T, log *requestLog, method string) any {
	t.Helper()
	var found []loggedRequest
	for _, req := range log.requests {
		if req.method == method {
			found = append(found, req)
		}
	}
	if len(found) != 1 {
		t.Fatalf("want one %s request, got %d", method, len(found))
	}
	var body any
	if err := json.Unmarshal(found[0].body, &body); err != nil {
		t.Fatalf("decoding %s body: %v", method, err)
	}
	return body
}

// A copy to a new address sends the old contact's choices in the create.
func TestCreateContact_CopySendsChoices(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			writeJSON(w, http.StatusOK, map[string]string{"id": "contact-new"})
			return
		}
		notFound(w)
	}))

	out, err := p.CreateContact(context.Background(), CreateContactInput{
		Email: newAddress, Unsubscribed: true,
		Topics:     []TopicSubscription{{ID: topicNews, Subscription: TopicOptOut}},
		Properties: map[string]string{MiloUserIDProperty: "user-1"},
	})
	if err != nil || out.Existing {
		t.Fatalf("CreateContact = %+v, %v", out, err)
	}
	body := decodeBody(t, &log, http.MethodPost).(map[string]any)
	topics, _ := json.Marshal(body["topics"])
	if body["unsubscribed"] != true || string(topics) != `[{"id":"topic-news","subscription":"opt_out"}]` {
		t.Fatalf("create body lacks the copied choices: %v", body)
	}
	if props, _ := body["properties"].(map[string]any); props[MiloUserIDProperty] != "user-1" {
		t.Fatalf("create body lacks properties: %v", body)
	}
}

func TestCreateContact_ExistingIsReported(t *testing.T) {
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"id": "contact-existing", "email": newAddress})
	})
	out, err := p.CreateContact(context.Background(), CreateContactInput{Email: newAddress, Unsubscribed: true})
	if err != nil || !out.Existing || out.ContactId != "contact-existing" {
		t.Fatalf("CreateContact = %+v, %v", out, err)
	}
}

// UpdateContact sends unsubscribed only to unsubscribe, never as false.
func TestUpdateContact_UnsubscribedOnlyEverTrue(t *testing.T) {
	for name, tc := range map[string]struct {
		unsubscribe bool
		want        any
	}{
		"unsubscribe": {true, true},
		"name only":   {false, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var log requestLog
			p := newTestProvider(t, log.wrap(t, func(w http.ResponseWriter, r *http.Request) {
				writeJSON(w, http.StatusOK, map[string]any{"data": map[string]string{"id": "c-1"}})
			}))
			if err := p.UpdateContact(context.Background(), UpdateContactInput{
				ContactId: "c-1", GivenName: "Given", Unsubscribe: tc.unsubscribe,
			}); err != nil {
				t.Fatalf("UpdateContact: %v", err)
			}
			body := decodeBody(t, &log, http.MethodPatch).(map[string]any)
			if body["unsubscribed"] != tc.want {
				t.Fatalf("unsubscribed = %v, want %v; body %v", body["unsubscribed"], tc.want, body)
			}
			if _, ok := body["topics"]; ok {
				t.Fatalf("update carries topics: %v", body)
			}
		})
	}
}

func TestContactTopics_ListFollowsPaginationAndUpdateSendsArray(t *testing.T) {
	var log requestLog
	p := newTestProvider(t, log.wrap(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			writeJSON(w, http.StatusOK, map[string]string{"object": "contact_topics", "id": topicNews})
			return
		}
		if r.URL.Query().Get("after") == "" {
			writeJSON(w, http.StatusOK, map[string]any{"has_more": true,
				"data": []map[string]string{{"id": topicNews, "subscription": TopicOptOut}}})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"has_more": false,
			"data": []map[string]string{{"id": topicTips, "subscription": TopicOptIn}}})
	}))

	topics, err := p.ListContactTopics(context.Background(), ListContactTopicsInput{ContactId: "c-1"})
	if err != nil || len(topics) != 2 || topics[0] != (TopicSubscription{ID: topicNews, Subscription: TopicOptOut}) {
		t.Fatalf("ListContactTopics = %+v, %v", topics, err)
	}
	if err := p.UpdateContactTopics(context.Background(), UpdateContactTopicsInput{
		ContactId: "c-1", Topics: []TopicSubscription{{ID: topicNews, Subscription: TopicOptOut}},
	}); err != nil {
		t.Fatalf("UpdateContactTopics: %v", err)
	}
	body, _ := json.Marshal(decodeBody(t, &log, http.MethodPatch))
	if string(body) != `[{"id":"topic-news","subscription":"opt_out"}]` {
		t.Fatalf("topics update body = %s", body)
	}
}

// The retry path relies on a missing old contact reading as NotFound.
func TestGetContact_NotFoundAndProperties(t *testing.T) {
	p := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/contacts/gone" {
			notFound(w)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"id": "c-1", "email": oldAddress, "unsubscribed": true,
			"properties": map[string]any{MiloUserIDProperty: "user-1", "count": 3}})
	})
	if _, err := p.GetContact(context.Background(), GetContactInput{ID: "gone"}); !apierrors.IsNotFound(err) {
		t.Fatalf("want NotFound, got %v", err)
	}
	out, err := p.GetContact(context.Background(), GetContactInput{ID: "c-1"})
	if err != nil || !out.Unsubscribed || out.Email != oldAddress ||
		len(out.Properties) != 1 || out.Properties[MiloUserIDProperty] != "user-1" {
		t.Fatalf("GetContact = %+v, %v", out, err)
	}
}
