package emailprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	oldAddress = "old-address@example.test"
	newAddress = "new-address@example.test"
	topicNews  = "topic-news"
	topicTips  = "topic-tips"
)

type fakeContact struct {
	id, email    string
	first, last  string
	unsubscribed bool
	properties   map[string]string
	topics       map[string]string
}

// statefulResend is a fake of Resend's contact API that keeps contacts,
// fails chosen calls, and records any write that subscribes a contact that
// had opted out.
type statefulResend struct {
	mu       sync.Mutex
	contacts map[string]*fakeContact
	nextID   int
	// fail makes the next n calls to a "METHOD kind" fail with 500. Kinds are
	// get, create, update, delete, list-topics and update-topics.
	fail map[string]int
	// failNth makes only the nth call to a "METHOD kind" fail, counting from 1.
	failNth map[string]int
	counts  map[string]int
	// calls lists every call as "METHOD kind", in order.
	calls []string
	// resubscribed lists writes that set unsubscribed=false or moved a topic
	// from opt_out to opt_in.
	resubscribed []string
}

func newStatefulResend() *statefulResend {
	return &statefulResend{contacts: map[string]*fakeContact{}, fail: map[string]int{},
		failNth: map[string]int{}, counts: map[string]int{}}
}

func (f *statefulResend) add(c *fakeContact) {
	if c.topics == nil {
		c.topics = map[string]string{}
	}
	for _, id := range []string{topicNews, topicTips} {
		if _, ok := c.topics[id]; !ok {
			c.topics[id] = TopicOptIn
		}
	}
	if c.properties == nil {
		c.properties = map[string]string{}
	}
	f.contacts[c.id] = c
}

func (f *statefulResend) find(idOrEmail string) *fakeContact {
	if c, ok := f.contacts[idOrEmail]; ok {
		return c
	}
	for _, c := range f.contacts {
		if strings.EqualFold(c.email, idOrEmail) {
			return c
		}
	}
	return nil
}

func (f *statefulResend) byEmail(email string) *fakeContact {
	for _, c := range f.contacts {
		if strings.EqualFold(c.email, email) {
			return c
		}
	}
	return nil
}

func notFound(w http.ResponseWriter) {
	writeJSON(w, http.StatusNotFound, map[string]any{"statusCode": 404, "name": "not_found", "message": "Contact not found"})
}

func (f *statefulResend) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	rest := strings.TrimPrefix(r.URL.Path, "/contacts")
	rest = strings.TrimPrefix(rest, "/")
	id, sub, _ := strings.Cut(rest, "/")
	kind := map[string]string{
		http.MethodGet + "": "get", http.MethodPost + "": "create", http.MethodPatch + "": "update",
		http.MethodDelete + "": "delete", http.MethodGet + "topics": "list-topics", http.MethodPatch + "topics": "update-topics",
	}[r.Method+sub]
	if r.URL.Path == "/contact-properties" {
		writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": []map[string]string{{"id": "p", "key": MiloUserIDProperty}}})
		return
	}
	call := r.Method + " " + kind
	f.calls = append(f.calls, call)
	f.counts[call]++
	if f.fail[call] > 0 || f.failNth[call] == f.counts[call] {
		if f.fail[call] > 0 {
			f.fail[call]--
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"statusCode": 500, "name": "internal_server_error", "message": "injected"})
		return
	}

	switch kind {
	case "get":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		props := map[string]any{}
		for k, v := range c.properties {
			props[k] = v
		}
		writeJSON(w, http.StatusOK, map[string]any{"id": c.id, "email": c.email, "unsubscribed": c.unsubscribed, "properties": props})
	case "create":
		var body struct {
			Email        string            `json:"email"`
			FirstName    string            `json:"first_name"`
			LastName     string            `json:"last_name"`
			Unsubscribed bool              `json:"unsubscribed"`
			Properties   map[string]string `json:"properties"`
			Topics       []struct {
				ID           string `json:"id"`
				Subscription string `json:"subscription"`
			} `json:"topics"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if f.byEmail(body.Email) != nil {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"statusCode": 422, "name": "validation_error", "message": "Contact already exists"})
			return
		}
		f.nextID++
		c := &fakeContact{id: fmt.Sprintf("contact-%d", f.nextID), email: body.Email, first: body.FirstName,
			last: body.LastName, unsubscribed: body.Unsubscribed, properties: body.Properties, topics: map[string]string{}}
		for _, t := range body.Topics {
			c.topics[t.ID] = t.Subscription
		}
		f.add(c)
		writeJSON(w, http.StatusOK, map[string]string{"object": "contact", "id": c.id})
	case "update":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if v, ok := body["unsubscribed"]; ok {
			if v == false && c.unsubscribed {
				f.resubscribed = append(f.resubscribed, "unsubscribed=false on "+c.id)
			}
			c.unsubscribed = v == true
		}
		if v, ok := body["first_name"].(string); ok {
			c.first = v
		}
		if v, ok := body["last_name"].(string); ok {
			c.last = v
		}
		if props, ok := body["properties"].(map[string]any); ok {
			for k, v := range props {
				c.properties[k] = fmt.Sprint(v)
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"data": map[string]string{"id": c.id}})
	case "delete":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		delete(f.contacts, c.id)
		writeJSON(w, http.StatusOK, map[string]any{"object": "contact", "id": c.id, "deleted": true})
	case "list-topics":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		data := []map[string]string{}
		for _, t := range []string{topicNews, topicTips} {
			data = append(data, map[string]string{"id": t, "name": t, "subscription": c.topics[t]})
		}
		writeJSON(w, http.StatusOK, map[string]any{"object": "list", "has_more": false, "data": data})
	case "update-topics":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		var body []struct {
			ID           string `json:"id"`
			Subscription string `json:"subscription"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		for _, t := range body {
			if t.Subscription == TopicOptIn && c.topics[t.ID] == TopicOptOut {
				f.resubscribed = append(f.resubscribed, "opt_in "+t.ID+" on "+c.id)
			}
			c.topics[t.ID] = t.Subscription
		}
		writeJSON(w, http.StatusOK, map[string]string{"object": "contact_topics", "id": c.id})
	default:
		notFound(w)
	}
}

// optedOutContact is the person's contact before the change: unsubscribed,
// opted out of news, with a property another system set.
func optedOutContact() *fakeContact {
	return &fakeContact{
		id: "contact-old", email: oldAddress, first: "Given", last: "Family", unsubscribed: true,
		properties: map[string]string{MiloUserIDProperty: "user-1", "plan": "pro"},
		topics:     map[string]string{topicNews: TopicOptOut, topicTips: TopicOptIn},
	}
}

func movedContact() notificationmiloapiscomv1alpha1.Contact {
	c := userContact("user-1", "user-1")
	c.Spec.Email = newAddress
	c.Status.ProviderID = "contact-old"
	return c
}

func newStatefulService(t *testing.T, api *statefulResend) *Service {
	t.Helper()
	return NewService(newTestProvider(t, api.handle), "from@example.com", "")
}

// assertKeepsChoices checks that the contact for the new address carries the
// old contact's opt-outs and properties, and that nothing subscribed anyone.
func assertKeepsChoices(t *testing.T, api *statefulResend, id string) {
	t.Helper()
	api.mu.Lock()
	defer api.mu.Unlock()
	if len(api.resubscribed) > 0 {
		t.Fatalf("a write subscribed someone who had opted out: %v", api.resubscribed)
	}
	c := api.contacts[id]
	if c == nil || !strings.EqualFold(c.email, newAddress) {
		t.Fatalf("no contact %s for the new address; contacts: %+v", id, api.contacts)
	}
	if !c.unsubscribed {
		t.Errorf("new contact is subscribed; the person had unsubscribed")
	}
	if c.topics[topicNews] != TopicOptOut {
		t.Errorf("new contact news topic = %q, want opt_out", c.topics[topicNews])
	}
	if c.topics[topicTips] != TopicOptIn {
		t.Errorf("new contact tips topic = %q, want opt_in", c.topics[topicTips])
	}
	if c.properties[MiloUserIDProperty] != "user-1" || c.properties["plan"] != "pro" {
		t.Errorf("new contact properties = %v, want milo_user_id and plan copied", c.properties)
	}
}

// everyContactUnsubscribed reports whether every contact the fake holds is
// unsubscribed, which must hold after any failure partway through a move of
// an unsubscribed person.
func everyContactUnsubscribed(api *statefulResend) bool {
	api.mu.Lock()
	defer api.mu.Unlock()
	for _, c := range api.contacts {
		if !c.unsubscribed || c.topics[topicNews] != TopicOptOut {
			return false
		}
	}
	return len(api.contacts) > 0
}

func TestUpdateContact_AddressChangeKeepsChoices(t *testing.T) {
	api := newStatefulResend()
	api.add(optedOutContact())
	svc := newStatefulService(t, api)

	out, err := svc.UpdateContactIdempotent(context.Background(), movedContact(), true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	assertKeepsChoices(t, api, out.ContactId)
	if _, ok := api.contacts["contact-old"]; ok {
		t.Fatal("old contact was not deleted")
	}
	// The old contact is deleted last.
	if last := api.calls[len(api.calls)-1]; last != "DELETE delete" {
		t.Fatalf("last call = %q, want the delete; calls: %v", last, api.calls)
	}
}

// Another Contact still uses the old Resend contact: the choices are copied
// and the old contact is kept.
func TestUpdateContact_AddressChangeKeepsSharedOldContact(t *testing.T) {
	api := newStatefulResend()
	api.add(optedOutContact())
	svc := newStatefulService(t, api)

	out, err := svc.UpdateContactIdempotent(context.Background(), movedContact(), false)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	assertKeepsChoices(t, api, out.ContactId)
	if _, ok := api.contacts["contact-old"]; !ok {
		t.Fatal("old contact was deleted although another Contact uses it")
	}
}

// Each step can fail. After any failure, every contact the person has is
// still unsubscribed, and the retry finishes the move with the choices kept.
func TestUpdateContact_FailureAtEachStepIsSafeAndRetryable(t *testing.T) {
	for _, step := range []string{
		"GET get", "GET list-topics", "POST create", "DELETE delete",
	} {
		t.Run(step, func(t *testing.T) {
			api := newStatefulResend()
			api.add(optedOutContact())
			api.fail[step] = 1
			svc := newStatefulService(t, api)
			ctx := context.Background()

			if _, err := svc.UpdateContactIdempotent(ctx, movedContact(), true); err == nil {
				t.Fatalf("want an error when %s fails", step)
			}
			if !everyContactUnsubscribed(api) {
				t.Fatalf("after %s failed, a contact is subscribed: %+v", step, api.contacts)
			}
			if _, ok := api.contacts["contact-old"]; !ok {
				t.Fatalf("old contact was deleted although %s failed", step)
			}

			// The reconcile retries with the Contact still pointing at the
			// old contact.
			out, err := svc.UpdateContactIdempotent(ctx, movedContact(), true)
			if err != nil {
				t.Fatalf("retry: %v", err)
			}
			assertKeepsChoices(t, api, out.ContactId)
			if _, ok := api.contacts["contact-old"]; ok {
				t.Fatal("old contact was not deleted on retry")
			}
			if len(api.contacts) != 1 {
				t.Fatalf("want one contact after the retry, got %+v", api.contacts)
			}
		})
	}
}

// A crash after the old contact is deleted but before the Contact records the
// new ID: the retry finds the old contact gone and the new one already
// holding the choices.
func TestUpdateContact_RetryAfterOldDeletedKeepsChoices(t *testing.T) {
	api := newStatefulResend()
	api.add(optedOutContact())
	svc := newStatefulService(t, api)
	ctx := context.Background()

	first, err := svc.UpdateContactIdempotent(ctx, movedContact(), true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	// The status write is lost, so the Contact still names the old contact.
	second, err := svc.UpdateContactIdempotent(ctx, movedContact(), true)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if second.ContactId != first.ContactId {
		t.Fatalf("retry returned %s, want %s", second.ContactId, first.ContactId)
	}
	assertKeepsChoices(t, api, second.ContactId)
}

// The new address already has a subscribed contact. The person's opt-outs
// are added to it, and its own opt-outs are never undone.
func TestUpdateContact_ExistingContactForNewAddressGetsOptOuts(t *testing.T) {
	api := newStatefulResend()
	api.add(optedOutContact())
	api.add(&fakeContact{id: "contact-existing", email: newAddress,
		topics: map[string]string{topicNews: TopicOptIn, topicTips: TopicOptIn}})
	svc := newStatefulService(t, api)

	out, err := svc.UpdateContactIdempotent(context.Background(), movedContact(), true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	if out.ContactId != "contact-existing" {
		t.Fatalf("ContactId = %s, want contact-existing", out.ContactId)
	}
	assertKeepsChoices(t, api, out.ContactId)
}

func TestUpdateContact_ExistingContactKeepsItsOwnOptOuts(t *testing.T) {
	api := newStatefulResend()
	old := optedOutContact()
	old.unsubscribed = false
	old.topics = map[string]string{topicNews: TopicOptIn, topicTips: TopicOptIn}
	api.add(old)
	api.add(&fakeContact{id: "contact-existing", email: newAddress, unsubscribed: true,
		topics: map[string]string{topicNews: TopicOptOut, topicTips: TopicOptIn}})
	svc := newStatefulService(t, api)

	if _, err := svc.UpdateContactIdempotent(context.Background(), movedContact(), true); err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	c := api.contacts["contact-existing"]
	if !c.unsubscribed || c.topics[topicNews] != TopicOptOut || len(api.resubscribed) > 0 {
		t.Fatalf("existing contact was subscribed: %+v, writes %v", c, api.resubscribed)
	}
}

// Writes to an existing contact for the new address can fail too; the old
// contact stays until they succeed.
func TestUpdateContact_ExistingContactWriteFailureKeepsOldContact(t *testing.T) {
	for _, tc := range []struct {
		step string
		nth  int
	}{
		// The first topic list reads the old contact, the second the
		// existing one.
		{"GET list-topics", 2},
		{"PATCH update-topics", 1},
		{"PATCH update", 1},
	} {
		t.Run(tc.step, func(t *testing.T) {
			api := newStatefulResend()
			api.add(optedOutContact())
			api.add(&fakeContact{id: "contact-existing", email: newAddress})
			api.failNth[tc.step] = tc.nth
			svc := newStatefulService(t, api)
			ctx := context.Background()

			if _, err := svc.UpdateContactIdempotent(ctx, movedContact(), true); err == nil {
				t.Fatalf("want an error when %s fails", tc.step)
			}
			if _, ok := api.contacts["contact-old"]; !ok {
				t.Fatalf("old contact was deleted although %s failed", tc.step)
			}
			out, err := svc.UpdateContactIdempotent(ctx, movedContact(), true)
			if err != nil {
				t.Fatalf("retry: %v", err)
			}
			assertKeepsChoices(t, api, out.ContactId)
		})
	}
}

// The address is unchanged, such as for a name change: the contact is
// updated in place, keeping everything, and nothing is created or deleted.
func TestUpdateContact_SameAddressUpdatesInPlace(t *testing.T) {
	api := newStatefulResend()
	api.add(optedOutContact())
	svc := newStatefulService(t, api)

	contact := movedContact()
	contact.Spec.Email = strings.ToUpper(oldAddress)
	contact.Spec.GivenName = "Renamed"
	out, err := svc.UpdateContactIdempotent(context.Background(), contact, true)
	if err != nil {
		t.Fatalf("UpdateContactIdempotent: %v", err)
	}
	if out.ContactId != "contact-old" {
		t.Fatalf("ContactId = %s, want contact-old", out.ContactId)
	}
	c := api.contacts["contact-old"]
	if c == nil || c.first != "Renamed" || !c.unsubscribed || c.topics[topicNews] != TopicOptOut {
		t.Fatalf("contact not updated in place with choices kept: %+v", c)
	}
	for _, call := range api.calls {
		if call == "POST create" || call == "DELETE delete" || call == "PATCH update-topics" {
			t.Fatalf("same-address update made a %s call: %v", call, api.calls)
		}
	}
}

func TestUpdateContact_UnreadableOldContactChangesNothing(t *testing.T) {
	api := newStatefulResend()
	api.add(optedOutContact())
	api.fail["GET get"] = 1
	svc := newStatefulService(t, api)

	_, err := svc.UpdateContactIdempotent(context.Background(), movedContact(), true)
	if err == nil || apierrors.IsNotFound(err) {
		t.Fatalf("want a non-NotFound error, got %v", err)
	}
	if len(api.contacts) != 1 {
		t.Fatalf("contacts changed after a failed read: %+v", api.contacts)
	}
}
