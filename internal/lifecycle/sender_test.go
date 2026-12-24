package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeEvents serves Resend's event definitions.
type fakeEvents struct {
	mu      sync.Mutex
	events  map[string]map[string]string
	creates []string
	// raceOn makes a create of this name fail as if another process had
	// created it first.
	raceOn string
}

func (f *fakeEvents) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodGet:
		data := make([]map[string]any, 0, len(f.events))
		for name, schema := range f.events {
			data = append(data, map[string]any{"id": "ev-" + name, "name": name, "schema": schema})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "has_more": false, "data": data})
	case http.MethodPost:
		var body struct {
			Name   string            `json:"name"`
			Schema map[string]string `json:"schema"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.creates = append(f.creates, body.Name)
		f.events[body.Name] = body.Schema
		if body.Name == f.raceOn {
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"statusCode": 409, "name": "conflict"})
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{"object": "event", "id": "ev-" + body.Name})
	}
}

func newEventsSender(t *testing.T, f *fakeEvents) *ResendSender {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	return NewResendSender("re_test", base, 1000, time.Second)
}

func TestEnsureDefinitions(t *testing.T) {
	f := &fakeEvents{
		events: map[string]map[string]string{
			EventSignedUp:       nil,
			EventAgentConnected: {"via": "number"}, // drifted
			// EventPaymentStepDone is missing.
		},
		raceOn: EventResourceCreated,
	}
	drift, err := newEventsSender(t, f).EnsureDefinitions(context.Background(), Catalog)
	if err != nil {
		t.Fatalf("EnsureDefinitions: %v", err)
	}
	if len(drift) != 1 || drift[0] != EventAgentConnected {
		t.Fatalf("drift = %v, want agent.connected", drift)
	}
	if !slices.Equal(f.creates, []string{EventResourceCreated, EventPaymentStepDone}) {
		t.Fatalf("creates = %v, want the two missing events", f.creates)
	}
	if f.events[EventPaymentStepDone]["via"] != "string" {
		t.Fatalf("payment_step.done created with schema %v", f.events[EventPaymentStepDone])
	}
	if f.events[EventAgentConnected]["via"] != "number" {
		t.Fatal("an existing definition was changed")
	}
	if f.events[EventResourceCreated]["kind"] != "string" {
		t.Fatalf("resource.created created with schema %v", f.events[EventResourceCreated])
	}
}

func TestEnsureDefinitions_CreateFailureIsReturned(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": []any{}})
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	if _, err := NewResendSender("re_test", base, 1000, time.Second).EnsureDefinitions(context.Background(), Catalog); err == nil {
		t.Fatal("want an error")
	}
}

func TestPlanCall(t *testing.T) {
	for _, tc := range []struct {
		call    Call
		event   string
		key     string
		payload map[string]any
	}{
		{Call{Type: "track", Event: "Default Payment Method Saved"}, EventPaymentStepDone, "once", map[string]any{"via": "card"}},
		{Call{Type: "track", Event: "Invitation Accepted"}, EventPaymentStepDone, "once", map[string]any{"via": "invitation"}},
		{Call{Type: "track", Event: "Invoice Terms Applied"}, EventPaymentStepDone, "once", map[string]any{"via": "invoice_terms"}},
		{Call{Type: "track", Event: "Signed Up"}, EventSignedUp, "once", nil},
		{Call{Type: "track", Event: "datumctl Used"}, EventAgentConnected, "once", map[string]any{"via": "datumctl"}},
		{Call{Type: "track", Event: "MCP Used"}, EventAgentConnected, "once", map[string]any{"via": "mcp"}},
		{Call{Type: "track", Event: "Workload Deployed"}, EventResourceCreated, "kind:workload", map[string]any{"kind": "workload"}},
		{Call{Type: "track", Event: "DNS Zone Added"}, EventResourceCreated, "kind:dns_zone", map[string]any{"kind": "dns_zone"}},
		{Call{Type: "track", Event: "Network Load Balancer Added"}, EventResourceCreated, "kind:network_load_balancer",
			map[string]any{"kind": "network_load_balancer"}},
	} {
		plan, err := PlanCall(tc.call)
		if err != nil || plan.Event != tc.event || plan.DedupKey != tc.key {
			t.Errorf("PlanCall(%+v) = %+v, %v", tc.call, plan, err)
		}
		got, _ := json.Marshal(plan.Payload)
		want, _ := json.Marshal(tc.payload)
		if string(got) != string(want) {
			t.Errorf("%s payload = %s, want %s", tc.call.Event, got, want)
		}
	}
	for _, call := range []Call{{Type: "identify"}, {Type: "track", Event: "Contributor Added", UserID: "u"}} {
		if _, err := PlanCall(call); err == nil {
			t.Errorf("%+v was planned", call)
		}
	}
}

// Every catalog event has the schema its payloads use.
func TestCatalogCoversPayloads(t *testing.T) {
	schemas := map[string]map[string]string{}
	for _, def := range Catalog {
		schemas[def.Name] = def.Schema
	}
	for name := range tracks {
		plan, err := PlanCall(Call{Type: "track", Event: name, MessageID: "m"})
		if err != nil {
			t.Fatal(err)
		}
		schema, ok := schemas[plan.Event]
		if !ok {
			t.Fatalf("%s maps to %s, which is not in the catalog", name, plan.Event)
		}
		for field := range plan.Payload {
			if schema[field] != "string" {
				t.Errorf("%s payload field %s is not a string in the catalog", plan.Event, field)
			}
		}
	}
}

// Any 2xx means Resend took the event, even with a body that isn't JSON.
func TestSend_UndecodableSuccessBodyCountsAsSent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("not json"))
	}))
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	err := NewResendSender("re_test", base, 1000, time.Second).Send(context.Background(),
		SendInput{Event: EventSignedUp, ContactID: "c-1", IdempotencyKey: "k"})
	if err != nil {
		t.Fatalf("got %v, want nil", err)
	}
}

// A request cancelled while waiting for the intake's share of the limit
// never reached Resend.
func TestSend_CancelledWhileWaitingIsNotSent(t *testing.T) {
	sender := NewResendSender("re_test", &url.URL{Scheme: "http", Host: "127.0.0.1:1", Path: "/"}, 0.001, time.Hour)
	sender.limiter.Allow() // use up the burst
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := sender.Send(ctx, SendInput{Event: EventSignedUp, ContactID: "c-1"})
	if !errors.Is(err, ErrNotSent) {
		t.Fatalf("got %v, want ErrNotSent", err)
	}
}

func TestContactEmail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/contacts/c-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "c-1", "email": "person@example.test"})
		case "/contacts/c-gone":
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"statusCode": 404, "name": "not_found", "message": "person@example.test"})
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	sender := NewResendSender("re_test", base, 1000, time.Second)
	ctx := context.Background()
	if got, err := sender.ContactEmail(ctx, "c-1"); err != nil || got != "person@example.test" {
		t.Fatalf("c-1: %q, %v", got, err)
	}
	if _, err := sender.ContactEmail(ctx, "c-gone"); !errors.Is(err, ErrContactNotFound) {
		t.Fatalf("c-gone: %v", err)
	}
	_, err := sender.ContactEmail(ctx, "c-broken")
	if err == nil || errors.Is(err, ErrContactNotFound) || strings.Contains(err.Error(), "@") {
		t.Fatalf("c-broken: %v", err)
	}
}
