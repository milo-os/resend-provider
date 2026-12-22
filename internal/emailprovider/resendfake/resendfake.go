// Package resendfake is a fake of Resend's contact API for tests. It keeps
// contacts, fails chosen calls, and records any write that subscribes a
// contact that had opted out.
package resendfake

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
)

// The topics every fake contact has, and their subscription values.
const (
	TopicNews   = "topic-news"
	TopicTips   = "topic-tips"
	topicOptIn  = "opt_in"
	topicOptOut = "opt_out"
)

// JSON fields of Resend's answers.
const (
	fieldMessage    = "message"
	fieldData       = "data"
	fieldName       = "name"
	fieldObject     = "object"
	fieldStatusCode = "statusCode"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Contact is a contact the fake holds.
type Contact struct {
	ID, Email    string
	First, Last  string
	Unsubscribed bool
	Properties   map[string]string
	Topics       map[string]string
}

// Resend is a fake of Resend's contact API. Lock Mu to read its fields while
// it serves.
type Resend struct {
	Mu       sync.Mutex
	Contacts map[string]*Contact
	nextID   int
	// Fail makes the next n calls to a "METHOD kind" fail with 500. Kinds are
	// get, create, update, delete, list-topics and update-topics.
	Fail map[string]int
	// FailNth makes only the nth call to a "METHOD kind" fail, counting from 1.
	FailNth map[string]int
	counts  map[string]int
	// Calls lists every call as "METHOD kind", in order.
	Calls []string
	// Resubscribed lists writes that set unsubscribed=false or moved a topic
	// from opt_out to opt_in.
	Resubscribed []string
}

// New returns an empty fake.
func New() *Resend {
	return &Resend{Contacts: map[string]*Contact{}, Fail: map[string]int{},
		FailNth: map[string]int{}, counts: map[string]int{}}
}

// Add stores a contact, giving it every topic, opted in unless set.
func (f *Resend) Add(c *Contact) {
	if c.Topics == nil {
		c.Topics = map[string]string{}
	}
	for _, id := range []string{TopicNews, TopicTips} {
		if _, ok := c.Topics[id]; !ok {
			c.Topics[id] = topicOptIn
		}
	}
	if c.Properties == nil {
		c.Properties = map[string]string{}
	}
	f.Contacts[c.ID] = c
}

func (f *Resend) find(idOrEmail string) *Contact {
	if c, ok := f.Contacts[idOrEmail]; ok {
		return c
	}
	for _, c := range f.Contacts {
		if strings.EqualFold(c.Email, idOrEmail) {
			return c
		}
	}
	return nil
}

func (f *Resend) byEmail(email string) *Contact {
	for _, c := range f.Contacts {
		if strings.EqualFold(c.Email, email) {
			return c
		}
	}
	return nil
}

func notFound(w http.ResponseWriter) {
	writeJSON(w, http.StatusNotFound, map[string]any{fieldStatusCode: 404, fieldName: "not_found", fieldMessage: "Contact not found"})
}

// ServeHTTP answers Resend's contact API.
func (f *Resend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.Mu.Lock()
	defer f.Mu.Unlock()

	rest := strings.TrimPrefix(r.URL.Path, "/contacts")
	rest = strings.TrimPrefix(rest, "/")
	id, sub, _ := strings.Cut(rest, "/")
	kind := map[string]string{
		http.MethodGet + "": "get", http.MethodPost + "": "create", http.MethodPatch + "": "update",
		http.MethodDelete + "": "delete", http.MethodGet + "topics": "list-topics", http.MethodPatch + "topics": "update-topics",
	}[r.Method+sub]
	if r.URL.Path == "/contact-properties" {
		writeJSON(w, http.StatusOK, map[string]any{fieldObject: "list", fieldData: []map[string]string{{"id": "p", "key": "milo_user_id"}}})
		return
	}
	call := r.Method + " " + kind
	f.Calls = append(f.Calls, call)
	f.counts[call]++
	if f.Fail[call] > 0 || f.FailNth[call] == f.counts[call] {
		if f.Fail[call] > 0 {
			f.Fail[call]--
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{fieldStatusCode: 500, fieldName: "internal_server_error", fieldMessage: "injected"})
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
		for k, v := range c.Properties {
			props[k] = v
		}
		writeJSON(w, http.StatusOK, map[string]any{"id": c.ID, "email": c.Email, "first_name": c.First,
			"last_name": c.Last, "unsubscribed": c.Unsubscribed, "properties": props})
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
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{fieldStatusCode: 422, fieldName: "validation_error", fieldMessage: "Contact already exists"})
			return
		}
		f.nextID++
		c := &Contact{ID: fmt.Sprintf("00000000-0000-4000-8000-%012d", f.nextID), Email: body.Email, First: body.FirstName,
			Last: body.LastName, Unsubscribed: body.Unsubscribed, Properties: body.Properties, Topics: map[string]string{}}
		for _, t := range body.Topics {
			c.Topics[t.ID] = t.Subscription
		}
		f.Add(c)
		writeJSON(w, http.StatusOK, map[string]string{fieldObject: "contact", "id": c.ID})
	case "update":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if v, ok := body["unsubscribed"]; ok {
			if v == false && c.Unsubscribed {
				f.Resubscribed = append(f.Resubscribed, "unsubscribed=false on "+c.ID)
			}
			c.Unsubscribed = v == true
		}
		if v, ok := body["first_name"].(string); ok {
			c.First = v
		}
		if v, ok := body["last_name"].(string); ok {
			c.Last = v
		}
		if props, ok := body["properties"].(map[string]any); ok {
			for k, v := range props {
				c.Properties[k] = fmt.Sprint(v)
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{fieldData: map[string]string{"id": c.ID}})
	case "delete":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		delete(f.Contacts, c.ID)
		writeJSON(w, http.StatusOK, map[string]any{fieldObject: "contact", "id": c.ID, "deleted": true})
	case "list-topics":
		c := f.find(id)
		if c == nil {
			notFound(w)
			return
		}
		data := []map[string]string{}
		for _, t := range []string{TopicNews, TopicTips} {
			data = append(data, map[string]string{"id": t, fieldName: t, "subscription": c.Topics[t]})
		}
		writeJSON(w, http.StatusOK, map[string]any{fieldObject: "list", "has_more": false, fieldData: data})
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
			if t.Subscription == topicOptIn && c.Topics[t.ID] == topicOptOut {
				f.Resubscribed = append(f.Resubscribed, "opt_in "+t.ID+" on "+c.ID)
			}
			c.Topics[t.ID] = t.Subscription
		}
		writeJSON(w, http.StatusOK, map[string]string{fieldObject: "contact_topics", "id": c.ID})
	default:
		notFound(w)
	}
}
