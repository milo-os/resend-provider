package resend

import (
	"reflect"
	"testing"
)

// The payloads follow the examples in Resend's webhook docs.

func TestParseEmailEvent_Suppressed(t *testing.T) {
	evt, err := ParseEmailEvent([]byte(`{
		"type": "email.suppressed",
		"created_at": "2026-11-17T19:32:22.980Z",
		"data": {
			"broadcast_id": "8b146471-e88e-4322-86af-016cd36fd216",
			"created_at": "2026-11-17T19:32:22.980Z",
			"email_id": "56761188-7520-42d8-8898-ff6fc54ce618",
			"from": "Acme <onboarding@resend.dev>",
			"to": ["suppressed@resend.dev"],
			"subject": "Sending this example",
			"template_id": "43f68331-0622-4e15-8202-246a0388854b",
			"suppressed": {"message": "Resend has suppressed this email", "type": "OnAccountSuppressionList"},
			"tags": {"category": "confirm_email"}
		}
	}`))
	if err != nil {
		t.Fatalf("ParseEmailEvent: %v", err)
	}
	want := &Suppressed{Message: "Resend has suppressed this email", Type: "OnAccountSuppressionList"}
	if !reflect.DeepEqual(evt.Suppressed, want) {
		t.Fatalf("suppressed payload mismatch: got %+v want %+v", evt.Suppressed, want)
	}
	if evt.Base.EmailID != "56761188-7520-42d8-8898-ff6fc54ce618" {
		t.Fatalf("unexpected email_id %q", evt.Base.EmailID)
	}
	if v, _ := evt.Base.Tags.Get("category"); v != "confirm_email" {
		t.Fatalf("tags not parsed: %+v", evt.Base.Tags)
	}
}

func TestParseEventType(t *testing.T) {
	got, err := ParseEventType([]byte(`{"type":"domain.created","data":{}}`))
	if err != nil || got != "domain.created" {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := ParseEventType([]byte(`{`)); err == nil {
		t.Fatalf("expected error for invalid json")
	}
}

func TestParseContactTopicsEvent(t *testing.T) {
	data, err := ParseContactTopicsEvent([]byte(`{
		"type": "contact.topics.updated",
		"created_at": "2026-11-17T19:32:22.980Z",
		"data": {
			"email": "steve.wozniak@gmail.com",
			"topics": [
				{"id": "b6d24b8e-af0b-4c3c-be0c-359bbd97381e", "subscription": "opt_in"},
				{"id": "07d84122-7224-4881-9c31-1c048e204602", "subscription": "opt_out"}
			]
		}
	}`))
	if err != nil {
		t.Fatalf("ParseContactTopicsEvent: %v", err)
	}
	want := []TopicSubscription{
		{ID: "b6d24b8e-af0b-4c3c-be0c-359bbd97381e", Subscription: "opt_in"},
		{ID: "07d84122-7224-4881-9c31-1c048e204602", Subscription: "opt_out"},
	}
	if !reflect.DeepEqual(data.Topics, want) {
		t.Fatalf("topics mismatch: got %+v want %+v", data.Topics, want)
	}
}

func TestParseSuppressionEvent(t *testing.T) {
	for name, tc := range map[string]struct {
		sourceID, wantSourceID, origin string
	}{
		"bounce": {`"4ef9a417-02e9-4d39-ad75-9611e0fcc33c"`, "4ef9a417-02e9-4d39-ad75-9611e0fcc33c", "bounce"},
		"manual": {`null`, "", "manual"},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := ParseSuppressionEvent([]byte(`{
				"type": "suppression.added",
				"created_at": "2026-11-17T19:32:22.980Z",
				"data": {
					"id": "e169aa45-1ecf-4183-9955-b1499d5701d3",
					"email": "steve.wozniak@gmail.com",
					"origin": "` + tc.origin + `",
					"source_id": ` + tc.sourceID + `,
					"created_at": "2026-11-17T19:32:22.980Z"
				}
			}`))
			if err != nil {
				t.Fatalf("ParseSuppressionEvent: %v", err)
			}
			if data.ID != "e169aa45-1ecf-4183-9955-b1499d5701d3" || data.Origin != tc.origin || data.SourceID != tc.wantSourceID {
				t.Fatalf("unexpected data %+v", data)
			}
		})
	}
}
