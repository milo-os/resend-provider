package lifecycle

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// Call is the part of a RudderStack call the intake reads. Traits,
// properties and context are not decoded, so they can't reach a log.
type Call struct {
	Type        string `json:"type"`
	Event       string `json:"event"`
	UserID      string `json:"userId"`
	AnonymousID string `json:"anonymousId"`
	MessageID   string `json:"messageId"`
	// ReceivedAt is when RudderStack received the call.
	ReceivedAt string `json:"receivedAt"`
}

// Results of classifying a call.
const (
	// ResultMapped is a call that maps to a Resend event.
	ResultMapped = "mapped"
	// ResultIgnored is a call with no Resend output, such as identify.
	ResultIgnored = "ignored"
	// ResultAnonymous is a call with no user ID, which can't reach a person.
	ResultAnonymous = "anonymous"
)

// Resend events that live calls become.
const (
	EventSignedUp        = "user.signed_up"
	EventAgentConnected  = "agent.connected"
	EventResourceCreated = "resource.created"
	// EventPaymentStepDone means the person has no payment step left.
	EventPaymentStepDone = "payment_step.done"
)

// trackMapping is what one RudderStack track event becomes.
type trackMapping struct {
	event string
	// via fills the agent.connected and payment_step.done payloads, and kind
	// the resource.created one.
	via, kind string
}

// tracks maps RudderStack track events to the Resend events they become.
//
// Contributor Added is left out: rudderstack-provider's rule for it sets no
// userId, so the call names the account that added the member, not the
// member, and a welcome would reach the wrong person. It can be mapped once
// the rule sets userId to the member.
var tracks = map[string]trackMapping{
	// Each names the person who made the request, so a customer can only
	// affect their own email.
	"Default Payment Method Saved": {event: EventPaymentStepDone, via: "card"},
	"Invitation Accepted":          {event: EventPaymentStepDone, via: "invitation"},
	"Invoice Terms Applied":        {event: EventPaymentStepDone, via: "invoice_terms"},

	"Signed Up":         {event: EventSignedUp},
	"datumctl Used":     {event: EventAgentConnected, via: "datumctl"},
	"MCP Used":          {event: EventAgentConnected, via: "mcp"},
	"Domain Added":      {event: EventResourceCreated, kind: "domain"},
	"Proxy Added":       {event: EventResourceCreated, kind: "proxy"},
	"Workload Deployed": {event: EventResourceCreated, kind: "workload"},
	"Tunnel Added":      {event: EventResourceCreated, kind: "tunnel"},
	"DNS Zone Added":    {event: EventResourceCreated, kind: "dns_zone"},

	"Network Load Balancer Added": {event: EventResourceCreated, kind: "network_load_balancer"},
}

// callTrack is the type of RudderStack's track calls.
const callTrack = "track"

// callTypes bounds the type label on metrics.
var callTypes = map[string]bool{
	callTrack: true, "identify": true, "group": true, "page": true, "screen": true, "alias": true,
}

// Classification is what the intake would do with a call.
type Classification struct {
	// Type is the call's type, or "other" for an unknown one.
	Type string
	// Result is ResultMapped, ResultIgnored or ResultAnonymous.
	Result string
	// Event is the Resend event a mapped call becomes.
	Event string
}

// Classify decides what a call becomes. Live identify, group and unmapped
// track calls have no Resend output: the Contact controller already syncs
// what identify carries, and organization events are mapped to people in the
// milestone SQL.
func Classify(call Call) Classification {
	c := Classification{Type: call.Type, Result: ResultIgnored}
	if !callTypes[c.Type] {
		c.Type = "other"
	}
	if call.Type != callTrack {
		return c
	}
	mapping, ok := tracks[call.Event]
	if !ok {
		return c
	}
	if call.UserID == "" {
		c.Result = ResultAnonymous
		return c
	}
	c.Result = ResultMapped
	c.Event = mapping.event
	return c
}

var errNoCalls = errors.New("the body holds no calls")

// ParseCalls decodes a body holding one call object or an array of them.
// Every call needs a type.
func ParseCalls(body []byte) ([]Call, error) {
	trimmed := bytes.TrimSpace(body)
	var calls []Call
	switch {
	case len(trimmed) == 0:
		return nil, errNoCalls
	case trimmed[0] == '[':
		if err := json.Unmarshal(trimmed, &calls); err != nil {
			return nil, fmt.Errorf("decoding calls: %w", jsonError(err))
		}
	default:
		var call Call
		if err := json.Unmarshal(trimmed, &call); err != nil {
			return nil, fmt.Errorf("decoding call: %w", jsonError(err))
		}
		calls = []Call{call}
	}
	if len(calls) == 0 {
		return nil, errNoCalls
	}
	for i, call := range calls {
		if call.Type == "" {
			return nil, fmt.Errorf("call %d has no type", i)
		}
	}
	return calls, nil
}

// jsonError keeps only the position and kind of a JSON error. Some decoding
// errors quote the offending value, which could be personal data.
func jsonError(err error) error {
	var syntax *json.SyntaxError
	if errors.As(err, &syntax) {
		return fmt.Errorf("invalid JSON at offset %d", syntax.Offset)
	}
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		return fmt.Errorf("field %q has the wrong type", typeErr.Field)
	}
	return errors.New("invalid JSON")
}
