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
	EventOrgMemberAdded  = "org.member_added"
)

// eventMap maps RudderStack track events to the Resend events they become.
var eventMap = map[string]string{
	"Signed Up":         EventSignedUp,
	"datumctl Used":     EventAgentConnected,
	"MCP Used":          EventAgentConnected,
	"Domain Added":      EventResourceCreated,
	"Proxy Added":       EventResourceCreated,
	"Workload Deployed": EventResourceCreated,
	"Tunnel Added":      EventResourceCreated,
	"Contributor Added": EventOrgMemberAdded,
}

// callTypes bounds the type label on metrics.
var callTypes = map[string]bool{
	"track": true, "identify": true, "group": true, "page": true, "screen": true, "alias": true,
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
	if call.Type != "track" {
		return c
	}
	event, ok := eventMap[call.Event]
	if !ok {
		return c
	}
	if call.UserID == "" {
		c.Result = ResultAnonymous
		return c
	}
	c.Result = ResultMapped
	c.Event = event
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
