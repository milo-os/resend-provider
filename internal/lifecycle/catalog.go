package lifecycle

import (
	"errors"
)

// Definition is a Resend event definition the intake sends to.
type Definition struct {
	Name string
	// Schema maps each payload field to its Resend type.
	Schema map[string]string
}

// Catalog lists the event definitions live calls need. The intake creates
// any that are missing and never changes or deletes one, because a change
// could break a live automation.
var Catalog = []Definition{
	{Name: EventSignedUp},
	{Name: EventAgentConnected, Schema: map[string]string{fieldVia: schemaString}},
	{Name: EventResourceCreated, Schema: map[string]string{"kind": schemaString}},
	{Name: EventPaymentStepDone, Schema: map[string]string{fieldVia: schemaString}},
}

// schemaString is Resend's type for string payload fields.
const schemaString = "string"

// fieldVia is the payload field that says how a person did something.
const fieldVia = "via"

// Dedup keys for events a person gets once, whatever triggers them again.
const onceKey = "once"

// Plan is one Resend event a mapped call becomes.
type Plan struct {
	Event   string
	Payload map[string]any
	// DedupKey, with the person and the event, identifies the send in the
	// ledger: a person gets each (event, key) once.
	DedupKey string
}

// PlanCall returns the event a mapped call becomes. The payload holds only
// values the intake derives itself, such as the kind of resource; never
// traits or properties.
func PlanCall(call Call) (Plan, error) {
	mapping, ok := tracks[call.Event]
	if !ok || call.Type != callTrack {
		return Plan{}, errors.New("the call does not map to an event")
	}
	plan := Plan{Event: mapping.event}
	switch mapping.event {
	case EventSignedUp:
		plan.DedupKey = onceKey
	case EventAgentConnected, EventPaymentStepDone:
		// The first counts, whatever its via.
		plan.DedupKey = onceKey
		plan.Payload = map[string]any{fieldVia: mapping.via}
	case EventResourceCreated:
		// The first resource of each kind.
		plan.DedupKey = "kind:" + mapping.kind
		plan.Payload = map[string]any{"kind": mapping.kind}
	}
	return plan, nil
}
