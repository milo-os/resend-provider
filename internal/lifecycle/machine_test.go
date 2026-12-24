package lifecycle

import (
	"context"
	"errors"
	"net/http"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
)

const machineID = "f9f524e1-4315-40e6-980c-9e11255aa0bd"

// refusingMilo fails every live read with err.
type refusingMilo struct {
	client.Reader
	err error
}

func (r refusingMilo) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return r.err
}

// A machine account's call ends at once: not retried, parked or lost, however
// often it comes.
func TestMachineAccount_IsIgnored(t *testing.T) {
	h := newGiveUpHarness(t)
	h.processor.Contacts = newLookup(t)
	call := Call{Type: "track", Event: "Proxy Added", UserID: machineID, MessageID: "m-1"}
	for range 2 {
		if got := h.process(t, call); got != OutcomeMachineAccount || got.HTTPStatus() != http.StatusOK {
			t.Fatalf("got %s (%d), want machine_account (200)", got, got.HTTPStatus())
		}
		h.now = h.now.Add(testGiveUpAfter)
	}
	h.expectParked(t, 0)
	if h.misses(OutcomeGaveUp) != 0 || h.resend.count() != 0 {
		t.Fatalf("%v misses and %d sends, want none", h.misses(OutcomeGaveUp), h.resend.count())
	}
}

// Only an ID in a machine account's form that Milo says no User has is
// ignored. Any other missing User is retried, then counted as lost.
func TestMachineAccount_NeverDropsAPerson(t *testing.T) {
	process := func(t *testing.T, id string, lookup ContactLookup) Outcome {
		t.Helper()
		h := newGiveUpHarness(t)
		h.processor.Contacts = lookup
		return h.process(t, Call{Type: "track", Event: "Proxy Added", UserID: id, MessageID: "m-1"})
	}
	for _, id := range []string{"357579376847498522", "person@example.com", "ci@project.example.com",
		"F9F524E1-4315-40E6-980C-9E11255AA0BD", machineID + "0", "x" + machineID, machineID + "\n"} {
		if got := process(t, id, newLookup(t)); got != OutcomeNoUser {
			t.Errorf("%q: got %s, want no_user", id, got)
		}
	}

	// Even a User with a name in that form is a person.
	user := &iamv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Name: machineID}, Spec: iamv1alpha1.UserSpec{Email: personAddress}}
	if got := process(t, machineID, newLookup(t, user)); got != OutcomeParked {
		t.Errorf("a User with that ID: got %s, want parked", got)
	}

	for _, failure := range []error{errors.New("refused"),
		apierrors.NewForbidden(schema.GroupResource{Resource: "users"}, machineID, errors.New("no")),
		context.DeadlineExceeded, pathNotFound} {
		lookup := newLookup(t)
		lookup.Users = refusingMilo{lookup.Users, failure}
		if got := process(t, machineID, lookup); got != OutcomeLookupError {
			t.Errorf("Milo failing with %v: got %s, want lookup_error", failure, got)
		}
	}
}
