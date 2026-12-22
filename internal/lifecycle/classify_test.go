package lifecycle

import (
	"regexp"
	"testing"
)

func TestClassify(t *testing.T) {
	for _, tc := range []struct {
		call Call
		want Classification
	}{
		{Call{Type: "track", Event: "Signed Up", UserID: "u"}, Classification{"track", ResultMapped, "user.signed_up"}},
		{Call{Type: "track", Event: "datumctl Used", UserID: "u"}, Classification{"track", ResultMapped, "agent.connected"}},
		{Call{Type: "track", Event: "Tunnel Added", UserID: "u"}, Classification{"track", ResultMapped, "resource.created"}},
		// The rule names the account that added the member, not the member.
		{Call{Type: "track", Event: "Contributor Added", UserID: "u"}, Classification{"track", ResultIgnored, ""}},
		{Call{Type: "track", Event: "Signed Up", AnonymousID: "a"}, Classification{"track", ResultAnonymous, ""}},
		{Call{Type: "track", Event: "Something Else", UserID: "u"}, Classification{"track", ResultIgnored, ""}},
		{Call{Type: "identify", UserID: "u"}, Classification{"identify", ResultIgnored, ""}},
		{Call{Type: "group", UserID: "u"}, Classification{"group", ResultIgnored, ""}},
		{Call{Type: "a-new-type-" + "unbounded", UserID: "u"}, Classification{"other", ResultIgnored, ""}},
	} {
		if got := Classify(tc.call); got != tc.want {
			t.Errorf("Classify(%+v) = %+v, want %+v", tc.call, got, tc.want)
		}
	}
}

func TestLogIDs(t *testing.T) {
	a, err := NewLogIDs(logKey)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewLogIDs(logKey + "-rotated")
	id := a.ID(userID)
	if !regexp.MustCompile(`^[0-9a-f]{12}$`).MatchString(id) {
		t.Fatalf("ID %q is not 12 hex characters", id)
	}
	if a.ID(userID) != id || a.ID(messageID) == id || b.ID(userID) == id || a.ID("") != "" {
		t.Fatal("IDs must be stable per key and differ across values and keys")
	}
	for _, key := range []string{"", "short"} {
		if _, err := NewLogIDs(key); err == nil {
			t.Fatalf("key %q accepted", key)
		}
	}
}
