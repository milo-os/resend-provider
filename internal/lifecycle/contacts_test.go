package lifecycle

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	personAddress = "person@example.test"
	strayAddress  = "stray@example.test"
)

// testUser is the User the lookups are for.
const testUser = "person"

// milocontact is a Contact naming testUser, with address and Resend contact
// providerID, whose current spec the Contact controller has handled.
func milocontact(namespace, name, address, providerID string) *notificationmiloapiscomv1alpha1.Contact {
	c := &notificationmiloapiscomv1alpha1.Contact{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Generation: 1},
		Spec: notificationmiloapiscomv1alpha1.ContactSpec{
			Email:      address,
			SubjectRef: &notificationmiloapiscomv1alpha1.SubjectReference{Kind: "User", Name: testUser},
		},
		Status: notificationmiloapiscomv1alpha1.ContactStatus{ProviderID: providerID},
	}
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: notificationmiloapiscomv1alpha1.ContactUpdatedCondition, Status: metav1.ConditionTrue,
		Reason: notificationmiloapiscomv1alpha1.ContactUpdatedReason, ObservedGeneration: 1,
	})
	return c
}

func miloUser(address string) *iamv1alpha1.User {
	return &iamv1alpha1.User{
		ObjectMeta: metav1.ObjectMeta{Name: testUser},
		Spec:       iamv1alpha1.UserSpec{Email: address},
	}
}

func newLookup(t *testing.T, objs ...client.Object) *MiloContacts {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := iamv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&notificationmiloapiscomv1alpha1.Contact{}, ContactSubjectIndex, ContactSubjectIndexer).
		WithObjects(objs...).Build()
	return &MiloContacts{Reader: c, Users: c}
}

func expectLookup(t *testing.T, lookup *MiloContacts, wantID string, wantFound bool) {
	t.Helper()
	id, found, err := lookup.Lookup(context.Background(), testUser)
	if err != nil || id != wantID || found != wantFound {
		t.Fatalf("Lookup = %q, %v, %v; want %q, %v", id, found, err, wantID, wantFound)
	}
}

// Milo's own Contact is found, and a Contact naming the same User with
// another address, in another namespace or in Milo's, is ignored.
func TestLookup_IgnoresStrayContactsNamingTheUser(t *testing.T) {
	lookup := newLookup(t,
		miloUser(personAddress),
		milocontact("bbb-other", "stray", strayAddress, "resend-stray"),
		milocontact("milo-system", "another", "other@example.test", "resend-other"),
		milocontact("milo-system", "user-person", personAddress, "resend-person"),
	)
	expectLookup(t, lookup, "resend-person", true)
}

// A Contact in a namespace that sorts first, aaa, names someone's User with
// another address. It is never used, whether or
// not the User's own Contact exists.
func TestLookup_EarlySortingStrayIsNeverUsed(t *testing.T) {
	stray := milocontact("aaa", "contact", strayAddress, "resend-stray")
	expectLookup(t, newLookup(t, miloUser(personAddress), stray.DeepCopy(),
		milocontact("milo-system", "user-person", personAddress, "resend-person")), "resend-person", true)
	expectLookup(t, newLookup(t, miloUser(personAddress), stray.DeepCopy()), "", false)
}

// Only stray Contacts: no match behaves like no Contact.
func TestLookup_OnlyStrayContactsIsNoContact(t *testing.T) {
	lookup := newLookup(t,
		miloUser(personAddress),
		milocontact("aaa-first-namespace", "stray", strayAddress, "resend-stray"),
	)
	expectLookup(t, lookup, "", false)
}

// A newsletter Contact Milo claimed by address, under any name and
// namespace, is the User's Contact.
func TestLookup_ClaimedNewsletterContact(t *testing.T) {
	lookup := newLookup(t,
		miloUser(personAddress),
		milocontact("newsletter", "subscriber-123", personAddress, "resend-claimed"),
	)
	expectLookup(t, lookup, "resend-claimed", true)
}

// The match is exact, as Milo's uniqueness check is.
func TestLookup_AddressMatchIsExact(t *testing.T) {
	lookup := newLookup(t,
		miloUser(personAddress),
		milocontact("milo-system", "user-person", strings.ToUpper(personAddress), "resend-person"),
	)
	expectLookup(t, lookup, "", false)
}

// During an email change nothing is sent until the Contact has the new
// address and the Contact controller has handled it, so the Resend contact
// can't still be the one for the old address.
func TestLookup_EmailChangeInProgress(t *testing.T) {
	const newAddress = "person-new@example.test"

	// The User changed address; Milo hasn't synced the Contact yet.
	lookup := newLookup(t,
		miloUser(newAddress),
		milocontact("milo-system", "user-person", personAddress, "resend-old"),
	)
	expectLookup(t, lookup, "", false)

	// Milo synced the Contact; the Contact controller hasn't moved the
	// Resend contact yet.
	synced := milocontact("milo-system", "user-person", newAddress, "resend-old")
	synced.Generation = 2
	lookup = newLookup(t, miloUser(newAddress), synced)
	expectLookup(t, lookup, "", false)

	// The Contact controller has handled it.
	done := milocontact("milo-system", "user-person", newAddress, "resend-new")
	done.Generation = 2
	meta.SetStatusCondition(&done.Status.Conditions, metav1.Condition{
		Type: notificationmiloapiscomv1alpha1.ContactUpdatedCondition, Status: metav1.ConditionFalse,
		Reason: notificationmiloapiscomv1alpha1.ContactUpdatePendingReason, ObservedGeneration: 2,
	})
	lookup = newLookup(t, miloUser(newAddress), done)
	expectLookup(t, lookup, "resend-new", true)
}

// A missing User is an error of its own, so its calls are never parked. One
// without an address has no Contact.
func TestLookup_MissingOrEmptyUser(t *testing.T) {
	missing := newLookup(t, milocontact("milo-system", "user-person", personAddress, "r"))
	for _, user := range []string{testUser, ""} {
		if _, found, err := missing.Lookup(context.Background(), user); found || !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("missing user: found=%v, err=%v", found, err)
		}
	}
	expectLookup(t, newLookup(t, miloUser(""),
		milocontact("milo-system", "user-person", personAddress, "r")), "", false)
}

// failingUsers fails every User read, as an unreachable Milo does.
type failingUsers struct{ client.Reader }

func (failingUsers) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("connection refused")
}

// A User that can't be read is an error, which is retried, never a guess.
func TestLookup_UnreadableUserIsAnError(t *testing.T) {
	lookup := newLookup(t, milocontact("milo-system", "user-person", personAddress, "r"))
	lookup.Users = failingUsers{}
	if _, found, err := lookup.Lookup(context.Background(), testUser); err == nil || found {
		t.Fatalf("got found=%v, err=%v; want an error", found, err)
	}
}

// Two Contacts matching can't happen under Milo's uniqueness check; if it
// does, nothing is sent.
func TestLookup_TwoMatchesSendNothing(t *testing.T) {
	lookup := newLookup(t,
		miloUser(personAddress),
		milocontact("a", "one", personAddress, "r1"),
		milocontact("b", "two", personAddress, "r2"),
	)
	expectLookup(t, lookup, "", false)
}

// inState is testUser with the given status, and their PlatformAccess, which
// is absent if access is empty.
func inState(status, access iamv1alpha1.PlatformAccessState) []client.Object {
	user := miloUser(personAddress)
	user.Status.PlatformAccess = status
	if access == "" {
		return []client.Object{user}
	}
	return []client.Object{user, &iamv1alpha1.PlatformAccess{
		ObjectMeta: metav1.ObjectMeta{Name: testUser},
		Spec:       iamv1alpha1.PlatformAccessSpec{UserRef: iamv1alpha1.UserReference{Name: testUser}, State: access},
	}}
}

// awaitingVerification is testUser approved but given no Contact, as Milo
// reports it.
func awaitingVerification(state iamv1alpha1.EmailVerificationState) []client.Object {
	objs := inState("Approved", "Approved")
	user := objs[0].(*iamv1alpha1.User)
	user.Status.EmailVerification = state
	meta.SetStatusCondition(&user.Status.Conditions, metav1.Condition{
		Type: "ContactSynced", Status: metav1.ConditionFalse, Reason: "AwaitingEmailVerification",
	})
	return objs
}

// failingUserGets fails User reads after the first few.
type failingUserGets struct {
	client.Reader
	after int
}

func (f *failingUserGets) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*iamv1alpha1.User); ok {
		if f.after--; f.after < 0 {
			return errors.New("refused")
		}
	}
	return f.Reader.Get(ctx, key, obj, opts...)
}

// noContactListFor fails every list of one User's Contacts.
type noContactListFor struct{ client.Reader }

func (n noContactListFor) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	for _, opt := range opts {
		if _, ok := opt.(client.MatchingFields); ok {
			return errors.New("refused")
		}
	}
	return n.Reader.List(ctx, list, opts...)
}

// Only Milo saying both that the address is unverified and that it withholds
// the Contact for that counts, and only without a Contact to send to.
func TestPeople_Unverified(t *testing.T) {
	// with is an approved User with this verification state and condition.
	with := func(state iamv1alpha1.EmailVerificationState, status metav1.ConditionStatus, reason string) []client.Object {
		objs := awaitingVerification(state)
		user := objs[0].(*iamv1alpha1.User)
		user.Status.Conditions = nil
		if reason != "" {
			meta.SetStatusCondition(&user.Status.Conditions,
				metav1.Condition{Type: "ContactSynced", Status: status, Reason: reason})
		}
		return objs
	}
	and := func(contact *notificationmiloapiscomv1alpha1.Contact) []client.Object {
		return append(awaitingVerification("Unverified"), contact)
	}
	notInResend := milocontact("milo-system", "user-person", personAddress, "")
	notInResend.Status.Conditions = nil
	someoneElses := milocontact("milo-system", "user-other", personAddress, "resend-1")
	someoneElses.Spec.SubjectRef.Name = "other"
	deleting := milocontact("milo-system", "user-person", personAddress, "resend-1")
	now := metav1.Now()
	deleting.DeletionTimestamp, deleting.Finalizers = &now, []string{"example.test/hold"}
	for name, tc := range map[string]struct {
		objs    []client.Object
		want    bool
		wantErr bool
	}{
		"has a Contact":                  {objs: and(milocontact("milo-system", "user-person", personAddress, "resend-1"))},
		"has a Contact not in Resend":    {objs: and(notInResend)},
		"Contact has another address":    {objs: and(milocontact("milo-system", "user-person", strayAddress, "resend-1")), want: true},
		"Contact names someone else":     {objs: and(someoneElses), want: true},
		"Contact being deleted":          {objs: and(deleting), want: true},
		"reason left on a synced User":   {objs: with("Unverified", metav1.ConditionTrue, "AwaitingEmailVerification")},
		"unverified":                     {objs: awaitingVerification("Unverified"), want: true},
		"not synced yet":                 {objs: awaitingVerification("")},
		"unknown value":                  {objs: awaitingVerification("Other")},
		"verified just now":              {objs: awaitingVerification("Verified")},
		"older Milo, sync failed":        {objs: with("Unverified", metav1.ConditionFalse, "SyncFailed")},
		"older Milo, Contact stuck":      {objs: with("Unverified", metav1.ConditionTrue, "SyncedWithContact")},
		"older Milo, nothing said":       {objs: with("Unverified", "", "")},
		"Milo without the field":         {objs: inState("Approved", "Approved")},
		"suspended, so not the approval": {objs: with("Unverified", metav1.ConditionFalse, "AwaitingPlatformAccessApproval")},
		"missing user":                   {wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := newLookup(t, tc.objs...).Unverified(context.Background(), testUser)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("Unverified = %v, %v; want %v, error %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
	lookup := newLookup(t, awaitingVerification("Unverified")...)
	lookup.Users = failingGet{lookup.Users, "User", pathNotFound}
	if got, err := lookup.Unverified(context.Background(), testUser); got || err == nil {
		t.Fatalf("failed read: Unverified = %v, %v", got, err)
	}
	lookup = newLookup(t, awaitingVerification("Unverified")...)
	lookup.Reader = noContactListFor{lookup.Reader}
	if got, err := lookup.Unverified(context.Background(), testUser); got || err == nil {
		t.Fatalf("failed read of the Contacts: Unverified = %v, %v", got, err)
	}
}

// deletingUser is testUser held by a finalizer after being deleted.
func deletingUser() *iamv1alpha1.User {
	user := miloUser(personAddress)
	now := metav1.Now()
	user.DeletionTimestamp, user.Finalizers = &now, []string{"example.test/hold"}
	return user
}

// pathNotFound is client-go's error for a 404 that isn't Milo's answer about
// the object.
var pathNotFound = apierrors.NewGenericServerResponse(http.StatusNotFound, "get",
	schema.GroupResource{Group: "iam.miloapis.com", Resource: "users"}, testUser, "404 page not found", 0, true)

// failingGet fails the reads of one kind.
type failingGet struct {
	client.Reader
	kind string
	err  error
}

func (f failingGet) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	_, isUser := obj.(*iamv1alpha1.User)
	if isUser == (f.kind == "User") {
		return f.err
	}
	return f.Reader.Get(ctx, key, obj, opts...)
}

// Nothing but Milo's own word counts as deleted or never approved.
func TestPeople(t *testing.T) {
	approvedBefore := inState("Rejected", "Rejected")
	meta.SetStatusCondition(&approvedBefore[0].(*iamv1alpha1.User).Status.Conditions, metav1.Condition{
		Type:   string(iamv1alpha1.UserWaitlistApprovedEmailSentCondition),
		Status: metav1.ConditionTrue, Reason: iamv1alpha1.UserWaitlistEmailSentReason,
	})
	otherUser := inState("Pending", "Pending")
	otherUser[1].(*iamv1alpha1.PlatformAccess).Spec.UserRef.Name = "other"
	for name, tc := range map[string]struct {
		objs          []client.Object
		neverApproved bool
		wantErr       bool
	}{
		"pending":                     {objs: inState("Pending", "Pending"), neverApproved: true},
		"rejected":                    {objs: inState("Rejected", "Rejected"), neverApproved: true},
		"rejected, status behind":     {objs: inState("Pending", "Rejected"), neverApproved: true},
		"no access, status pending":   {objs: inState("Pending", ""), neverApproved: true},
		"no access, no status":        {objs: inState("", "")},
		"no access, status approved":  {objs: inState("Approved", "")},
		"approved":                    {objs: inState("Approved", "Approved")},
		"approved, status behind":     {objs: inState("Pending", "Approved")},
		"suspended":                   {objs: inState("Suspended", "Suspended")},
		"approved, rejected just now": {objs: inState("Approved", "Rejected")},
		"approved, rejected later":    {objs: approvedBefore},
		"another user's access":       {objs: otherUser, wantErr: true},
		"missing user":                {wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := newLookup(t, tc.objs...).NeverApproved(context.Background(), testUser)
			if got != tc.neverApproved || (err != nil) != tc.wantErr {
				t.Fatalf("NeverApproved = %v, %v; want %v, error %v", got, err, tc.neverApproved, tc.wantErr)
			}
		})
	}
	for _, failure := range []error{pathNotFound, errors.New("refused"),
		apierrors.NewForbidden(schema.GroupResource{Resource: "users"}, testUser, errors.New("no"))} {
		lookup := newLookup(t, inState("Pending", "Pending")...)
		milo := lookup.Users
		for _, kind := range []string{"User", "PlatformAccess"} {
			lookup.Users = failingGet{milo, kind, failure}
			if got, err := lookup.NeverApproved(context.Background(), testUser); got || err == nil {
				t.Fatalf("%s failing with %v: NeverApproved = %v, %v", kind, failure, got, err)
			}
		}
		lookup.Users = failingGet{milo, "User", failure}
		if got, err := lookup.UserDeleted(context.Background(), testUser); got || err == nil {
			t.Fatalf("failing with %v: UserDeleted = %v, %v", failure, got, err)
		}
	}
}

// Only Users named by a live Contact with a current Resend contact are ready,
// each once.
func TestReadyUsers(t *testing.T) {
	named := func(name, user, providerID string) *notificationmiloapiscomv1alpha1.Contact {
		c := milocontact("milo-system", name, name+"@example.test", providerID)
		c.Spec.SubjectRef.Name = user
		return c
	}
	stale := named("stale", "stale", "r")
	stale.Generation = 2
	deleting := named("deleting", "deleting", "r")
	now := metav1.Now()
	deleting.DeletionTimestamp, deleting.Finalizers = &now, []string{"example.test/hold"}
	newsletter := named("newsletter", "", "r")
	newsletter.Spec.SubjectRef = nil
	lookup := newLookup(t, named("a", "ready", "r1"), named("b", "ready", "r2"), named("c", "no-provider", ""),
		stale, deleting, newsletter)
	live := &liveMilo{Reader: lookup.Users}
	lookup.Users = live
	users, err := lookup.ReadyUsers(context.Background())
	if err != nil || len(users) != 1 || users[0] != "ready" {
		t.Fatalf("ReadyUsers = %v, %v; want only ready", users, err)
	}
	if live.lists != 1 || live.gets != 0 {
		t.Fatalf("%d live lists and %d User reads, want one small list", live.lists, live.gets)
	}
}

// liveMilo counts live reads, and accepts only a list of one Contact's
// metadata.
type liveMilo struct {
	client.Reader
	lists, gets int
}

func (l *liveMilo) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	l.gets++
	return l.Reader.Get(ctx, key, obj, opts...)
}

func (l *liveMilo) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	options := (&client.ListOptions{}).ApplyOptions(opts)
	if _, ok := list.(*metav1.PartialObjectMetadataList); !ok || options.Limit != 1 {
		return errors.New("a live list must be of one item's metadata")
	}
	l.lists++
	return l.Reader.List(ctx, list, opts...)
}

// The cache keeps a hash of the address, never the address, and still
// matches.
func TestTrimContact(t *testing.T) {
	contact := milocontact("milo-system", "user-person", personAddress, "r")
	contact.Spec.GivenName, contact.Spec.FamilyName = "Given", "Family"
	contact.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "m"}}
	contact.Annotations = map[string]string{
		"kubectl.kubernetes.io/last-applied-configuration": `{"spec":{"email":"` + personAddress + `"}}`,
	}
	out, err := TrimContact(contact)
	trimmed := out.(*notificationmiloapiscomv1alpha1.Contact)
	if err != nil || strings.Contains(trimmed.Spec.Email, "@") || trimmed.Spec.GivenName != "" ||
		trimmed.Spec.FamilyName != "" || trimmed.ManagedFields != nil || trimmed.Annotations != nil {
		t.Fatalf("unexpected trimmed contact %+v", trimmed.Spec)
	}
	if contactEmailHash(trimmed) != emailHash(personAddress) {
		t.Fatal("the trimmed contact no longer matches its address")
	}
	again, _ := TrimContact(trimmed)
	if contactEmailHash(again.(*notificationmiloapiscomv1alpha1.Contact)) != emailHash(personAddress) {
		t.Fatal("trimming twice changed the hash")
	}
}

// fakeResendContacts holds the address each Resend contact has.
type fakeResendContacts struct {
	addresses map[string]string
	err       error
}

func (f fakeResendContacts) ContactEmail(_ context.Context, id string) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	address, ok := f.addresses[id]
	if !ok {
		return "", ErrContactNotFound
	}
	return address, nil
}

// The Contact looks current, as when the contact webhook has stamped it,
// but its Resend contact still holds the old address: nothing is sent until
// the Resend contact has the User's address.
func TestLookup_ResendContactMustHoldTheUsersAddress(t *testing.T) {
	const newAddress = "person-new@example.test"
	contact := milocontact("milo-system", "user-person", newAddress, "resend-1")
	for name, tc := range map[string]struct {
		resend    fakeResendContacts
		wantFound bool
		wantErr   bool
	}{
		"old address":         {fakeResendContacts{addresses: map[string]string{"resend-1": personAddress}}, false, false},
		"current address":     {fakeResendContacts{addresses: map[string]string{"resend-1": newAddress}}, true, false},
		"stored in lowercase": {fakeResendContacts{addresses: map[string]string{"resend-1": strings.ToLower(newAddress)}}, true, false},
		"gone from Resend":    {fakeResendContacts{addresses: map[string]string{}}, false, false},
		"Resend unreachable":  {fakeResendContacts{err: errors.New("resend request failed")}, false, true},
		"rate limited":        {fakeResendContacts{err: ErrRateLimited}, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			lookup := newLookup(t, miloUser(newAddress), contact.DeepCopy())
			lookup.Resend = tc.resend
			id, found, err := lookup.Lookup(context.Background(), testUser)
			if found != tc.wantFound || (err != nil) != tc.wantErr || (found && id != "resend-1") {
				t.Fatalf("got %q, %v, %v", id, found, err)
			}
			// A rate limit must stay recognisable, so it is answered 429 and
			// never given up.
			if errors.Is(tc.resend.err, ErrRateLimited) && !errors.Is(err, ErrRateLimited) {
				t.Fatalf("the rate limit was lost from %v", err)
			}
		})
	}
}

// A restricted key's 403 on the Resend contact read is logged with its
// status and name, through the real sender.
func TestProcess_ResendReadRefusalIsLoggedWithStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"statusCode":403,"name":"restricted_api_key","message":"` + personAddress + `"}`))
	}))
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	lookup := newLookup(t, miloUser(personAddress),
		milocontact("milo-system", "user-person", personAddress, "resend-1"))
	lookup.Resend = NewResendSender("re_test", base, 1000, time.Second)

	h := newHarness(t)
	h.processor.Contacts = lookup
	call := Call{Type: "track", Event: "datumctl Used", UserID: testUser, MessageID: "m-1"}
	if got := h.process(t, call); got != OutcomeLookupError {
		t.Fatalf("got %s", got)
	}
	logs := h.logs.String()
	if !strings.Contains(logs, `"source"="resend"`) || !strings.Contains(logs, "403 restricted_api_key") ||
		strings.Contains(logs, personAddress) {
		t.Fatalf("want the source and status, and no address, in:\n%s", logs)
	}
}
