package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ContactSubjectIndex indexes Milo Contacts by the name of the User they
// name. RudderStack's userId is that name.
const ContactSubjectIndex = "lifecycle-contact-user"

// ContactSubjectIndexer is the index function for ContactSubjectIndex.
func ContactSubjectIndexer(obj client.Object) []string {
	contact, ok := obj.(*notificationmiloapiscomv1alpha1.Contact)
	if !ok || contact.Spec.SubjectRef == nil || contact.Spec.SubjectRef.Kind != "User" || contact.Spec.SubjectRef.Name == "" {
		return nil
	}
	return []string{contact.Spec.SubjectRef.Name}
}

// emailHashPrefix marks a Contact email the cache has replaced by its hash.
const emailHashPrefix = "sha256:"

// emailHash is how the intake holds an address: a SHA-256 of it exactly as
// written, since Milo's uniqueness check on Contact emails compares them
// exactly too.
func emailHash(email string) string {
	sum := sha256.Sum256([]byte(email))
	return emailHashPrefix + hex.EncodeToString(sum[:])
}

// contactEmailHash is a Contact's email as a hash, whether the cache already
// replaced it or not.
func contactEmailHash(contact *notificationmiloapiscomv1alpha1.Contact) string {
	if strings.HasPrefix(contact.Spec.Email, emailHashPrefix) {
		return contact.Spec.Email
	}
	return emailHash(contact.Spec.Email)
}

// TrimContact is a cache transform that keeps only what lookups need. It
// drops managed fields, annotations (kubectl's last-applied-configuration
// holds the whole spec) and names, and replaces the email address by its
// hash, so the intake's memory holds no address.
func TrimContact(obj any) (any, error) {
	if contact, ok := obj.(*notificationmiloapiscomv1alpha1.Contact); ok {
		contact.ManagedFields = nil
		contact.Annotations = nil
		if contact.Spec.Email != "" {
			contact.Spec.Email = contactEmailHash(contact)
		}
		contact.Spec.GivenName = ""
		contact.Spec.FamilyName = ""
	}
	return obj, nil
}

// MiloContacts finds a person's Resend contact through the Milo Contact for
// their own address.
//
// Any Contact may name a User: Milo's admission only checks that the User
// exists, whatever the namespace or caller. But it keeps Contact emails
// unique, and Milo's user contact controller keeps the Contact it links to
// a User, whether it created it or claimed one by address, at the User's
// current email. So the Contact that names the User and has the User's
// current email is that one, and no other Contact can match.
type MiloContacts struct {
	// Reader lists Contacts, from a cache indexed by ContactSubjectIndex.
	Reader client.Reader
	// Users reads Milo live: Users and PlatformAccesses with get only, so the
	// address and state are current, and the Contact list ReadyUsers checks.
	Users client.Reader
	// Resend reads the address a Resend contact holds, to check it is the
	// User's current one before anything is sent to it.
	Resend ResendContacts
	// Allowed limits whose Contact is looked up. Nil means no limit.
	Allowed *RecipientDomains
}

// liveCheckTimeout bounds each live read a sweep makes itself.
const liveCheckTimeout = 10 * time.Second

// ErrRecipientNotAllowed means the User's current address is outside
// MiloContacts.Allowed.
var ErrRecipientNotAllowed = errors.New("the recipient's domain is not allowed")

// ErrUserNotFound means no User has the call's user ID.
var ErrUserNotFound = errors.New("the user does not exist")

// ErrResendRead marks a lookup that failed reading the Resend contact rather
// than Milo.
var ErrResendRead = errors.New("reading the Resend contact")

// ResendContacts reads Resend contacts.
type ResendContacts interface {
	// ContactEmail returns the address a Resend contact holds, or
	// ErrContactNotFound.
	ContactEmail(ctx context.Context, contactID string) (string, error)
}

// Lookup satisfies ContactLookup. found is false, and the call is parked,
// when the User has no email, when no Contact (or more than
// one) names the User with its address, while the Contact controller hasn't
// yet handled the Contact's current spec, and when the Resend contact
// doesn't hold the User's current address. During an email change the
// Contact's Resend contact can still be the old address's, and the
// condition alone can't rule that out: the contact webhook stamps it with
// the current generation when it confirms an earlier update.
//
// It returns ErrRecipientNotAllowed for a User whose address isn't allowed,
// before looking for a Contact: without one yet, the call would otherwise be
// parked. It returns ErrUserNotFound for a User that doesn't exist, so that
// made-up user IDs are never parked.
func (m *MiloContacts) Lookup(ctx context.Context, userID string) (string, bool, error) {
	email, found, err := m.userEmail(ctx, userID)
	if err != nil || !found {
		return "", false, err
	}
	if !m.Allowed.Allows(email) {
		return "", false, ErrRecipientNotAllowed
	}
	contacts, err := m.contactsFor(ctx, userID, email)
	if err != nil {
		return "", false, err
	}
	// Milo's uniqueness check makes more than one impossible; send nothing
	// rather than guess.
	if len(contacts) != 1 {
		return "", false, nil
	}
	match := &contacts[0]
	if !resendContactCurrent(match) || match.Status.ProviderID == "" {
		return "", false, nil
	}
	if m.Resend != nil {
		address, err := m.Resend.ContactEmail(ctx, match.Status.ProviderID)
		if errors.Is(err, ErrContactNotFound) {
			return "", false, nil
		}
		if err != nil {
			if errors.Is(err, ErrRateLimited) {
				return "", false, err
			}
			return "", false, fmt.Errorf("%w: %w", ErrResendRead, err)
		}
		// Resend may store an address in another case.
		if !strings.EqualFold(address, email) {
			return "", false, nil
		}
	}
	return match.Status.ProviderID, true, nil
}

// contactsFor returns the Contacts that name the User with this address.
func (m *MiloContacts) contactsFor(
	ctx context.Context, userID, email string,
) ([]notificationmiloapiscomv1alpha1.Contact, error) {
	list := &notificationmiloapiscomv1alpha1.ContactList{}
	if err := m.Reader.List(ctx, list, client.MatchingFields{ContactSubjectIndex: userID}); err != nil {
		return nil, fmt.Errorf("listing contacts: %w", err)
	}
	want := emailHash(email)
	return slices.DeleteFunc(list.Items, func(contact notificationmiloapiscomv1alpha1.Contact) bool {
		return !contact.DeletionTimestamp.IsZero() || contactEmailHash(&contact) != want
	}), nil
}

// RecipientAllowed satisfies DryRunRecipients. It reads the User and nothing
// else.
func (m *MiloContacts) RecipientAllowed(ctx context.Context, userID string) (allowed, known bool, err error) {
	email, found, err := m.userEmail(ctx, userID)
	if errors.Is(err, ErrUserNotFound) {
		return false, false, nil
	}
	if err != nil || !found {
		return false, false, err
	}
	return m.Allowed.Allows(email), true, nil
}

// userEmail reads the User's current address. found is false when it has
// none. A missing User is ErrUserNotFound.
func (m *MiloContacts) userEmail(ctx context.Context, userID string) (email string, found bool, err error) {
	if userID == "" {
		return "", false, ErrUserNotFound
	}
	user := &iamv1alpha1.User{}
	if err := m.Users.Get(ctx, client.ObjectKey{Name: userID}, user); err != nil {
		if apierrors.IsNotFound(err) {
			return "", false, ErrUserNotFound
		}
		return "", false, fmt.Errorf("reading the user: %w", err)
	}
	return user.Spec.Email, user.Spec.Email != "", nil
}

// ReadyUsers satisfies the ReadyUsers interface from the cache: the Users
// named by a Contact that has a current Resend contact. It is a cheap filter,
// and leaves the addresses to Lookup.
//
// The cache keeps answering from what it last saw when Milo can't be reached
// or refuses the list, so new approvals would be missed without an error. One
// Contact's metadata is listed live first, to find that out; the result is
// discarded.
func (m *MiloContacts) ReadyUsers(ctx context.Context) ([]string, error) {
	liveCtx, cancel := context.WithTimeout(ctx, liveCheckTimeout)
	defer cancel()
	live := &metav1.PartialObjectMetadataList{}
	live.SetGroupVersionKind(notificationmiloapiscomv1alpha1.SchemeGroupVersion.WithKind("ContactList"))
	if err := m.Users.List(liveCtx, live, client.Limit(1)); err != nil {
		return nil, fmt.Errorf("listing contacts live: %w", err)
	}
	contacts := &notificationmiloapiscomv1alpha1.ContactList{}
	// The items share memory with the cache, so they must not be changed.
	if err := m.Reader.List(ctx, contacts, client.UnsafeDisableDeepCopy); err != nil {
		return nil, fmt.Errorf("listing contacts: %w", err)
	}
	seen := map[string]bool{}
	var users []string
	for i := range contacts.Items {
		contact := &contacts.Items[i]
		if !contact.DeletionTimestamp.IsZero() || contact.Status.ProviderID == "" || !resendContactCurrent(contact) {
			continue
		}
		for _, user := range ContactSubjectIndexer(contact) {
			if !seen[user] {
				seen[user] = true
				users = append(users, user)
			}
		}
	}
	return users, nil
}

// UserDeleted satisfies People. A User being deleted counts, since that can't
// be undone.
func (m *MiloContacts) UserDeleted(ctx context.Context, userID string) (bool, error) {
	user := &iamv1alpha1.User{}
	found, err := m.getLive(ctx, userID, user)
	if err != nil {
		return false, fmt.Errorf("reading the user: %w", err)
	}
	return !found || !user.DeletionTimestamp.IsZero(), nil
}

// NeverApproved satisfies People. The PlatformAccess, named after the User, is
// what staff and fraud checks set; the User's status only follows it, and can
// lag. Milo treats a User without one as Pending, and sets that status.
//
// The PlatformAccess shows only the present, so someone approved and later
// rejected is told by what the User's status still shows: the old state, or
// that the approval email was due. Milo sends that email only to a verified
// address, so an approval withdrawn before the address was verified is missed.
func (m *MiloContacts) NeverApproved(ctx context.Context, userID string) (bool, error) {
	user := &iamv1alpha1.User{}
	found, err := m.getLive(ctx, userID, user)
	if err != nil {
		return false, fmt.Errorf("reading the user: %w", err)
	}
	if !found {
		return false, ErrUserNotFound
	}
	access := &iamv1alpha1.PlatformAccess{}
	found, err = m.getLive(ctx, userID, access)
	if err != nil {
		return false, fmt.Errorf("reading the platform access: %w", err)
	}
	state := user.Status.PlatformAccess
	if found {
		if access.Spec.UserRef.Name != userID {
			return false, errors.New("the platform access names another user")
		}
		if state == iamv1alpha1.PlatformAccessStateApproved || state == iamv1alpha1.PlatformAccessStateSuspended {
			return false, nil
		}
		state = access.Spec.State
	}
	if meta.FindStatusCondition(user.Status.Conditions,
		string(iamv1alpha1.UserWaitlistApprovedEmailSentCondition)) != nil {
		return false, nil
	}
	// Suspended usually follows Approved, so it isn't proof.
	return state == iamv1alpha1.PlatformAccessStatePending || state == iamv1alpha1.PlatformAccessStateRejected, nil
}

// Milo's user contact controller sets this condition on a User. Milo doesn't
// export the names; if they change, people count as lost again.
const (
	contactSyncedCondition     = "ContactSynced"
	awaitingVerificationReason = "AwaitingEmailVerification"
)

// Unverified satisfies People. Milo sets the reason only for someone approved.
// The address's state alone isn't enough: Milo had it before it began to
// withhold Contacts, when a missing Contact was a fault. Milo also sets the
// reason for someone who already has a Contact, so having one rules it out.
func (m *MiloContacts) Unverified(ctx context.Context, userID string) (bool, error) {
	user := &iamv1alpha1.User{}
	found, err := m.getLive(ctx, userID, user)
	if err != nil {
		return false, fmt.Errorf("reading the user: %w", err)
	}
	if !found {
		return false, ErrUserNotFound
	}
	synced := meta.FindStatusCondition(user.Status.Conditions, contactSyncedCondition)
	if user.Status.EmailVerification != iamv1alpha1.EmailVerificationStateUnverified ||
		synced == nil || synced.Status != metav1.ConditionFalse || synced.Reason != awaitingVerificationReason {
		return false, nil
	}
	contacts, err := m.contactsFor(ctx, userID, user.Spec.Email)
	return err == nil && len(contacts) == 0, err
}

// getLive reads a cluster-scoped object from Milo. found is false only when
// Milo says that very object doesn't exist: a 404 for the path, as from a
// proxy or while Milo doesn't serve the type, is an error.
func (m *MiloContacts) getLive(ctx context.Context, name string, obj client.Object) (found bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, liveCheckTimeout)
	defer cancel()
	err = m.Users.Get(ctx, client.ObjectKey{Name: name}, obj)
	var status apierrors.APIStatus
	if apierrors.IsNotFound(err) && errors.As(err, &status) {
		details := status.Status().Details
		if details != nil && details.Name == name &&
			!apierrors.HasStatusCause(err, metav1.CauseTypeUnexpectedServerResponse) {
			return false, nil
		}
	}
	return err == nil, err
}

// resendContactCurrent reports whether the Contact controller has handled
// the Contact's current spec. Until it has, status.providerID can still name
// the Resend contact for an address the Contact no longer has.
func resendContactCurrent(contact *notificationmiloapiscomv1alpha1.Contact) bool {
	cond := meta.FindStatusCondition(contact.Status.Conditions, notificationmiloapiscomv1alpha1.ContactUpdatedCondition)
	return cond != nil && cond.ObservedGeneration == contact.Generation
}
