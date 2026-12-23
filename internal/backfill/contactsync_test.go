package backfill

import (
	"context"
	"errors"
	"maps"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"golang.org/x/time/rate"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	finalizerpkg "sigs.k8s.io/controller-runtime/pkg/finalizer"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.miloapis.com/email-provider-resend/internal/controller"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/resendfake"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

func resendID(n int) string {
	return "00000000-0000-4000-8000-10000000000" + string(rune('0'+n))
}

// syncContact is a Contact applied to Resend at generation 1, with Resend
// contact resendID(n).
func syncContact(name string, n int, address, given string) *notificationmiloapiscomv1alpha1.Contact {
	c := &notificationmiloapiscomv1alpha1.Contact{
		ObjectMeta: metav1.ObjectMeta{Namespace: "milo-system", Name: name, Generation: 1},
		Spec:       notificationmiloapiscomv1alpha1.ContactSpec{Email: address, GivenName: given},
		Status:     notificationmiloapiscomv1alpha1.ContactStatus{ProviderID: resendID(n)},
	}
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: controller.ResendContactReadyCondition, Status: metav1.ConditionTrue, Reason: controller.ResendContactCreatedReason,
	})
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: notificationmiloapiscomv1alpha1.ContactUpdatedCondition, Status: metav1.ConditionTrue,
		Reason: notificationmiloapiscomv1alpha1.ContactUpdatedReason, ObservedGeneration: 1,
	})
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: controller.ResendContactSyncedCondition, Status: metav1.ConditionTrue,
		Reason: controller.ResendContactAppliedReason, ObservedGeneration: 1,
	})
	return c
}

type syncHarness struct {
	client   client.Client
	resend   *resendfake.Resend
	provider *emailprovider.ResendEmailProvider
	logs     *strings.Builder
	ctx      context.Context
}

func newSyncHarness(t *testing.T) *syncHarness {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h := &syncHarness{resend: resendfake.New(), logs: &strings.Builder{}}

	// 1: in sync; Resend stores the address in lower case, and Resend keeps a
	// family name the Contact cleared.
	h.resend.Add(&resendfake.Contact{ID: resendID(1), Email: "in-sync@example.test", First: "Ann", Last: "Old"})
	// 2: stuck on an old address, with the person's opt-outs.
	h.resend.Add(&resendfake.Contact{ID: resendID(2), Email: "old-address@example.test", First: "Bo",
		Unsubscribed: true, Topics: map[string]string{resendfake.TopicNews: "opt_out"}})
	// 3: stuck on an old name.
	h.resend.Add(&resendfake.Contact{ID: resendID(3), Email: "renamed@example.test", First: "Old"})
	// 4: Resend contact gone.
	// 5: a change the controller still has to apply.
	h.resend.Add(&resendfake.Contact{ID: resendID(5), Email: "pending-old@example.test"})

	// 7: shared by two Contacts that give it different names.
	h.resend.Add(&resendfake.Contact{ID: resendID(7), Email: "shared@example.test", First: "Cy"})
	// 8: the new contact of a move whose old contact, 9, was never deleted.
	h.resend.Add(&resendfake.Contact{ID: resendID(8), Email: "moved-on@example.test"})
	// The person unsubscribed from mail to the old address after the copy.
	h.resend.Add(&resendfake.Contact{ID: resendID(9), Email: "moved-from@example.test", Unsubscribed: true,
		Topics: map[string]string{resendfake.TopicNews: "opt_out"}})

	unfinished := syncContact("unfinished-move", 8, "moved-on@example.test", "")
	meta.SetStatusCondition(&unfinished.Status.Conditions, metav1.Condition{
		Type: controller.ResendContactMoveCondition, Status: metav1.ConditionTrue,
		Reason: controller.ResendContactMovePendingReason, Message: resendID(9), ObservedGeneration: 1,
	})
	deletedInResend := syncContact("deleted-in-resend", 6, "deleted@example.test", "")
	meta.SetStatusCondition(&deletedInResend.Status.Conditions, metav1.Condition{
		Type: notificationmiloapiscomv1alpha1.ContactDeletedCondition, Status: metav1.ConditionTrue,
		Reason: notificationmiloapiscomv1alpha1.ContactDeletedReason, ObservedGeneration: 1,
	})
	pending := syncContact("pending", 5, "pending-new@example.test", "")
	pending.Generation = 2
	notCreated := syncContact("not-created", 6, "new@example.test", "")
	meta.RemoveStatusCondition(&notCreated.Status.Conditions, controller.ResendContactReadyCondition)

	h.client = fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&notificationmiloapiscomv1alpha1.Contact{}).
		WithIndex(&notificationmiloapiscomv1alpha1.Contact{}, "contact-status-providerID", func(o client.Object) []string {
			return []string{o.(*notificationmiloapiscomv1alpha1.Contact).Status.ProviderID}
		}).
		WithIndex(&notificationmiloapiscomv1alpha1.ContactGroupMembership{}, "contact-namespaced-index", func(o client.Object) []string {
			m := o.(*notificationmiloapiscomv1alpha1.ContactGroupMembership)
			return []string{m.Spec.ContactRef.Namespace + "|" + m.Spec.ContactRef.Name}
		}).
		WithObjects(
			syncContact("in-sync", 1, "In-Sync@example.test", "Ann"),
			syncContact("moved", 2, "new-address@example.test", "Bo"),
			syncContact("renamed", 3, "renamed@example.test", "New"),
			syncContact("gone", 4, "gone@example.test", ""),
			syncContact("shared-a", 7, "shared@example.test", "Cy"),
			syncContact("shared-b", 7, "shared@example.test", "Di"),
			pending, notCreated, unfinished, deletedInResend,
		).Build()

	srv := httptest.NewServer(h.resend)
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	h.provider = emailprovider.NewResendEmailProviderWithBaseURL("re_test", base)
	h.ctx = logf.IntoContext(context.Background(), funcr.New(func(prefix, args string) {
		h.logs.WriteString(prefix + " " + args + "\n")
	}, funcr.Options{Verbosity: 10}))
	return h
}

// run runs the repair. With apply, a controller runs beside it, as in a
// cluster, and the names of the Contacts it applied are returned.
func (h *syncHarness) run(t *testing.T, apply bool) (ContactSyncResult, map[string]bool) {
	t.Helper()
	stop := func() map[string]bool { return nil }
	if apply {
		stop = h.startController(t)
	}
	result, err := ContactSync(h.ctx, h.options(apply))
	applied := stop()
	if err != nil {
		t.Fatalf("ContactSync: %v", err)
	}
	return result, applied
}

func (h *syncHarness) options(apply bool) ContactSyncOptions {
	return ContactSyncOptions{Client: h.client, Provider: h.provider, Apply: apply,
		MarkLimiter: rate.NewLimiter(rate.Inf, 1), ApplyTimeout: 5 * time.Second, PollInterval: time.Millisecond}
}

// startController reconciles every Contact the repair marks, as a
// controller that reads ResendContactSynced does. stop returns the names of
// the Contacts it reconciled.
func (h *syncHarness) startController(t *testing.T) (stop func() map[string]bool) {
	t.Helper()
	r := &controller.ContactController{Client: h.client, EmailProvider: *emailprovider.NewService(h.provider, "from", "")}
	r.Finalizers = finalizerpkg.NewFinalizers()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan map[string]bool)
	go func() {
		reconciled := map[string]bool{}
		defer func() { done <- reconciled }()
		for ctx.Err() == nil {
			contacts := &notificationmiloapiscomv1alpha1.ContactList{}
			if err := h.client.List(ctx, contacts); err != nil {
				continue
			}
			for i := range contacts.Items {
				c := &contacts.Items[i]
				synced := meta.FindStatusCondition(c.Status.Conditions, controller.ResendContactSyncedCondition)
				if synced == nil || synced.ObservedGeneration != 0 {
					continue
				}
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}); err == nil {
					reconciled[c.Name] = true
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	return func() map[string]bool {
		cancel()
		return <-done
	}
}

func (h *syncHarness) syncedGeneration(t *testing.T, name string) int64 {
	t.Helper()
	c := &notificationmiloapiscomv1alpha1.Contact{}
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: "milo-system", Name: name}, c); err != nil {
		t.Fatal(err)
	}
	return meta.FindStatusCondition(c.Status.Conditions, controller.ResendContactSyncedCondition).ObservedGeneration
}

func TestContactSync_DryRunCountsAndWritesNothing(t *testing.T) {
	h := newSyncHarness(t)
	got, _ := h.run(t, false)
	want := ContactSyncResult{Checked: 6, InSync: 2, Stuck: 2, UnfinishedMoves: 1, Missing: 1, Conflicting: 1, Skipped: 3}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for _, name := range []string{"moved", "renamed", "gone", "unfinished-move", "shared-b"} {
		if h.syncedGeneration(t, name) != 1 {
			t.Fatalf("a dry run marked %s", name)
		}
	}
	h.resend.Mu.Lock()
	defer h.resend.Mu.Unlock()
	for _, call := range h.resend.Calls {
		if !strings.HasPrefix(call, "GET ") {
			t.Fatalf("the job wrote to Resend: %v", h.resend.Calls)
		}
	}
}

// The logs hold counts only: no address or name.
func TestContactSync_LogsCountsOnly(t *testing.T) {
	h := newSyncHarness(t)
	h.run(t, true)
	logs := h.logs.String()
	for _, personal := range []string{"@", "Ann", "Bo", "Old", "New", "Cy", "Di"} {
		if strings.Contains(logs, personal) {
			t.Fatalf("%q was logged:\n%s", personal, logs)
		}
	}
	if !strings.Contains(logs, `"stuck"=2`) {
		t.Fatalf("the counts were not logged:\n%s", logs)
	}
}

func (h *syncHarness) reconcile(t *testing.T, name string) {
	t.Helper()
	r := &controller.ContactController{Client: h.client, EmailProvider: *emailprovider.NewService(h.provider, "from", "")}
	r.Finalizers = finalizerpkg.NewFinalizers()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "milo-system", Name: name}}); err != nil {
		t.Fatalf("reconcile %s: %v", name, err)
	}
}

// Applied, only stuck Contacts and unfinished moves are marked. The
// controller then moves the stuck one to its address through the normal
// update path, keeping its unsubscribe and topic choices, and deletes the
// old contact of the unfinished move. A Contact whose Resend contact is gone
// is not marked, so nobody is created in Resend again.
func TestContactSync_ApplyMarksStuckContactsForTheController(t *testing.T) {
	h := newSyncHarness(t)
	got, applied := h.run(t, true)
	if got.Marked != 3 || got.Applied != 3 {
		t.Fatalf("got %+v", got)
	}
	if want := map[string]bool{"moved": true, "renamed": true, "unfinished-move": true}; !maps.Equal(applied, want) {
		t.Fatalf("the controller applied %v, want %v", applied, want)
	}
	for _, name := range []string{"moved", "renamed", "unfinished-move"} {
		if g := h.syncedGeneration(t, name); g != 1 {
			t.Fatalf("%s: Synced generation %d after the controller applied it", name, g)
		}
	}
	h.reconcile(t, "gone")
	h.resend.Mu.Lock()
	defer h.resend.Mu.Unlock()
	if len(h.resend.Resubscribed) > 0 {
		t.Fatalf("the repair subscribed someone: %v", h.resend.Resubscribed)
	}
	for _, c := range h.resend.Contacts {
		if strings.EqualFold(c.Email, "gone@example.test") {
			t.Fatal("the missing contact was created again")
		}
	}
	var moved *resendfake.Contact
	for _, c := range h.resend.Contacts {
		if c.Email == "new-address@example.test" {
			moved = c
		}
	}
	if moved == nil || !moved.Unsubscribed || moved.Topics[resendfake.TopicNews] != "opt_out" {
		t.Fatalf("the person was not moved with their choices: %+v", moved)
	}
	if _, oldLeft := h.resend.Contacts[resendID(2)]; oldLeft {
		t.Fatal("the old address's contact was not removed")
	}
	if _, oldLeft := h.resend.Contacts[resendID(9)]; oldLeft {
		t.Fatal("the unfinished move's old contact was not removed")
	}
	if moved := h.resend.Contacts[resendID(8)]; !moved.Unsubscribed || moved.Topics[resendfake.TopicNews] != "opt_out" {
		t.Fatalf("the old contact's opt-outs were not carried before its delete: %+v", moved)
	}
}

// With no controller that reads ResendContactSynced, the repair stops after
// the first mark: only one Contact is left marked, and nothing builds up for
// a later controller to apply at once.
func TestContactSync_StopsWhenTheControllerIgnoresMarks(t *testing.T) {
	h := newSyncHarness(t)
	opts := h.options(true)
	opts.ApplyTimeout = 50 * time.Millisecond
	got, err := ContactSync(h.ctx, opts)
	if !errors.Is(err, ErrNotApplied) {
		t.Fatalf("got %v, want ErrNotApplied", err)
	}
	if got.Marked != 1 || got.Applied != 0 {
		t.Fatalf("got %+v", got)
	}
	marked := 0
	for _, name := range []string{"moved", "renamed", "unfinished-move"} {
		if h.syncedGeneration(t, name) == 0 {
			marked++
		}
	}
	if marked != 1 {
		t.Fatalf("%d Contacts left marked, want 1", marked)
	}
}

// A rerun first waits for the Contact an earlier run left marked. With no
// controller applying marks, it stops without marking another; with one, it
// goes on once that Contact is applied.
func TestContactSync_RerunWaitsForEarlierMark(t *testing.T) {
	h := newSyncHarness(t)
	opts := h.options(true)
	opts.ApplyTimeout = 50 * time.Millisecond
	if _, err := ContactSync(h.ctx, opts); !errors.Is(err, ErrNotApplied) {
		t.Fatalf("first run: got %v, want ErrNotApplied", err)
	}

	got, err := ContactSync(h.ctx, opts)
	if !errors.Is(err, ErrNotApplied) {
		t.Fatalf("rerun: got %v, want ErrNotApplied", err)
	}
	if got.Outstanding != 1 || got.Marked != 0 {
		t.Fatalf("rerun: got %+v", got)
	}
	marked := 0
	for _, name := range []string{"moved", "renamed", "unfinished-move"} {
		if h.syncedGeneration(t, name) == 0 {
			marked++
		}
	}
	if marked != 1 {
		t.Fatalf("%d Contacts left marked after the rerun, want 1", marked)
	}

	got, applied := h.run(t, true)
	if got.Outstanding != 1 || got.Marked != 2 || got.Applied != 3 {
		t.Fatalf("run with a controller: got %+v", got)
	}
	if want := map[string]bool{"moved": true, "renamed": true, "unfinished-move": true}; !maps.Equal(applied, want) {
		t.Fatalf("the controller applied %v, want %v", applied, want)
	}
}

// A Contact deleted while marked takes its mark with it and is not counted
// as applied.
func TestContactSync_DeletedWhileMarkedIsNotApplied(t *testing.T) {
	h := newSyncHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			contacts := &notificationmiloapiscomv1alpha1.ContactList{}
			if err := h.client.List(ctx, contacts); err == nil {
				for i := range contacts.Items {
					if isMarked(&contacts.Items[i]) {
						_ = h.client.Delete(ctx, &contacts.Items[i])
					}
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	got, err := ContactSync(h.ctx, h.options(true))
	cancel()
	<-done
	if err != nil {
		t.Fatalf("ContactSync: %v", err)
	}
	if got.Marked != 3 || got.Applied != 0 {
		t.Fatalf("got %+v", got)
	}
}

// failingMarkedReads makes a client whose reads of a marked Contact fail
// while fail returns true, as when the API server is unavailable.
func (h *syncHarness) failingMarkedReads(fail func() bool) client.Client {
	return interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
			opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if contact, ok := obj.(*notificationmiloapiscomv1alpha1.Contact); ok && isMarked(contact) && fail() {
				return apierrors.NewServiceUnavailable("unavailable for in-sync@example.test")
			}
			return nil
		},
	})
}

// A marked Contact that can't be read up to the deadline is reported as a
// failed read, by class only, not blamed on the controller.
func TestContactSync_FailingReadIsNotBlamedOnTheController(t *testing.T) {
	h := newSyncHarness(t)
	opts := h.options(true)
	opts.ApplyTimeout = 50 * time.Millisecond
	opts.Client = h.failingMarkedReads(func() bool { return true })
	_, err := ContactSync(h.ctx, opts)
	if !errors.Is(err, ErrMarkedReadFailed) || errors.Is(err, ErrNotApplied) {
		t.Fatalf("got %v, want ErrMarkedReadFailed", err)
	}
	if !strings.Contains(err.Error(), string(metav1.StatusReasonServiceUnavailable)) || strings.Contains(err.Error(), "@") {
		t.Fatalf("want the reason and no address, got %v", err)
	}
}

// Reads of a marked Contact that fail and then recover don't stop the run.
func TestContactSync_RecoveredReadPasses(t *testing.T) {
	h := newSyncHarness(t)
	var mu sync.Mutex
	failures := 3
	opts := h.options(true)
	opts.Client = h.failingMarkedReads(func() bool {
		mu.Lock()
		defer mu.Unlock()
		failures--
		return failures >= 0
	})
	stop := h.startController(t)
	got, err := ContactSync(h.ctx, opts)
	stop()
	if err != nil {
		t.Fatalf("ContactSync: %v", err)
	}
	if got.Marked != 3 || got.Applied != 3 {
		t.Fatalf("got %+v", got)
	}
}

// A read that fails and then recovers, for a Contact the controller never
// applies, is blamed on the controller, not the read.
func TestContactSync_RecoveredReadOfUnappliedContactIsNotApplied(t *testing.T) {
	h := newSyncHarness(t)
	var mu sync.Mutex
	failures := 2
	opts := h.options(true)
	opts.ApplyTimeout = 100 * time.Millisecond
	opts.Client = h.failingMarkedReads(func() bool {
		mu.Lock()
		defer mu.Unlock()
		failures--
		return failures >= 0
	})
	if _, err := ContactSync(h.ctx, opts); !errors.Is(err, ErrNotApplied) {
		t.Fatalf("got %v, want ErrNotApplied", err)
	}
}

// A run cancelled while marking, such as one that lost its lock, stops at
// once with the context's error.
func TestContactSync_CancelDuringMarkStops(t *testing.T) {
	h := newSyncHarness(t)
	ctx, cancel := context.WithCancelCause(h.ctx)
	lost := errors.New("lost the lock")
	opts := h.options(true)
	opts.Client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			patch client.Patch, o ...client.SubResourcePatchOption) error {
			cancel(lost)
			return ctx.Err()
		},
	})
	got, err := ContactSync(ctx, opts)
	if !errors.Is(err, context.Canceled) || !errors.Is(context.Cause(ctx), lost) {
		t.Fatalf("got %v (cause %v), want the run cancelled", err, context.Cause(ctx))
	}
	if got.Marked != 0 || got.Failed != 0 {
		t.Fatalf("got %+v", got)
	}
}

// A run cancelled while reading a Contact again stops at once.
func TestContactSync_CancelDuringReadStops(t *testing.T) {
	h := newSyncHarness(t)
	ctx, cancel := context.WithCancelCause(h.ctx)
	opts := h.options(true)
	opts.Client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
			o ...client.GetOption) error {
			cancel(errors.New("lost the lock"))
			return ctx.Err()
		},
	})
	got, err := ContactSync(ctx, opts)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want the run cancelled", err)
	}
	if got.Failed != 0 || got.Checked != 0 {
		t.Fatalf("got %+v", got)
	}
}

// A dry run needs no controller.
func TestContactSync_DryRunNeedsNoController(t *testing.T) {
	h := newSyncHarness(t)
	opts := h.options(false)
	opts.ApplyTimeout = time.Millisecond
	if _, err := ContactSync(h.ctx, opts); err != nil {
		t.Fatalf("ContactSync: %v", err)
	}
}

// Marking goes through the mark limiter.
func TestContactSync_MarkingIsPaced(t *testing.T) {
	h := newSyncHarness(t)
	_, err := ContactSync(h.ctx, ContactSyncOptions{Client: h.client, Provider: h.provider, Apply: true,
		MarkLimiter: rate.NewLimiter(0, 0)})
	if err == nil {
		t.Fatal("want the limiter to refuse")
	}
	if h.syncedGeneration(t, "moved") != 1 {
		t.Fatal("a Contact was marked without the limiter")
	}
}

// An unfinished move whose current Resend contact is gone is only counted:
// marking it would have the controller create a new, subscribed contact. One
// whose old contact is already gone is marked, and the controller creates
// nothing.
func TestContactSync_UnfinishedMoveIsMarkedOnlyIfItsContactExists(t *testing.T) {
	for name, tc := range map[string]struct {
		remove      string
		wantMarked  bool
		wantMissing int
	}{
		"current contact gone": {remove: resendID(8), wantMissing: 2},
		"old contact gone":     {remove: resendID(9), wantMarked: true, wantMissing: 1},
	} {
		t.Run(name, func(t *testing.T) {
			h := newSyncHarness(t)
			h.resend.Mu.Lock()
			delete(h.resend.Contacts, tc.remove)
			h.resend.Mu.Unlock()

			before := h.contactCount()
			got, applied := h.run(t, true)
			if got.Missing != tc.wantMissing {
				t.Fatalf("got %+v", got)
			}
			if applied["unfinished-move"] != tc.wantMarked {
				t.Fatalf("marked = %v, want %v", applied["unfinished-move"], tc.wantMarked)
			}
			h.reconcile(t, "unfinished-move")
			if after := h.contactCount(); after > before {
				t.Fatalf("a Resend contact was created: %d, then %d", before, after)
			}
		})
	}
}

func (h *syncHarness) edit(t *testing.T, name string, change func(*notificationmiloapiscomv1alpha1.Contact)) {
	t.Helper()
	c := &notificationmiloapiscomv1alpha1.Contact{}
	key := types.NamespacedName{Namespace: "milo-system", Name: name}
	if err := h.client.Get(context.Background(), key, c); err != nil {
		t.Fatal(err)
	}
	change(c)
	if err := h.client.Update(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	// The spec update returns the stored status; change it again.
	change(c)
	if err := h.client.Status().Update(context.Background(), c); err != nil {
		t.Fatal(err)
	}
}

// A Contact sharing a stale Resend contact is repaired when the other
// sharer leaves its name empty or is recorded as deleted in Resend, since
// neither gives the contact a name.
func TestContactSync_SharerWithoutNameIsNoConflict(t *testing.T) {
	for name, quiet := range map[string]func(*notificationmiloapiscomv1alpha1.Contact){
		"empty name": func(c *notificationmiloapiscomv1alpha1.Contact) { c.Spec.GivenName = "" },
		"deleted in Resend": func(c *notificationmiloapiscomv1alpha1.Contact) {
			meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
				Type: notificationmiloapiscomv1alpha1.ContactDeletedCondition, Status: metav1.ConditionTrue,
				Reason: notificationmiloapiscomv1alpha1.ContactDeletedReason,
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newSyncHarness(t)
			h.edit(t, "shared-a", func(c *notificationmiloapiscomv1alpha1.Contact) { c.Spec.GivenName = "Cz" })
			h.edit(t, "shared-b", quiet)
			if got, _ := h.run(t, false); got.Conflicting != 0 || got.Stuck != 3 {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

// An unfinished move whose Resend contact another Contact names differently
// is counted as conflicting and not marked.
func TestContactSync_ConflictingUnfinishedMoveIsNotMarked(t *testing.T) {
	h := newSyncHarness(t)
	h.edit(t, "unfinished-move", func(c *notificationmiloapiscomv1alpha1.Contact) { c.Spec.GivenName = "Ed" })
	h.edit(t, "in-sync", func(c *notificationmiloapiscomv1alpha1.Contact) {
		c.Spec.GivenName = "Fa"
		c.Status.ProviderID = resendID(8)
	})
	got, _ := h.run(t, true)
	if got.UnfinishedMoves != 0 || got.Conflicting != 3 {
		t.Fatalf("got %+v", got)
	}
	if h.syncedGeneration(t, "unfinished-move") != 1 {
		t.Fatal("a conflicting unfinished move was marked")
	}
}

func (h *syncHarness) contactCount() int {
	h.resend.Mu.Lock()
	defer h.resend.Mu.Unlock()
	return len(h.resend.Contacts)
}
