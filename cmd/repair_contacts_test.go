package main

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"golang.org/x/time/rate"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"go.miloapis.com/email-provider-resend/internal/backfill"
	"go.miloapis.com/email-provider-resend/internal/controller"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	"go.miloapis.com/email-provider-resend/internal/emailprovider/resendfake"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

func TestRepairContactsRejectsBadFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		key  string
		want string
	}{
		"zero rate":     {[]string{"--requests-per-second", "0"}, "re_test", "--requests-per-second"},
		"rate over 2":   {[]string{"--requests-per-second", "3"}, "re_test", "--requests-per-second"},
		"zero marks":    {[]string{"--marks-per-minute", "0"}, "re_test", "--marks-per-minute"},
		"marks over 12": {[]string{"--marks-per-minute", "13"}, "re_test", "--marks-per-minute"},
		"no key":        {nil, "", "RESEND_API_KEY must be set"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("RESEND_API_KEY", tc.key)
			t.Setenv("KUBECONFIG", t.TempDir()+"/missing")
			cmd := createRepairContactsCommand()
			cmd.SetArgs(tc.args)
			cmd.SilenceUsage, cmd.SilenceErrors = true, true
			if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRepairContactsIsDryRunByDefault(t *testing.T) {
	if f := createRepairContactsCommand().Flags().Lookup("apply"); f == nil || f.DefValue != "false" {
		t.Fatalf("--apply must default to false, got %+v", f)
	}
}

func repairFakes(t *testing.T, objs ...client.Object) (client.Client, emailprovider.EmailProvider) {
	t.Helper()
	return repairFakesWithResend(t, nil, objs...)
}

func repairFakesWithResend(
	t *testing.T, resendContact *resendfake.Contact, objs ...client.Object,
) (client.Client, emailprovider.EmailProvider) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&notificationmiloapiscomv1alpha1.Contact{}).Build()
	fakeResend := resendfake.New()
	if resendContact != nil {
		fakeResend.Add(resendContact)
	}
	srv := httptest.NewServer(fakeResend)
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL + "/")
	return c, emailprovider.NewResendEmailProviderWithBaseURL("re_test", base)
}

func heldLock() *coordinationv1.Lease {
	now := metav1.NewMicroTime(time.Now())
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "milo-system", Name: backfill.RepairLockName},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("another-run"),
			LeaseDurationSeconds: ptr.To(int32(30)), RenewTime: &now},
	}
}

func repairOpts(apply bool) repairOptions {
	return repairOptions{apply: apply, lockNamespace: "milo-system", holder: "this-run",
		readLimiter: rate.NewLimiter(rate.Inf, 1), markLimiter: rate.NewLimiter(rate.Inf, 1)}
}

// --apply refuses while another run holds the lock; a dry run doesn't take it.
func TestRepairContacts_LockOnlyForApply(t *testing.T) {
	c, provider := repairFakes(t, heldLock())
	if err := repairContacts(context.Background(), c, provider, repairOpts(true)); !errors.Is(err, backfill.ErrRunLocked) {
		t.Fatalf("apply: got %v, want ErrRunLocked", err)
	}
	if err := repairContacts(context.Background(), c, provider, repairOpts(false)); err != nil {
		t.Fatalf("dry run: %v", err)
	}
}

// An --apply run releases its lock when it ends.
func TestRepairContacts_ApplyReleasesTheLock(t *testing.T) {
	c, provider := repairFakes(t)
	if err := repairContacts(context.Background(), c, provider, repairOpts(true)); err != nil {
		t.Fatalf("apply: %v", err)
	}
	err := c.Get(context.Background(), client.ObjectKey{Namespace: "milo-system", Name: backfill.RepairLockName},
		&coordinationv1.Lease{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("the lock was left behind: %v", err)
	}
}

// A run that loses its lock while marking stops and reports the lost lock.
func TestRepairContacts_LostLockStopsTheRun(t *testing.T) {
	contact := &notificationmiloapiscomv1alpha1.Contact{
		ObjectMeta: metav1.ObjectMeta{Namespace: "milo-system", Name: "user-1", Generation: 1},
		Spec:       notificationmiloapiscomv1alpha1.ContactSpec{Email: "new@example.test"},
		Status:     notificationmiloapiscomv1alpha1.ContactStatus{ProviderID: "00000000-0000-4000-8000-100000000001"},
	}
	for _, cond := range []metav1.Condition{
		{Type: controller.ResendContactReadyCondition, Status: metav1.ConditionTrue,
			Reason: controller.ResendContactCreatedReason},
		{Type: controller.ResendContactSyncedCondition, Status: metav1.ConditionTrue,
			Reason: controller.ResendContactAppliedReason, ObservedGeneration: 1},
	} {
		meta.SetStatusCondition(&contact.Status.Conditions, cond)
	}
	stale := &resendfake.Contact{ID: contact.Status.ProviderID, Email: "old@example.test"}
	base, provider := repairFakesWithResend(t, stale, contact)
	// Another holder takes the lock while the run marks the Contact.
	c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			patch client.Patch, o ...client.SubResourcePatchOption) error {
			lease := &coordinationv1.Lease{}
			key := client.ObjectKey{Namespace: "milo-system", Name: backfill.RepairLockName}
			if err := c.Get(context.Background(), key, lease); err != nil {
				return err
			}
			lease.Spec.HolderIdentity = ptr.To("another-run")
			if err := c.Update(context.Background(), lease); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	opts := repairOpts(true)
	opts.lockDuration = 600 * time.Millisecond
	if err := repairContacts(context.Background(), c, provider, opts); !errors.Is(err, backfill.ErrRunLockLost) {
		t.Fatalf("got %v, want ErrRunLockLost", err)
	}
}
