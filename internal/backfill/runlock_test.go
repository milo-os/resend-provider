package backfill

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func lockClient(t *testing.T) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).Build()
}

func lockOptions(c client.Client, holder string, now time.Time) RunLockOptions {
	return RunLockOptions{Client: c, Namespace: "milo-system", Holder: holder,
		Duration: 30 * time.Second, RenewEvery: time.Hour, Now: func() time.Time { return now },
		Sleep: func(context.Context, time.Duration) error { return nil }}
}

func lockKey() client.ObjectKey {
	return client.ObjectKey{Namespace: "milo-system", Name: RepairLockName}
}

func TestRunLock_SecondRunIsRefusedUntilRelease(t *testing.T) {
	c := lockClient(t)
	now := time.Now()
	_, release, err := AcquireRunLock(context.Background(), lockOptions(c, "a", now))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := AcquireRunLock(context.Background(), lockOptions(c, "b", now)); !errors.Is(err, ErrRunLocked) {
		t.Fatalf("got %v, want ErrRunLocked", err)
	}
	release()
	_, releaseB, err := AcquireRunLock(context.Background(), lockOptions(c, "b", now))
	if err != nil {
		t.Fatalf("after release: %v", err)
	}
	releaseB()
}

// A killed run neither renews nor releases: its lock blocks the next run
// only until it expires.
func TestRunLock_KilledRunExpires(t *testing.T) {
	c := lockClient(t)
	start := time.Now()
	ctx, kill := context.WithCancel(context.Background())
	if _, _, err := AcquireRunLock(ctx, lockOptions(c, "killed", start)); err != nil {
		t.Fatal(err)
	}
	kill()

	if _, _, err := AcquireRunLock(context.Background(), lockOptions(c, "next", start.Add(29*time.Second))); !errors.Is(err, ErrRunLocked) {
		t.Fatalf("within the duration: got %v, want ErrRunLocked", err)
	}
	_, release, err := AcquireRunLock(context.Background(), lockOptions(c, "next", start.Add(31*time.Second)))
	if err != nil {
		t.Fatalf("after expiry: %v", err)
	}
	release()
}

// Runs started together: exactly one gets the lock.
func TestRunLock_OneOfConcurrentRunsWins(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("earlier lock expired=%v", expired), func(t *testing.T) {
			c := lockClient(t)
			now := time.Now()
			if expired {
				ctx, kill := context.WithCancel(context.Background())
				if _, _, err := AcquireRunLock(ctx, lockOptions(c, "killed", now.Add(-time.Minute))); err != nil {
					t.Fatal(err)
				}
				kill()
			}
			var wg sync.WaitGroup
			var mu sync.Mutex
			won := 0
			for i := range 10 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, _, err := AcquireRunLock(context.Background(), lockOptions(c, fmt.Sprint("run-", i), now))
					switch {
					case err == nil:
						mu.Lock()
						won++
						mu.Unlock()
					case !errors.Is(err, ErrRunLocked):
						t.Errorf("unexpected error: %v", err)
					}
				}()
			}
			wg.Wait()
			if won != 1 {
				t.Fatalf("%d runs got the lock, want 1", won)
			}
		})
	}
}

// A run whose lock another holder took stops: its context is cancelled.
func TestRunLock_LostLockStopsTheRun(t *testing.T) {
	c := lockClient(t)
	opts := lockOptions(c, "a", time.Now())
	opts.RenewEvery = time.Millisecond
	ctx, release, err := AcquireRunLock(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	lease := &coordinationv1.Lease{}
	key := client.ObjectKey{Namespace: "milo-system", Name: RepairLockName}
	for {
		if err := c.Get(context.Background(), key, lease); err != nil {
			t.Fatal(err)
		}
		lease.Spec.HolderIdentity = ptr.To("b")
		if err := c.Update(context.Background(), lease); err == nil {
			break
		}
	}
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the run kept going without the lock")
	}
	if !errors.Is(context.Cause(ctx), ErrRunLockLost) {
		t.Fatalf("cause %v, want ErrRunLockLost", context.Cause(ctx))
	}
	// Releasing leaves the new holder's Lease alone.
	release()
	if err := c.Get(context.Background(), key, lease); err != nil || ptr.Deref(lease.Spec.HolderIdentity, "") != "b" {
		t.Fatalf("release removed another holder's lock: %v %+v", err, lease.Spec)
	}
}

// A Lease that looks expired by the contender's clock, but whose holder is
// still renewing it, is not taken: the contender watches it for a whole
// duration first.
func TestRunLock_LiveHolderWithSkewedClockKeepsTheLock(t *testing.T) {
	c := lockClient(t)
	now := time.Now()
	if _, _, err := AcquireRunLock(context.Background(), lockOptions(c, "a", now)); err != nil {
		t.Fatal(err)
	}
	// The contender's clock runs a minute ahead.
	opts := lockOptions(c, "b", now.Add(time.Minute))
	opts.Sleep = func(context.Context, time.Duration) error {
		// The holder renews while the contender watches.
		lease := &coordinationv1.Lease{}
		if err := c.Get(context.Background(), lockKey(), lease); err != nil {
			return err
		}
		renewed := metav1.NewMicroTime(now.Add(10 * time.Second))
		lease.Spec.RenewTime = &renewed
		return c.Update(context.Background(), lease)
	}
	if _, _, err := AcquireRunLock(context.Background(), opts); !errors.Is(err, ErrRunLocked) {
		t.Fatalf("got %v, want ErrRunLocked", err)
	}
}

// A run that can't renew stops at the renew deadline, before its Lease
// expires for others, whether renew calls fail or hang.
func TestRunLock_StopsBeforeExpiryWhenRenewalFails(t *testing.T) {
	for name, renewFails := range map[string]func(ctx context.Context) error{
		"failing": func(context.Context) error { return apierrors.NewServiceUnavailable("down") },
		"hanging": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			var broken atomic.Bool
			c := interceptor.NewClient(lockClient(t).(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if broken.Load() {
						return renewFails(ctx)
					}
					return c.Update(ctx, obj, opts...)
				},
			})
			opts := lockOptions(c, "a", time.Now())
			opts.Now = time.Now
			opts.Duration = 600 * time.Millisecond
			opts.RenewEvery = 50 * time.Millisecond
			start := time.Now()
			ctx, release, err := AcquireRunLock(context.Background(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			broken.Store(true)
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the run kept going without renewing")
			}
			if elapsed := time.Since(start); elapsed >= opts.Duration {
				t.Fatalf("stopped after %s, not before the Lease expired at %s", elapsed, opts.Duration)
			}
			if !errors.Is(context.Cause(ctx), ErrRunLockLost) {
				t.Fatalf("cause %v, want ErrRunLockLost", context.Cause(ctx))
			}
		})
	}
}

// A run that renews keeps its lock past the duration.
func TestRunLock_RenewingKeepsTheLock(t *testing.T) {
	c := lockClient(t)
	var mu sync.Mutex
	now := time.Now()
	opts := lockOptions(c, "a", now)
	opts.Now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	opts.RenewEvery = time.Millisecond
	ctx, release, err := AcquireRunLock(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	mu.Lock()
	now = now.Add(time.Minute)
	later := now
	mu.Unlock()
	time.Sleep(50 * time.Millisecond)
	if ctx.Err() != nil {
		t.Fatalf("lost the lock: %v", context.Cause(ctx))
	}
	if _, _, err := AcquireRunLock(context.Background(), lockOptions(c, "b", later.Add(time.Second))); !errors.Is(err, ErrRunLocked) {
		t.Fatalf("got %v, want ErrRunLocked", err)
	}
}

// One failed or hung renewal doesn't stop a run: the next try, within the
// renew deadline, renews the Lease.
func TestRunLock_OneBadRenewalIsRetried(t *testing.T) {
	for name, renewFails := range map[string]func(ctx context.Context) error{
		"failing": func(context.Context) error { return apierrors.NewServiceUnavailable("down") },
		// The per-call timeout ends the hung call so the next try can run.
		"hanging": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			c := interceptor.NewClient(lockClient(t).(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if calls.Add(1) == 1 {
						return renewFails(ctx)
					}
					return c.Update(ctx, obj, opts...)
				},
			})
			opts := lockOptions(c, "a", time.Now())
			opts.Now = time.Now
			opts.Duration = 600 * time.Millisecond
			opts.RenewEvery = 0
			ctx, release, err := AcquireRunLock(context.Background(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			time.Sleep(2 * opts.Duration)
			if ctx.Err() != nil {
				t.Fatalf("one bad renewal stopped the run: %v", context.Cause(ctx))
			}
		})
	}
}

// A Lease released while a run watches it is free: the run takes it.
func TestRunLock_LeaseReleasedWhileWatchedIsTaken(t *testing.T) {
	c := lockClient(t)
	start := time.Now()
	ctx, kill := context.WithCancel(context.Background())
	if _, _, err := AcquireRunLock(ctx, lockOptions(c, "killed", start)); err != nil {
		t.Fatal(err)
	}
	kill()
	opts := lockOptions(c, "next", start.Add(time.Minute))
	opts.Sleep = func(context.Context, time.Duration) error {
		return c.Delete(context.Background(), &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
			Namespace: "milo-system", Name: RepairLockName}})
	}
	_, release, err := AcquireRunLock(context.Background(), opts)
	if err != nil {
		t.Fatalf("got %v, want the lock", err)
	}
	defer release()
	lease := &coordinationv1.Lease{}
	if err := c.Get(context.Background(), lockKey(), lease); err != nil || ptr.Deref(lease.Spec.HolderIdentity, "") != "next" {
		t.Fatalf("the Lease is not held by the new run: %v %+v", err, lease.Spec)
	}
}
