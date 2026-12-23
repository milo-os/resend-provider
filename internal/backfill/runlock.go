package backfill

import (
	"context"
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// RepairLockName is the Lease that lets one repair-contacts --apply run work
// at a time. Each run waits for the controller to apply a marked Contact
// before marking another, but two runs at once would each mark one.
const RepairLockName = "email-provider-resend-repair-contacts"

var (
	// ErrRunLocked is returned when another run holds the lock.
	ErrRunLocked = errors.New("another repair-contacts --apply run holds the lock")
	// ErrRunLockLost cancels a run's context when it can no longer show it
	// holds the lock, so it stops marking.
	ErrRunLockLost = errors.New("the repair-contacts lock was lost")
)

// RunLockOptions configures AcquireRunLock.
type RunLockOptions struct {
	Client    client.Client
	Namespace string
	// Holder names this run in the Lease.
	Holder string
	// Duration is how long the lock outlives a run that stopped renewing,
	// such as a killed one. It defaults to 30 seconds.
	Duration time.Duration
	// RenewEvery defaults to a sixth of Duration, so a run gets several
	// tries before RenewDeadline.
	RenewEvery time.Duration
	// RenewDeadline is how long after its last renewal a run stops, well
	// before the Lease expires for others. It defaults to two thirds of
	// Duration.
	RenewDeadline time.Duration
	// Now defaults to time.Now. It stamps the Lease and judges whether a
	// Lease looks expired.
	Now func() time.Time
	// Sleep defaults to a context-aware sleep.
	Sleep func(context.Context, time.Duration) error
}

// AcquireRunLock takes the repair's Lease, or returns ErrRunLocked if
// another run holds it. It returns a context that is cancelled with
// ErrRunLockLost once the run has gone RenewDeadline without renewing or
// another holder takes the Lease, and a release function that stops
// renewing and deletes the Lease if this run still holds it.
func AcquireRunLock(ctx context.Context, opts RunLockOptions) (context.Context, func(), error) {
	if opts.Duration <= 0 {
		opts.Duration = 30 * time.Second
	}
	if opts.RenewEvery <= 0 {
		opts.RenewEvery = opts.Duration / 6
	}
	if opts.RenewDeadline <= 0 {
		opts.RenewDeadline = opts.Duration * 2 / 3
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Sleep == nil {
		opts.Sleep = sleep
	}
	key := client.ObjectKey{Namespace: opts.Namespace, Name: RepairLockName}

	written, err := acquire(ctx, opts, key)
	if err != nil {
		return nil, nil, err
	}

	lockCtx, cancel := context.WithCancelCause(ctx)
	// The watchdog stops the run RenewDeadline after the last renewal this
	// run wrote, counted from just before the write, whether or not a renew
	// call is still hanging.
	watchdog := time.AfterFunc(opts.RenewDeadline-time.Since(written), func() { cancel(ErrRunLockLost) })
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer watchdog.Stop()
		ticker := time.NewTicker(opts.RenewEvery)
		defer ticker.Stop()
		for {
			select {
			case <-lockCtx.Done():
				return
			case <-ticker.C:
			}
			started := time.Now()
			callCtx, callCancel := context.WithTimeout(lockCtx, opts.RenewEvery)
			lost, err := renew(callCtx, opts, key)
			callCancel()
			switch {
			case lost:
				cancel(ErrRunLockLost)
				return
			case err == nil:
				// Count from when the renewal was written, not when it
				// returned.
				watchdog.Reset(opts.RenewDeadline - time.Since(started))
			}
		}
	}()

	release := func() {
		cancel(nil)
		<-done
		lease := &coordinationv1.Lease{}
		// Use the parent context: the lock context is cancelled by now.
		if err := opts.Client.Get(ctx, key, lease); err != nil || ptr.Deref(lease.Spec.HolderIdentity, "") != opts.Holder {
			return
		}
		_ = opts.Client.Delete(ctx, lease, client.Preconditions{ResourceVersion: &lease.ResourceVersion})
	}
	return lockCtx, release, nil
}

// acquire takes the Lease and returns when its write started.
func acquire(ctx context.Context, opts RunLockOptions, key client.ObjectKey) (time.Time, error) {
	now := metav1.NewMicroTime(opts.Now())
	spec := coordinationv1.LeaseSpec{
		HolderIdentity:       ptr.To(opts.Holder),
		LeaseDurationSeconds: ptr.To(int32(opts.Duration / time.Second)),
		AcquireTime:          &now,
		RenewTime:            &now,
	}
	lease := &coordinationv1.Lease{}
	err := opts.Client.Get(ctx, key, lease)
	if apierrors.IsNotFound(err) {
		started := time.Now()
		err = opts.Client.Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec:       spec,
		})
		if apierrors.IsAlreadyExists(err) {
			return time.Time{}, ErrRunLocked
		}
		if err != nil {
			return time.Time{}, fmt.Errorf("failed to create the repair lock: %w", err)
		}
		return started, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to read the repair lock: %w", err)
	}
	if held(lease, opts.Now()) {
		return time.Time{}, fmt.Errorf("%w until %s by this machine's clock",
			ErrRunLocked, expiry(lease).UTC().Format(time.RFC3339))
	}
	// The Lease looks expired, but by the other run's clock. Take it only
	// after seeing it unchanged for a whole duration, as leader election
	// does: a live run renews it well within that.
	if ptr.Deref(lease.Spec.HolderIdentity, "") != "" {
		logf.FromContext(ctx).Info("The repair lock looks expired; watching it before taking it",
			"wait", opts.Duration.String())
		seen := lease.ResourceVersion
		if err := opts.Sleep(ctx, opts.Duration); err != nil {
			return time.Time{}, err
		}
		if err := opts.Client.Get(ctx, key, lease); err != nil {
			if apierrors.IsNotFound(err) {
				// Released while watched: free to create.
				return acquire(ctx, opts, key)
			}
			return time.Time{}, fmt.Errorf("failed to read the repair lock: %w", err)
		}
		if lease.ResourceVersion != seen {
			return time.Time{}, ErrRunLocked
		}
		now = metav1.NewMicroTime(opts.Now())
	}
	// A concurrent taker makes this a conflict.
	lease.Spec = spec
	started := time.Now()
	if err := opts.Client.Update(ctx, lease); err != nil {
		if apierrors.IsConflict(err) {
			return time.Time{}, ErrRunLocked
		}
		return time.Time{}, fmt.Errorf("failed to take the repair lock: %w", err)
	}
	return started, nil
}

// renew moves the Lease's renew time on. lost is true if another holder has
// it.
func renew(ctx context.Context, opts RunLockOptions, key client.ObjectKey) (lost bool, err error) {
	lease := &coordinationv1.Lease{}
	if err := opts.Client.Get(ctx, key, lease); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	if ptr.Deref(lease.Spec.HolderIdentity, "") != opts.Holder {
		return true, nil
	}
	now := metav1.NewMicroTime(opts.Now())
	lease.Spec.RenewTime = &now
	// A conflict is retried at the next tick, where a takeover shows.
	return false, opts.Client.Update(ctx, lease)
}

// held reports whether another run still holds the Lease.
func held(lease *coordinationv1.Lease, now time.Time) bool {
	if ptr.Deref(lease.Spec.HolderIdentity, "") == "" || lease.Spec.RenewTime == nil {
		return false
	}
	return now.Before(expiry(lease))
}

func expiry(lease *coordinationv1.Lease) time.Time {
	return lease.Spec.RenewTime.Add(time.Duration(ptr.Deref(lease.Spec.LeaseDurationSeconds, 0)) * time.Second)
}
