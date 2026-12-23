package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/time/rate"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	k8sconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"go.miloapis.com/email-provider-resend/internal/backfill"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

// createRepairContactsCommand returns a cobra command that finds Contacts
// whose Resend contact doesn't match them (#119) and, with --apply, hands
// them back to the Contact controller, which applies them through its normal
// update path. It reports counts only.
func createRepairContactsCommand() *cobra.Command {
	var apply bool
	var requestsPerSecond float64
	var marksPerMinute float64
	var lockNamespace string

	cmd := &cobra.Command{
		Use:   "repair-contacts",
		Short: "Finds Contacts whose Resend contact is out of date (dry run unless --apply)",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runRepairContacts(cmd, apply, requestsPerSecond, marksPerMinute, lockNamespace,
				os.Getenv("RESEND_API_KEY"))
		},
	}
	cmd.Flags().BoolVar(&apply, "apply", false,
		"Mark out-of-date Contacts for the controller. Without it the command only counts them.")
	// Resend allows 10 requests per second per team, shared by every API key,
	// including the one that sends transactional email.
	cmd.Flags().Float64Var(&requestsPerSecond, "requests-per-second", 1,
		"The most Resend reads per second this command makes, at most 2.")
	// Each marked Contact makes the controller call Resend about 2 times for
	// an in-place update, or 7 to 10 for a move, counting the second read of
	// the old contact's opt-outs before its delete, plus 2 per group
	// membership. The command waits for the controller to apply each marked
	// Contact before marking the next; the membership calls can still run
	// after that, beside the next Contact's. At the cap of 12 a minute, moves
	// with 3 memberships each make about 2.6 to 3.2 requests a second, plus
	// the reads; the default of 6 halves that.
	cmd.Flags().Float64Var(&marksPerMinute, "marks-per-minute", 6,
		"With --apply, the most Contacts handed to the controller per minute, at most 12.")
	// The manager's identity may already manage Leases there for leader
	// election.
	cmd.Flags().StringVar(&lockNamespace, "lock-namespace", "milo-system",
		"With --apply, the namespace of the Lease that lets one run work at a time.")
	return cmd
}

func runRepairContacts(
	cmd *cobra.Command, apply bool, requestsPerSecond, marksPerMinute float64, lockNamespace, apiKey string,
) error {
	ctx := logf.IntoContext(cmd.Context(), newLogger(zap.UseDevMode(false)))

	if requestsPerSecond <= 0 || requestsPerSecond > 2 {
		return errors.New("--requests-per-second must be above 0 and at most 2: " +
			"Resend's team limit of 10 is shared with transactional email")
	}
	if marksPerMinute <= 0 || marksPerMinute > 12 {
		return errors.New("--marks-per-minute must be above 0 and at most 12: " +
			"each marked Contact makes the controller call Resend several times")
	}
	if apiKey == "" {
		return errors.New("RESEND_API_KEY must be set: the command reads Resend contacts even in a dry run")
	}

	restConfig, err := k8sconfig.GetConfig()
	if err != nil {
		return fmt.Errorf("failed to get rest config: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("failed to add notification scheme: %w", err)
	}
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("failed to add coordination scheme: %w", err)
	}
	c, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}

	return repairContacts(ctx, c, emailprovider.NewResendEmailProvider(apiKey), repairOptions{
		apply:         apply,
		lockNamespace: lockNamespace,
		holder:        runHolder(),
		readLimiter:   rate.NewLimiter(rate.Limit(requestsPerSecond), 1),
		markLimiter:   rate.NewLimiter(rate.Limit(marksPerMinute/60), 1),
	})
}

type repairOptions struct {
	apply         bool
	lockNamespace string
	holder        string
	readLimiter   *rate.Limiter
	markLimiter   *rate.Limiter
	// lockDuration overrides the lock's default duration in tests.
	lockDuration time.Duration
}

// repairContacts runs the repair with a client and provider already made.
func repairContacts(
	ctx context.Context, c client.Client, provider emailprovider.EmailProvider, opts repairOptions,
) error {
	// Two --apply runs at once could each leave a Contact marked; the dry
	// run writes nothing and needs no lock.
	if opts.apply {
		lockCtx, release, err := backfill.AcquireRunLock(ctx, backfill.RunLockOptions{
			Client: c, Namespace: opts.lockNamespace, Holder: opts.holder, Duration: opts.lockDuration,
		})
		if err != nil {
			return err
		}
		defer release()
		ctx = lockCtx
	}

	result, err := backfill.ContactSync(ctx, backfill.ContactSyncOptions{
		Client:      c,
		Provider:    provider,
		Apply:       opts.apply,
		ReadLimiter: opts.readLimiter,
		MarkLimiter: opts.markLimiter,
	})
	if cause := context.Cause(ctx); cause != nil && errors.Is(err, context.Canceled) {
		return cause
	}
	if err != nil {
		return err
	}
	if result.Failed > 0 {
		return fmt.Errorf("%d Contacts could not be checked or marked; run the command again", result.Failed)
	}
	return nil
}

// runHolder names this run in the lock's Lease.
func runHolder() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(suffix))
}
