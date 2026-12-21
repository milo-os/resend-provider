package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"golang.org/x/time/rate"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	k8sconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"go.miloapis.com/email-provider-resend/internal/backfill"
	"go.miloapis.com/email-provider-resend/internal/emailprovider"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

// createBackfillContactPropertiesCommand returns a cobra command that sets the
// milo_user_id property on every existing Resend contact a Contact owns. It
// only reports what it would write unless --apply is given.
func createBackfillContactPropertiesCommand() *cobra.Command {
	var apply bool
	var requestsPerSecond float64

	cmd := &cobra.Command{
		Use:   "backfill-contact-properties",
		Short: "Sets milo_user_id on existing Resend contacts (dry run unless --apply)",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runBackfillContactProperties(cmd, apply, requestsPerSecond, os.Getenv("RESEND_API_KEY"))
		},
	}
	cmd.Flags().BoolVar(&apply, "apply", false,
		"Write the properties. Without it the command only logs what it would write.")
	// Resend allows 10 requests per second per team, shared by every API key,
	// including the one that sends transactional email.
	cmd.Flags().Float64Var(&requestsPerSecond, "requests-per-second", 1,
		"The most Resend requests per second the backfill makes. Resend's limit is shared with transactional email.")
	return cmd
}

func runBackfillContactProperties(cmd *cobra.Command, apply bool, requestsPerSecond float64, apiKey string) error {
	ctx := logf.IntoContext(cmd.Context(), newLogger(zap.UseDevMode(false)))
	log := logf.FromContext(ctx)

	if requestsPerSecond <= 0 {
		return errors.New("--requests-per-second must be positive")
	}
	if apply && apiKey == "" {
		return errors.New("RESEND_API_KEY must be set with --apply")
	}

	restConfig, err := k8sconfig.GetConfig()
	if err != nil {
		return fmt.Errorf("failed to get rest config: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("failed to add notification scheme: %w", err)
	}
	reader, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}

	result, err := backfill.ContactProperties(ctx, backfill.ContactPropertiesOptions{
		Reader:   reader,
		Provider: emailprovider.NewResendEmailProvider(apiKey),
		Apply:    apply,
		Limiter:  rate.NewLimiter(rate.Limit(requestsPerSecond), 1),
	})
	log.Info("Backfill finished", "apply", apply,
		"updated", result.Updated, "skipped", result.Skipped, "failed", result.Failed, "conflicts", result.Conflicts)
	if err != nil {
		return err
	}
	if result.Failed > 0 {
		return fmt.Errorf("%d contacts failed; run the backfill again to retry them", result.Failed)
	}
	if result.Conflicts > 0 {
		return fmt.Errorf("%d Resend contacts are shared by Contacts of different Users and were left unwritten",
			result.Conflicts)
	}
	return nil
}
