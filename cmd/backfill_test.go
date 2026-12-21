package main

import (
	"strings"
	"testing"
)

// The flags are checked before anything connects to a cluster or to Resend.
func TestBackfillContactPropertiesRejectsBadFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		key  string
		want string
	}{
		"zero rate":           {[]string{"--requests-per-second", "0"}, "", "--requests-per-second must be positive"},
		"negative rate":       {[]string{"--requests-per-second", "-1"}, "", "--requests-per-second must be positive"},
		"apply without a key": {[]string{"--apply"}, "", "RESEND_API_KEY must be set with --apply"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("RESEND_API_KEY", tc.key)
			// An unreachable kubeconfig makes any connection attempt fail
			// with a different error.
			t.Setenv("KUBECONFIG", t.TempDir()+"/missing")
			cmd := createBackfillContactPropertiesCommand()
			cmd.SetArgs(tc.args)
			cmd.SilenceUsage, cmd.SilenceErrors = true, true
			err := cmd.Execute()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestBackfillContactPropertiesIsDryRunByDefault(t *testing.T) {
	cmd := createBackfillContactPropertiesCommand()
	apply := cmd.Flags().Lookup("apply")
	if apply == nil || apply.DefValue != "false" {
		t.Fatalf("--apply must default to false, got %+v", apply)
	}
}
