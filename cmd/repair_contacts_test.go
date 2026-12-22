package main

import (
	"strings"
	"testing"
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
