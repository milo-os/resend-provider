package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"go.miloapis.com/email-provider-resend/internal/lifecycle"
)

// runIntakeCommand runs the lifecycle-intake command, which must fail to
// start.
func runIntakeCommand(t *testing.T, args ...string) string {
	t.Helper()
	cmd := createLifecycleIntakeCommand()
	cmd.SetArgs(args)
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	err := cmd.ExecuteContext(t.Context())
	if err == nil {
		t.Fatal("the intake started")
	}
	return err.Error()
}

// unsetEnv unsets key for the test.
func unsetEnv(t *testing.T, key string) {
	t.Helper()
	t.Setenv(key, "") // restores the value afterwards
	if err := os.Unsetenv(key); err != nil {
		t.Fatal(err)
	}
}

// A recipient limit that is set but empty or malformed stops the intake
// before anything else is checked, in dry run too.
func TestLifecycleIntakeRefusesABadRecipientLimit(t *testing.T) {
	for _, dryRun := range []string{"true", "false"} {
		for _, value := range []string{
			"", " ", ",", "example.test,", "@example.test", "*.example.test", ".example.test", "example.test.",
			"localhost", "$(X)", "https://example.test", "example.test;example.org",
		} {
			t.Run(dryRun+"/"+value, func(t *testing.T) {
				t.Setenv(envDryRun, dryRun)
				t.Setenv(envAllowedDomains, value)
				got := runIntakeCommand(t)
				if !strings.HasPrefix(got, "refusing to start: "+envAllowedDomains+": entry ") {
					t.Fatalf("got %q", got)
				}
				for _, part := range []string{"example.test", "example.org", "localhost", "$(X)"} {
					if strings.Contains(got, part) {
						t.Fatalf("the error quotes the value: %q", got)
					}
				}
			})
		}
		// Unset, or well formed, gets past it to the next check.
		t.Run(dryRun+"/unset", func(t *testing.T) {
			t.Setenv(envDryRun, dryRun)
			unsetEnv(t, envAllowedDomains)
			if got := runIntakeCommand(t); !strings.Contains(got, "--cert-dir is required") {
				t.Fatalf("got %q", got)
			}
		})
		t.Run(dryRun+"/valid", func(t *testing.T) {
			t.Setenv(envDryRun, dryRun)
			t.Setenv(envAllowedDomains, "example.test")
			if got := runIntakeCommand(t); !strings.Contains(got, "--cert-dir is required") {
				t.Fatalf("got %q", got)
			}
		})
	}
}

// writeKubeconfig points KUBECONFIG at a file with content.
func writeKubeconfig(t *testing.T, content string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("KUBECONFIG", path)
}

// With a limit, dry run needs a Milo kubeconfig it can load.
func TestLifecycleIntakeDryRunLimitNeedsAKubeconfig(t *testing.T) {
	missingCert := strings.Replace(kubeconfigFor("https://127.0.0.1:1"), "user: {}",
		"user: {client-certificate: /nonexistent/tls.crt, client-key: /nonexistent/tls.key}", 1)
	for name, content := range map[string]string{
		"empty": "", "malformed": "clusters: [", "certificate not mounted": missingCert,
	} {
		t.Run(name, func(t *testing.T) {
			writeKubeconfig(t, content)
			t.Setenv(envDryRun, "true")
			t.Setenv(envAllowedDomains, "example.test")
			t.Setenv(envIntakeToken, testIntakeToken)
			t.Setenv(envLogHMACKey, testLogKey)
			got := runIntakeCommand(t, "--insecure-http", "--listen-address=127.0.0.1:0",
				"--metrics-bind-address=0", "--health-probe-bind-address=127.0.0.1:0")
			if !strings.HasPrefix(got, "refusing to start: "+envAllowedDomains+" needs Milo") ||
				strings.Contains(got, "example.test") {
				t.Fatalf("got %q", got)
			}
		})
	}
}

func kubeconfigFor(server string) string {
	return `apiVersion: v1
kind: Config
current-context: milo
clusters: [{name: milo, cluster: {server: "` + server + `"}}]
users: [{name: milo, user: {}}]
contexts: [{name: milo, context: {cluster: milo, user: milo}}]
`
}

// captureStderr sends the process's logs to a file and returns a function
// reading them.
func captureStderr(t *testing.T) func() string {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = file
	t.Cleanup(func() { os.Stderr = old; _ = file.Close() })
	return func() string {
		out, err := os.ReadFile(file.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}
}

// With a limit, a dry run reads each person's User from Milo, and nothing
// else, and logs who would be skipped.
func TestLifecycleIntakeDryRunWithLimit(t *testing.T) {
	addresses := map[string]string{"user-in": "in@example.test", "user-out": "out@example.org"}
	var mu sync.Mutex
	var requests []string
	milo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		name := filepath.Base(r.URL.Path)
		address, ok := addresses[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"apiVersion": "iam.miloapis.com/v1alpha1", "kind": "User",
			"metadata": map[string]string{"name": name}, "spec": map[string]string{"email": address},
		})
	}))
	t.Cleanup(milo.Close)
	writeKubeconfig(t, kubeconfigFor(milo.URL))
	logs := captureStderr(t)

	cfg := testIntakeConfig()
	var err error
	if cfg.live.allowed, err = lifecycle.ParseRecipientDomains("example.test,example.com"); err != nil {
		t.Fatal(err)
	}
	post, stop := startIntake(t, cfg, env(map[string]string{envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey}))
	wantRequests := make([]string, 0, 3)
	for _, user := range []string{"user-in", "user-out", "user-gone"} {
		wantRequests = append(wantRequests, "GET /apis/iam.miloapis.com/v1alpha1/users/"+user)
		body := `{"type":"track","event":"Signed Up","userId":"` + user + `","messageId":"m-` + user + `"}`
		if got := post(testIntakeToken, body); got != http.StatusOK {
			t.Fatalf("%s: got %d, want 200", user, got)
		}
	}
	stop()

	mu.Lock()
	defer mu.Unlock()
	if got, want := strings.Join(requests, "\n"), strings.Join(wantRequests, "\n"); got != want {
		t.Fatalf("Milo got:\n%s\nwant:\n%s", got, want)
	}
	out := logs()
	for _, want := range []string{
		`"setting":"ALLOWED_RECIPIENT_DOMAINS","domains":2`, "Would send event", "Would skip a person", "Can't tell whether",
	} {
		if strings.Count(out, want) != 1 {
			t.Errorf("want %q once in:\n%s", want, out)
		}
	}
	if strings.Contains(out, "example.") || strings.Contains(out, "user-out") {
		t.Errorf("a domain or name was logged:\n%s", out)
	}
}
