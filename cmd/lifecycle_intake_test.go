package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

const (
	testIntakeToken = "intake-token-0123456789abcdefghijklmnop"
	testLogKey      = "log-key-0123456789abcdefghijklmnopqrstuv"
)

func testIntakeConfig() intakeConfig {
	return intakeConfig{
		listenAddress: "127.0.0.1:0", metricsAddress: "0", probeAddress: "127.0.0.1:0",
		maxBodyBytes: 1024, ratePerSecond: 10, rateBurst: 10, maxConnections: 16, insecureHTTP: true, dryRun: true,
	}
}

func env(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

// The intake refuses to start without a token or a log key, and with dry
// run off, since this version can't send.
func TestLifecycleIntakeRefusesToStart(t *testing.T) {
	good := map[string]string{envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey}
	for name, tc := range map[string]struct {
		env    map[string]string
		dryRun bool
		want   string
	}{
		"no token": {map[string]string{envLogHMACKey: testLogKey}, true, "no bearer token"},
		"short token": {map[string]string{envIntakeToken: "abc", envLogHMACKey: testLogKey},
			true, "shorter than"},
		"no log key":                {map[string]string{envIntakeToken: testIntakeToken}, true, "no log HMAC key"},
		"live without a Resend key": {good, false, "RESEND_API_KEY must be set"},
		"live without NATS": {map[string]string{envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey,
			envResendAPIKey: "re_test_not_a_real_key"}, false, "--nats-url must be set"},
		"log key reuses token": {map[string]string{envIntakeToken: testIntakeToken, envLogHMACKey: testIntakeToken},
			true, "must differ from the bearer tokens"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testIntakeConfig()
			cfg.dryRun = tc.dryRun
			err := runLifecycleIntake(context.Background(), cfg, env(tc.env), nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
			if strings.Contains(err.Error(), testIntakeToken) || strings.Contains(err.Error(), testLogKey) {
				t.Fatalf("the error quotes a secret: %v", err)
			}
		})
	}
}

func TestLifecycleIntakeDryRunDefaultsOn(t *testing.T) {
	flag := createLifecycleIntakeCommand().Flags().Lookup("dry-run")
	if flag == nil || flag.DefValue != "true" {
		t.Fatalf("--dry-run must default to true, got %+v", flag)
	}
}

// startIntake runs the intake and returns a function that posts a body and
// one that stops the intake.
func startIntake(
	t *testing.T, cfg intakeConfig, getenv func(string) string,
) (post func(token, body string) int, stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ready := make(chan net.Addr, 1)
	done := make(chan error, 1)
	go func() { done <- runLifecycleIntake(ctx, cfg, getenv, ready) }()

	var addr net.Addr
	select {
	case addr = <-ready:
	case err := <-done:
		t.Fatalf("intake stopped: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("intake did not start")
	}

	post = func(token, body string) int {
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr.String()+"/lifecycle/v1/rudderstack",
			strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	stop = func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("intake stopped with %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("intake did not stop")
		}
	}
	return post, stop
}

// The intake serves calls on the intake listener and stops when its context
// ends.
func TestLifecycleIntakeServes(t *testing.T) {
	post, stop := startIntake(t, testIntakeConfig(),
		env(map[string]string{envIntakeTokenPrevious: testIntakeToken, envLogHMACKey: testLogKey}))
	const body = `{"type":"identify","userId":"u"}`
	if got := post(testIntakeToken, body); got != http.StatusOK {
		t.Fatalf("got %d, want 200", got)
	}
	if got := post("x"+testIntakeToken, body); got != http.StatusUnauthorized {
		t.Fatalf("got %d, want 401", got)
	}
	stop()
}

func TestLifecycleIntakeRequiresTLSUnlessInsecure(t *testing.T) {
	cfg := testIntakeConfig()
	cfg.insecureHTTP = false
	err := runLifecycleIntake(context.Background(), cfg,
		env(map[string]string{envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey}), nil)
	if err == nil || !strings.Contains(err.Error(), "--cert-dir is required") {
		t.Fatalf("got %v, want the --cert-dir error", err)
	}
}

// net/http's own error lines go through the redacting logger, rate-limited.
func TestServerErrorLogIsRedactedAndLimited(t *testing.T) {
	var out strings.Builder
	log := newLoggerTo(&out)
	errorLog := newServerErrorLog(log)
	for range 50 {
		errorLog.Printf("http: panic serving 10.0.0.1:1234: bad value from someone@example.test")
	}
	got := out.String()
	if strings.Contains(got, "someone@example.test") {
		t.Fatalf("an email address reached the log:\n%s", got)
	}
	if lines := strings.Count(got, "HTTP server error"); lines == 0 || lines > 10 {
		t.Fatalf("logged %d lines for 50 errors, want 1 to 10", lines)
	}
}

func newLoggerTo(w io.Writer) logr.Logger {
	return newLogger(zap.WriteTo(w))
}

// The intake's share of Resend's limit may not exceed half the team's.
func TestLifecycleIntakeCapsResendShare(t *testing.T) {
	cfg := testIntakeConfig()
	cfg.dryRun = false
	cfg.live = liveConfig{natsURL: "nats://127.0.0.1:1", resendPerSecond: 6, giveUpAfter: time.Hour}
	err := runLifecycleIntake(context.Background(), cfg, env(map[string]string{
		envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey, envResendAPIKey: "re_test_not_a_real_key",
	}), nil)
	if err == nil || !strings.Contains(err.Error(), "at most 5") {
		t.Fatalf("got %v", err)
	}
}

// The intake must give up before RudderStack's retry window ends, with room
// for its last backoff.
func TestLifecycleIntakeCapsGiveUpAfter(t *testing.T) {
	for _, d := range []time.Duration{0, 170 * time.Minute, 3 * time.Hour} {
		cfg := testIntakeConfig()
		cfg.dryRun = false
		cfg.live = liveConfig{natsURL: "nats://127.0.0.1:1", resendPerSecond: 2, giveUpAfter: d}
		err := runLifecycleIntake(context.Background(), cfg, env(map[string]string{
			envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey, envResendAPIKey: "re_test_not_a_real_key",
		}), nil)
		if err == nil || !strings.Contains(err.Error(), "--give-up-after") {
			t.Fatalf("%s: got %v", d, err)
		}
	}
}

func TestLifecycleIntakeAcceptsGiveUpAfterUnderTheCap(t *testing.T) {
	cfg := testIntakeConfig()
	cfg.dryRun = false
	cfg.live = liveConfig{natsURL: "nats://127.0.0.1:1", resendPerSecond: 2, giveUpAfter: 169 * time.Minute}
	err := runLifecycleIntake(context.Background(), cfg, env(map[string]string{
		envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey, envResendAPIKey: "re_test_not_a_real_key",
	}), nil)
	if err == nil || strings.Contains(err.Error(), "--give-up-after") {
		t.Fatalf("got %v, want a NATS error, not a --give-up-after one", err)
	}
}
