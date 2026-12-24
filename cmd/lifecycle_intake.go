package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	stdlog "log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/cobra"
	"golang.org/x/net/netutil"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"go.miloapis.com/email-provider-resend/internal/lifecycle"
)

// Environment variables the lifecycle intake reads its secrets from.
const (
	envIntakeToken         = "LIFECYCLE_INTAKE_TOKEN"
	envIntakeTokenPrevious = "LIFECYCLE_INTAKE_TOKEN_PREVIOUS"
	envLogHMACKey          = "LIFECYCLE_LOG_HMAC_KEY"
	envDryRun              = "DRY_RUN"
)

// envAllowedDomains limits whose events are sent to people with an address at
// one of these domains, comma separated. Unset means no limit. It has no
// flag, because a manifest's $(VAR) argument can't express unset.
const envAllowedDomains = "ALLOWED_RECIPIENT_DOMAINS"

// intakeConfig holds the lifecycle intake's settings.
type intakeConfig struct {
	listenAddress  string
	metricsAddress string
	probeAddress   string
	certDir        string
	certFile       string
	keyFile        string
	maxBodyBytes   int64
	ratePerSecond  float64
	rateBurst      int
	maxConnections int
	insecureHTTP   bool
	dryRun         bool
	live           liveConfig
}

// createLifecycleIntakeCommand returns the command that serves RudderStack's
// Webhook destination. In dry run it classifies and counts calls and needs
// neither NATS, Milo nor a Resend key, except Milo with a recipient limit;
// otherwise it sends.
func createLifecycleIntakeCommand() *cobra.Command {
	cfg := intakeConfig{}
	cmd := &cobra.Command{
		Use:   "lifecycle-intake",
		Short: "Receives lifecycle calls from RudderStack and sends Resend events",
		RunE: func(cmd *cobra.Command, args []string) error {
			if v, ok := os.LookupEnv(envDryRun); ok && !cmd.Flags().Changed("dry-run") {
				parsed, err := strconv.ParseBool(v)
				if err != nil {
					return fmt.Errorf("%s=%q is not a boolean", envDryRun, v)
				}
				cfg.dryRun = parsed
			}
			var err error
			if cfg.live.allowed, err = allowedDomains(os.LookupEnv); err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			return runLifecycleIntake(ctx, cfg, os.Getenv, nil)
		},
	}
	f := cmd.Flags()
	f.StringVar(&cfg.listenAddress, "listen-address", ":8095", "Address the intake endpoint listens on.")
	f.StringVar(&cfg.metricsAddress, "metrics-bind-address", ":8443",
		"Address the metrics endpoint listens on. 0 disables it.")
	f.StringVar(&cfg.probeAddress, "health-probe-bind-address", ":8081", "Address the health probes listen on.")
	f.StringVar(&cfg.certDir, "cert-dir", "", "Directory with the serving certificate. Required unless --insecure-http.")
	f.BoolVar(&cfg.insecureHTTP, "insecure-http", false,
		"Serve plain HTTP without --cert-dir. Bearer tokens then cross the network in the clear; for local use only.")
	f.IntVar(&cfg.maxConnections, "max-connections", 256, "Most simultaneous connections to the intake listener.")
	f.StringVar(&cfg.certFile, "cert-file", "tls.crt", "Certificate file name in --cert-dir.")
	f.StringVar(&cfg.keyFile, "key-file", "tls.key", "Key file name in --cert-dir.")
	f.Int64Var(&cfg.maxBodyBytes, "max-body-bytes", lifecycle.DefaultMaxBodyBytes, "Largest request body accepted.")
	f.Float64Var(&cfg.ratePerSecond, "requests-per-second", lifecycle.DefaultRatePerSec,
		"Authenticated requests per second accepted before answering 429.")
	f.IntVar(&cfg.rateBurst, "burst", lifecycle.DefaultRateBurst, "Burst size of the request limit.")
	f.BoolVar(&cfg.dryRun, "dry-run", true, "Log what would be sent. Overridden by DRY_RUN unless set explicitly.")
	f.StringVar(&cfg.live.natsURL, "nats-url", "", "NATS server for the sent ledger. Required unless dry run.")
	f.StringVar(&cfg.live.natsTLSCert, "nats-tls-cert", "", "Client certificate for NATS.")
	f.StringVar(&cfg.live.natsTLSKey, "nats-tls-key", "", "Client key for NATS.")
	f.StringVar(&cfg.live.natsTLSCA, "nats-tls-ca", "", "CA bundle for the NATS server.")
	f.StringVar(&cfg.live.sentBucket, "nats-sent-bucket", "lifecycle-sent", "KV bucket recording sent events.")
	f.StringVar(&cfg.live.messagesBucket, "nats-messages-bucket", "lifecycle-messages",
		"KV bucket recording RudderStack message IDs.")
	f.StringVar(&cfg.live.parkedBucket, "nats-parked-bucket", "lifecycle-parked",
		"KV bucket holding calls for people without a usable Contact yet.")
	f.Float64Var(&cfg.live.resendPerSecond, "resend-requests-per-second", 2,
		"The intake's share of Resend's 10 requests per second team limit, which transactional email shares.")
	f.DurationVar(&cfg.live.resendMaxWait, "resend-max-wait", 5*time.Second,
		"Longest a call waits for its share of the Resend limit before answering 429.")
	f.DurationVar(&cfg.live.giveUpAfter, "give-up-after", 2*time.Hour,
		"How long after a call's first failed attempt the intake stops asking RudderStack to retry it, "+
			"answers 200 and counts it as missed. Under 170m, inside RudderStack's 180m retry window.")
	f.BoolVar(&cfg.live.retryAmbiguous, "retry-ambiguous-sends", false,
		"Retry sends whose outcome is unknown, such as a Resend 5xx or timeout, relying on Resend's "+
			"Idempotency-Key. Off counts them as sent. Turn on only once staging shows Resend honours the key.")
	return cmd
}

// allowedDomains reads the recipient limit, nil when it is unset. Set but
// empty is an error: it could mean everyone or no one.
func allowedDomains(lookupEnv func(string) (string, bool)) (*lifecycle.RecipientDomains, error) {
	value, ok := lookupEnv(envAllowedDomains)
	if !ok {
		return nil, nil
	}
	allowed, err := lifecycle.ParseRecipientDomains(value)
	if err != nil {
		return nil, fmt.Errorf("refusing to start: %s: %w (unset it for no limit)", envAllowedDomains, err)
	}
	return allowed, nil
}

// runLifecycleIntake validates cfg and the secrets from getenv, then serves
// until ctx ends. ready, if not nil, receives the intake listener's address
// once it is listening.
func runLifecycleIntake(
	ctx context.Context, cfg intakeConfig, getenv func(string) string, ready chan<- net.Addr,
) error {
	base := newLogger(zap.UseDevMode(false))
	logf.SetLogger(base)
	log := base.WithName("lifecycle-intake")
	ctx = logf.IntoContext(ctx, log)

	if cfg.maxBodyBytes <= 0 || cfg.ratePerSecond <= 0 || cfg.rateBurst <= 0 || cfg.maxConnections <= 0 {
		return errors.New("--max-body-bytes, --requests-per-second, --burst and --max-connections must be positive")
	}
	if cfg.certDir == "" && !cfg.insecureHTTP {
		return errors.New("--cert-dir is required, so bearer tokens never cross the network in the clear")
	}
	auth, err := lifecycle.NewAuthenticator(getenv(envIntakeToken), getenv(envIntakeTokenPrevious))
	if err != nil {
		return fmt.Errorf("refusing to start: %w (set %s, and %s while rotating)",
			err, envIntakeToken, envIntakeTokenPrevious)
	}
	logIDs, err := lifecycle.NewLogIDs(getenv(envLogHMACKey))
	if err != nil {
		return fmt.Errorf("refusing to start: %w (set %s)", err, envLogHMACKey)
	}
	if auth.Matches(getenv(envLogHMACKey)) {
		return fmt.Errorf("refusing to start: %s must differ from the bearer tokens", envLogHMACKey)
	}

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	sendMetrics := lifecycle.NewSendMetrics(registry)
	processor := &lifecycle.Processor{DryRun: true, Metrics: sendMetrics, LogIDs: logIDs}
	isReady := func() bool { return true }
	// A dependency that fails for good after startup stops the process, so
	// it is restarted.
	ctx, stopRun := context.WithCancelCause(ctx)
	defer stopRun(nil)
	if !cfg.dryRun {
		live, liveReady, cleanup, err := setupLive(ctx, cfg.live, getenv, log, registry, logIDs, sendMetrics,
			func(err error) {
				log.Error(err, "Stopping")
				stopRun(err)
			})
		if err != nil {
			return fmt.Errorf("refusing to start: %w", err)
		}
		defer cleanup()
		processor, isReady = live, liveReady
	} else if cfg.live.allowed != nil {
		recipients, err := dryRunRecipients(cfg.live.allowed)
		if err != nil {
			return fmt.Errorf("refusing to start: %s needs Milo, in dry run too: %w", envAllowedDomains, err)
		}
		processor.DryRunRecipients = recipients
	}
	handler := lifecycle.NewHandler(lifecycle.Options{
		Processor:    processor,
		Auth:         auth,
		LogIDs:       logIDs,
		Metrics:      lifecycle.NewMetrics(registry),
		Limiter:      rate.NewLimiter(rate.Limit(cfg.ratePerSecond), cfg.rateBurst),
		MaxBodyBytes: cfg.maxBodyBytes,
		DryRun:       cfg.dryRun,
	})

	// Requests don't end when shutdown starts: Shutdown drains them, and a
	// send cut short could be counted as sent without having happened.
	baseContext := func(net.Listener) context.Context { return context.WithoutCancel(ctx) }
	// net/http's own errors, such as failed TLS handshakes and recovered
	// panics, go through the redacting logger at a bounded rate rather than
	// straight to stderr.
	errorLog := newServerErrorLog(log.WithName("http"))
	intake := &http.Server{
		Handler:           handler,
		BaseContext:       baseContext,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		// A body starts no new call after lifecycle.BodyBudget, but one call
		// already under way can take a Resend timeout more.
		WriteTimeout:   50 * time.Second,
		IdleTimeout:    60 * time.Second,
		MaxHeaderBytes: 16 << 10,
		ErrorLog:       errorLog,
	}

	listener, err := net.Listen("tcp", cfg.listenAddress)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", cfg.listenAddress, err)
	}
	listener = netutil.LimitListener(listener, cfg.maxConnections)
	if cfg.certDir != "" {
		watcher, err := certwatcher.New(filepath.Join(cfg.certDir, cfg.certFile), filepath.Join(cfg.certDir, cfg.keyFile))
		if err != nil {
			_ = listener.Close()
			return fmt.Errorf("loading the serving certificate: %w", err)
		}
		go func() { _ = watcher.Start(ctx) }()
		listener = tls.NewListener(listener, &tls.Config{
			MinVersion:     tls.VersionTLS12,
			GetCertificate: watcher.GetCertificate,
		})
	} else {
		log.Info("Serving plain HTTP because --insecure-http is set")
	}

	health := http.NewServeMux()
	ok := func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }
	health.HandleFunc("/healthz", ok)
	health.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !isReady() {
			http.Error(w, "not connected", http.StatusServiceUnavailable)
			return
		}
		ok(w, r)
	})
	servers := []*http.Server{{
		Addr: cfg.probeAddress, Handler: health, ReadHeaderTimeout: 5 * time.Second, ErrorLog: errorLog,
	}}
	if cfg.metricsAddress != "0" && cfg.metricsAddress != "" {
		metrics := http.NewServeMux()
		metrics.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
		servers = append(servers, &http.Server{
			Addr: cfg.metricsAddress, Handler: metrics, ReadHeaderTimeout: 5 * time.Second, ErrorLog: errorLog,
		})
	}

	if cfg.live.allowed != nil {
		log.Info("Sending only for people at the allowed recipient domains",
			"setting", envAllowedDomains, "domains", cfg.live.allowed.Len())
	}
	log.Info("Starting lifecycle intake", "address", cfg.listenAddress, "path", lifecycle.Path,
		"dryRun", cfg.dryRun, "tls", cfg.certDir != "")
	if ready != nil {
		ready <- listener.Addr()
	}

	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return ignoreClosed(intake.Serve(listener)) })
	for _, srv := range servers {
		group.Go(func() error { return ignoreClosed(srv.ListenAndServe()) })
	}
	group.Go(func() error {
		<-groupCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
		defer cancel()
		errs := make([]error, 0, len(servers)+1)
		for _, srv := range append(servers, intake) {
			errs = append(errs, srv.Shutdown(shutdownCtx))
		}
		return errors.Join(errs...)
	})
	if err := group.Wait(); err != nil {
		return err
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// serverErrorWriter turns net/http's error log lines into log entries through
// the redacting logger, at most one a second after a burst of ten, so
// unauthenticated clients can't flood the logs with handshake errors.
type serverErrorWriter struct {
	log     logr.Logger
	limiter *rate.Limiter
}

func (w *serverErrorWriter) Write(p []byte) (int, error) {
	if w.limiter.Allow() {
		w.log.Info("HTTP server error", "message", strings.TrimSpace(string(p)))
	}
	return len(p), nil
}

func newServerErrorLog(log logr.Logger) *stdlog.Logger {
	return stdlog.New(&serverErrorWriter{log: log, limiter: rate.NewLimiter(1, 10)}, "", 0)
}

func ignoreClosed(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
