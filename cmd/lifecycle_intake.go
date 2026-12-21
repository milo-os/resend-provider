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
}

// createLifecycleIntakeCommand returns the command that serves RudderStack's
// Webhook destination. This version classifies and counts calls and sends
// nothing to Resend, so it needs no Resend API key.
func createLifecycleIntakeCommand() *cobra.Command {
	cfg := intakeConfig{}
	cmd := &cobra.Command{
		Use:   "lifecycle-intake",
		Short: "Receives lifecycle calls from RudderStack (dry run; sends nothing)",
		RunE: func(cmd *cobra.Command, args []string) error {
			if v, ok := os.LookupEnv(envDryRun); ok && !cmd.Flags().Changed("dry-run") {
				parsed, err := strconv.ParseBool(v)
				if err != nil {
					return fmt.Errorf("%s=%q is not a boolean", envDryRun, v)
				}
				cfg.dryRun = parsed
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
	return cmd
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

	if !cfg.dryRun {
		return errors.New("only dry run is supported: this version sends nothing to Resend, so DRY_RUN must stay true")
	}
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
	handler := lifecycle.NewHandler(lifecycle.Options{
		Auth:         auth,
		LogIDs:       logIDs,
		Metrics:      lifecycle.NewMetrics(registry),
		Limiter:      rate.NewLimiter(rate.Limit(cfg.ratePerSecond), cfg.rateBurst),
		MaxBodyBytes: cfg.maxBodyBytes,
		DryRun:       cfg.dryRun,
	})

	baseContext := func(net.Listener) context.Context { return ctx }
	// net/http's own errors, such as failed TLS handshakes and recovered
	// panics, go through the redacting logger at a bounded rate rather than
	// straight to stderr.
	errorLog := newServerErrorLog(log.WithName("http"))
	intake := &http.Server{
		Handler:           handler,
		BaseContext:       baseContext,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          errorLog,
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
	health.HandleFunc("/readyz", ok)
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
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		errs := make([]error, 0, len(servers)+1)
		for _, srv := range append(servers, intake) {
			errs = append(errs, srv.Shutdown(shutdownCtx))
		}
		return errors.Join(errs...)
	})
	return group.Wait()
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
