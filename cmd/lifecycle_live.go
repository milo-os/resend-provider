package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	k8sconfig "sigs.k8s.io/controller-runtime/pkg/client/config"

	"go.miloapis.com/email-provider-resend/internal/lifecycle"
	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

// maxGiveUpAfter keeps the intake's give-up ahead of RudderStack's. Its
// router drops a job answered with a 5xx once 180 minutes have passed since
// the first attempt and it has had at least 3 attempts (rudder-server
// config/config.yaml Router.retryTimeWindow, router/handle.go
// retryLimitReached). Retries back off up to 5 minutes (maxRetryBackoff), so
// the last attempt can land as early as 175 minutes in; 170 leaves room.
const maxGiveUpAfter = 170 * time.Minute

// envResendAPIKey holds the Resend API key the intake sends events with.
const envResendAPIKey = "RESEND_API_KEY"

// liveConfig holds what sending needs: NATS for the ledger, Milo for
// Contacts, and Resend.
type liveConfig struct {
	natsURL         string
	natsTLSCert     string
	natsTLSKey      string
	natsTLSCA       string
	sentBucket      string
	messagesBucket  string
	parkedBucket    string
	resendPerSecond float64
	resendMaxWait   time.Duration
	retryAmbiguous  bool
	giveUpAfter     time.Duration
	// allowed limits whose events are sent, nil for no limit. A dry run
	// uses it too.
	allowed *lifecycle.RecipientDomains
}

// miloConnection is how the intake reaches Milo.
type miloConnection struct {
	config *rest.Config
	scheme *runtime.Scheme
	// users reads Users and their PlatformAccess live, one get at a time, so
	// the address and state are current; the role grants only get on them.
	users client.Client
}

// connectMilo loads the Milo kubeconfig and builds a client from it. It sends
// no request. A nil mapper discovers Milo's resources on first use.
func connectMilo(mapper meta.RESTMapper) (*miloConnection, error) {
	config, err := k8sconfig.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("loading the Milo kubeconfig: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := iamv1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	users, err := client.New(config, client.Options{Scheme: scheme, Mapper: mapper})
	if err != nil {
		return nil, fmt.Errorf("creating the Milo client: %w", err)
	}
	return &miloConnection{config: config, scheme: scheme, users: users}, nil
}

// dryRunRecipients checks people against allowed in dry run, reading only
// Users. The mapping is fixed because discovery ignores the context, so it
// could outlast the dry run's limit on the read.
func dryRunRecipients(allowed *lifecycle.RecipientDomains) (*lifecycle.MiloContacts, error) {
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{iamv1alpha1.SchemeGroupVersion})
	mapper.Add(iamv1alpha1.SchemeGroupVersion.WithKind("User"), meta.RESTScopeRoot)
	milo, err := connectMilo(mapper)
	if err != nil {
		return nil, err
	}
	return &lifecycle.MiloContacts{Users: milo.users, Allowed: allowed}, nil
}

// setupLive connects to NATS, Milo and Resend and returns a processor that
// sends. It fails rather than start half-connected. The returned function
// closes the connections.
//
// fatal is called if NATS closes for good or the Contact cache stops after
// startup, so the process exits and is restarted rather than answering 503
// for ever. ready reports whether NATS is connected.
func setupLive(
	ctx context.Context, cfg liveConfig, getenv func(string) string, log logr.Logger,
	reg prometheus.Registerer, logIDs *lifecycle.LogIDs, metrics *lifecycle.SendMetrics, fatal func(error),
) (processor *lifecycle.Processor, ready func() bool, cleanup func(), err error) {
	apiKey := getenv(envResendAPIKey)
	switch {
	case apiKey == "":
		return nil, nil, nil, fmt.Errorf("%s must be set when DRY_RUN is false", envResendAPIKey)
	case cfg.natsURL == "":
		return nil, nil, nil, errors.New("--nats-url must be set when DRY_RUN is false")
	case cfg.giveUpAfter <= 0 || cfg.giveUpAfter >= maxGiveUpAfter:
		return nil, nil, nil, fmt.Errorf("--give-up-after must be above 0 and under %s, inside RudderStack's retry window",
			maxGiveUpAfter)
	case cfg.resendPerSecond <= 0 || cfg.resendPerSecond > 5:
		return nil, nil, nil, errors.New(
			"--resend-requests-per-second must be above 0 and at most 5, half of Resend's team limit")
	}

	var closing atomic.Bool
	opts := []nats.Option{
		nats.Name("email-provider-resend-lifecycle-intake"),
		// Keep reconnecting through a NATS outage; calls get 503 meanwhile.
		nats.MaxReconnects(-1),
		nats.ClosedHandler(func(*nats.Conn) {
			if !closing.Load() {
				fatal(errors.New("the NATS connection closed"))
			}
		}),
	}
	if cfg.natsTLSCA != "" {
		opts = append(opts, nats.RootCAs(cfg.natsTLSCA))
	}
	if cfg.natsTLSCert != "" {
		opts = append(opts, nats.ClientCert(cfg.natsTLSCert, cfg.natsTLSKey))
	}
	nc, err := nats.Connect(cfg.natsURL, opts...)
	if err != nil {
		return nil, nil, nil, errors.New("connecting to NATS failed")
	}
	cleanup = func() { closing.Store(true); nc.Close() }
	fail := func(err error) (*lifecycle.Processor, func() bool, func(), error) {
		cleanup()
		return nil, nil, nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return fail(fmt.Errorf("creating JetStream context: %w", err))
	}
	// The buckets are created by NACK; the intake never creates or changes
	// them.
	sent, err := js.KeyValue(ctx, cfg.sentBucket)
	if err != nil {
		return fail(fmt.Errorf("opening KV bucket %s: %w", cfg.sentBucket, err))
	}
	messages, err := js.KeyValue(ctx, cfg.messagesBucket)
	if err != nil {
		return fail(fmt.Errorf("opening KV bucket %s: %w", cfg.messagesBucket, err))
	}
	parked, err := lifecycle.OpenParked(ctx, js, cfg.parkedBucket)
	if err != nil {
		return fail(err)
	}
	if err := checkLastingBucket(ctx, sent, 0); err != nil {
		return fail(err)
	}
	if err := checkLastingBucket(ctx, parked.Bucket(), lifecycle.MinParkedTTL); err != nil {
		return fail(err)
	}
	// Listing and purging need permissions of their own; find out now if one
	// is missing.
	if _, err := parked.List(ctx); err != nil {
		return fail(fmt.Errorf("KV bucket %s: %w", cfg.parkedBucket, err))
	}
	if err := parked.CheckPurge(ctx); err != nil {
		return fail(fmt.Errorf("KV bucket %s: %w", cfg.parkedBucket, err))
	}
	order, err := lifecycle.OpenOrder(ctx, js, cfg.sentBucket, cfg.parkedBucket)
	if err != nil {
		return fail(err)
	}
	if err := order.Check(ctx); err != nil {
		return fail(err)
	}

	milo, err := connectMilo(nil)
	if err != nil {
		return fail(err)
	}
	contactCache, err := cache.New(milo.config,
		cache.Options{Scheme: milo.scheme, DefaultTransform: lifecycle.TrimContact})
	if err != nil {
		return fail(fmt.Errorf("creating the Contact cache: %w", err))
	}
	if err := contactCache.IndexField(ctx, &notificationmiloapiscomv1alpha1.Contact{},
		lifecycle.ContactSubjectIndex, lifecycle.ContactSubjectIndexer); err != nil {
		return fail(fmt.Errorf("indexing Contacts: %w", err))
	}
	cacheCtx, stopCache := context.WithCancel(ctx)
	cleanup = func() { closing.Store(true); stopCache(); nc.Close() }
	go func() {
		err := contactCache.Start(cacheCtx)
		if cacheCtx.Err() == nil {
			fatal(fmt.Errorf("the Contact cache stopped: %w", err))
		}
	}()
	syncCtx, cancelSync := context.WithTimeout(ctx, 2*time.Minute)
	defer cancelSync()
	if !contactCache.WaitForCacheSync(syncCtx) {
		return fail(errors.New("the Contact cache did not sync"))
	}

	sender := lifecycle.NewResendSender(apiKey, nil, cfg.resendPerSecond, cfg.resendMaxWait)
	drift, err := sender.EnsureDefinitions(ctx, lifecycle.Catalog)
	if err != nil {
		return fail(fmt.Errorf("ensuring Resend event definitions: %w", err))
	}
	driftTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "resend_provider_lifecycle_catalog_drift_total",
		Help: "Resend event definitions whose schema differs from the intake's catalog, counted at startup.",
	})
	reg.MustRegister(driftTotal)
	if len(drift) > 0 {
		driftTotal.Add(float64(len(drift)))
		log.Info("Resend event definitions differ from the catalog and were left unchanged", "events", drift)
	}

	ledger := &lifecycle.Ledger{Sent: sent, Messages: messages}
	processor = newLiveProcessor(cfg, ledger, parked, order, contactCache, milo.users, sender, metrics, logIDs)

	sweepCtx, stopSweep := context.WithCancel(ctx)
	swept := make(chan struct{})
	go func() {
		defer close(swept)
		processor.RunParked(sweepCtx, log)
	}()
	closeConnections := cleanup
	cleanup = func() {
		// A send under way still needs NATS to record it.
		stopSweep()
		<-swept
		closeConnections()
	}
	return processor, nc.IsConnected, cleanup, nil
}

// newLiveProcessor is the sending processor, built from connections already
// made.
func newLiveProcessor(
	cfg liveConfig, ledger *lifecycle.Ledger, parked *lifecycle.Parked, order *lifecycle.Order,
	contacts, users client.Reader,
	sender *lifecycle.ResendSender, metrics *lifecycle.SendMetrics, logIDs *lifecycle.LogIDs,
) *lifecycle.Processor {
	people := &lifecycle.MiloContacts{Reader: contacts, Users: users, Resend: sender, Allowed: cfg.allowed}
	return &lifecycle.Processor{
		Ledger:         ledger,
		Sender:         sender,
		Contacts:       people,
		Parked:         parked,
		Order:          order,
		ReadyUsers:     people,
		People:         people,
		Metrics:        metrics,
		LogIDs:         logIDs,
		RetryAmbiguous: cfg.retryAmbiguous,
		GiveUpAfter:    cfg.giveUpAfter,
	}
}

// checkLastingBucket refuses a bucket that could forget a key too soon: one
// with a TTL under minTTL, in memory, or that discards old keys when full. A
// zero minTTL allows no TTL at all. A forgotten sent key would let a once-only
// event be sent again, and a forgotten parked one would lose it uncounted.
func checkLastingBucket(ctx context.Context, kv jetstream.KeyValue, minTTL time.Duration) error {
	status, err := kv.Status(ctx)
	if err != nil {
		return fmt.Errorf("reading KV bucket %s: %w", kv.Bucket(), err)
	}
	if ttl := status.TTL(); ttl != 0 && minTTL == 0 {
		return fmt.Errorf("KV bucket %s has a TTL of %s; its keys must never expire", kv.Bucket(), ttl)
	} else if ttl != 0 && ttl < minTTL {
		return fmt.Errorf("KV bucket %s has a TTL of %s; it must have none, or at least %s", kv.Bucket(), ttl, minTTL)
	}
	bucket, ok := status.(*jetstream.KeyValueBucketStatus)
	if !ok {
		return fmt.Errorf("KV bucket %s: unexpected status type %T", kv.Bucket(), status)
	}
	config := bucket.StreamInfo().Config
	if config.Storage != jetstream.FileStorage {
		return fmt.Errorf("KV bucket %s is not stored on file", kv.Bucket())
	}
	if config.Discard != jetstream.DiscardNew {
		return fmt.Errorf("KV bucket %s discards old keys when full", kv.Bucket())
	}
	return nil
}
