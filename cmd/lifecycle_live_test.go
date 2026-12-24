package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"go.miloapis.com/email-provider-resend/internal/lifecycle"
	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	notificationmiloapiscomv1alpha1 "go.miloapis.com/milo/pkg/apis/notification/v1alpha1"
)

func startTestNATS(t *testing.T, users ...*natsserver.User) (string, jetstream.JetStream) {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
		Users: users,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS did not start")
	}
	t.Cleanup(srv.Shutdown)
	var opts []nats.Option
	if len(users) > 0 {
		opts = append(opts, nats.UserInfo(users[0].Username, users[0].Password))
	}
	nc, err := nats.Connect(srv.ClientURL(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return srv.ClientURL(), js
}

func liveEnv() func(string) string {
	return env(map[string]string{envResendAPIKey: "re_test_not_a_real_key"})
}

// The intake never creates its buckets, and refuses a sent bucket that could
// forget a send. Both checks run before it reaches Milo or Resend.
func TestSetupLiveRefusesMissingOrUnsafeBuckets(t *testing.T) {
	goodSent := jetstream.KeyValueConfig{Bucket: "lifecycle-sent"}
	goodParked := jetstream.KeyValueConfig{Bucket: "lifecycle-parked"}
	for name, tc := range map[string]struct {
		sent   jetstream.KeyValueConfig
		parked jetstream.KeyValueConfig
		want   string
	}{
		"missing": {jetstream.KeyValueConfig{}, goodParked, "opening KV bucket lifecycle-sent"},
		"with TTL": {
			jetstream.KeyValueConfig{Bucket: "lifecycle-sent", TTL: time.Hour}, goodParked, "lifecycle-sent has a TTL",
		},
		"in memory": {
			jetstream.KeyValueConfig{Bucket: "lifecycle-sent", Storage: jetstream.MemoryStorage}, goodParked,
			"lifecycle-sent is not stored on file",
		},
		"parked missing": {goodSent, jetstream.KeyValueConfig{}, "opening KV bucket lifecycle-parked"},
		"parked with TTL": {
			goodSent, jetstream.KeyValueConfig{Bucket: "lifecycle-parked", TTL: lifecycle.MinParkedTTL - time.Second},
			"lifecycle-parked has a TTL",
		},
		"sent with a long TTL": {
			jetstream.KeyValueConfig{Bucket: "lifecycle-sent", TTL: 720 * time.Hour}, goodParked, "lifecycle-sent has a TTL",
		},
	} {
		t.Run(name, func(t *testing.T) {
			url, js := startTestNATS(t)
			ctx := context.Background()
			for _, bucket := range []jetstream.KeyValueConfig{tc.sent, tc.parked, {Bucket: "lifecycle-messages"}} {
				if bucket.Bucket == "" {
					continue
				}
				if _, err := js.CreateKeyValue(ctx, bucket); err != nil {
					t.Fatal(err)
				}
			}
			_, _, _, err := setupLive(ctx, testLiveConfig(url), liveEnv(), newLogger(), nil, nil, nil, func(error) {})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
			if _, err := js.KeyValue(ctx, "lifecycle-sent"); tc.sent.Bucket == "" && err == nil {
				t.Fatal("the intake created the sent bucket")
			}
		})
	}
}

func testLiveConfig(natsURL string) liveConfig {
	return liveConfig{natsURL: natsURL, sentBucket: "lifecycle-sent", messagesBucket: "lifecycle-messages",
		parkedBucket: "lifecycle-parked", resendPerSecond: 2, resendMaxWait: time.Second, giveUpAfter: 2 * time.Hour}
}

// The intake starts only if it may purge the parked bucket and read both
// buckets from their leaders, and checking that leaves the entries alone.
// Getting past the checks ends at the Milo kubeconfig.
func TestSetupLiveNeedsItsNATSPermissions(t *testing.T) {
	writeKubeconfig(t, "clusters: [")
	const pass = "0123456789"
	deny := func(subject string) *natsserver.Permissions {
		return &natsserver.Permissions{Publish: &natsserver.SubjectPermission{Allow: []string{">"}, Deny: []string{subject}}}
	}
	for name, tc := range map[string]struct {
		permissions *natsserver.Permissions
		ttl         time.Duration
		want        string
	}{
		"allowed":           {want: "loading the Milo kubeconfig"},
		"allowed, with TTL": {ttl: 720 * time.Hour, want: "loading the Milo kubeconfig"},
		"purge denied": {permissions: deny("$JS.API.STREAM.PURGE.KV_lifecycle-parked"),
			want: "checking that parked calls can be removed"},
		"leader reads of sent denied": {permissions: deny("$JS.API.STREAM.MSG.GET.KV_lifecycle-sent"),
			want: "checking that the order of events can be read"},
		"leader reads of parked denied": {permissions: deny("$JS.API.STREAM.MSG.GET.KV_lifecycle-parked"),
			want: "checking that the order of events can be read"},
		// Direct reads can come from a replica that lags, so the order check
		// must not use them.
		"direct reads denied": {permissions: deny("$JS.API.DIRECT.GET.>"), want: "loading the Milo kubeconfig"},
	} {
		t.Run(name, func(t *testing.T) {
			natsURL, js := startTestNATS(t, &natsserver.User{Username: "admin", Password: pass},
				&natsserver.User{Username: "intake", Password: pass, Permissions: tc.permissions})
			ctx := t.Context()
			for _, bucket := range []jetstream.KeyValueConfig{
				{Bucket: "lifecycle-sent"}, {Bucket: "lifecycle-messages"}, {Bucket: "lifecycle-parked", TTL: tc.ttl},
			} {
				if _, err := js.CreateKeyValue(ctx, bucket); err != nil {
					t.Fatal(err)
				}
			}
			parked, err := lifecycle.OpenParked(ctx, js, "lifecycle-parked")
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"aa", "bb"} {
				if _, err := parked.Park(ctx, key, "user-1", "Signed Up", time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			cfg := testLiveConfig(strings.Replace(natsURL, "nats://", "nats://intake:"+pass+"@", 1))
			// NATS doesn't answer what it denies, so don't sit out the checks' own
			// timeouts.
			setupCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			_, _, _, err = setupLive(setupCtx, cfg, liveEnv(), newLogger(), nil, nil, nil, func(error) {})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
			if entries, err := parked.List(ctx); err != nil || len(entries) != 2 {
				t.Fatalf("%d entries left (%v), want 2", len(entries), err)
			}
		})
	}
}

// A dry run needs none of the buckets, even with NATS configured.
func TestDryRunStartsWithoutTheBuckets(t *testing.T) {
	natsURL, js := startTestNATS(t)
	cfg := testIntakeConfig()
	cfg.live = testLiveConfig(natsURL)
	post, stop := startIntake(t, cfg, env(map[string]string{envIntakeToken: testIntakeToken, envLogHMACKey: testLogKey}))
	defer stop()
	if got := post(testIntakeToken, `{"type":"track","event":"Signed Up","userId":"user-1"}`); got != http.StatusOK {
		t.Fatalf("got %d, want 200", got)
	}
	for name := range js.KeyValueStoreNames(t.Context()).Name() {
		t.Fatalf("the dry run created %s", name)
	}
}

// The live processor applies the recipient limit.
func TestNewLiveProcessorAppliesTheRecipientLimit(t *testing.T) {
	for name, tc := range map[string]struct {
		allowed string
		want    lifecycle.Outcome
	}{
		"outside the limit": {"example.com", lifecycle.OutcomeRecipientNotAllowed},
		// No Contact exists, so getting past the limit ends here.
		"inside the limit": {"example.test", lifecycle.OutcomeParked},
		"no limit":         {"", lifecycle.OutcomeParked},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := liveConfig{giveUpAfter: time.Hour}
			if tc.allowed != "" {
				var err error
				if cfg.allowed, err = lifecycle.ParseRecipientDomains(tc.allowed); err != nil {
					t.Fatal(err)
				}
			}
			_, js := startTestNATS(t)
			bucket := func(name string) jetstream.KeyValue {
				kv, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: name})
				if err != nil {
					t.Fatal(err)
				}
				return kv
			}
			scheme := runtime.NewScheme()
			if err := iamv1alpha1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := notificationmiloapiscomv1alpha1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			milo := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(&iamv1alpha1.User{
					ObjectMeta: metav1.ObjectMeta{Name: "user-1"},
					Spec:       iamv1alpha1.UserSpec{Email: "person@example.test"},
				}).
				WithIndex(&notificationmiloapiscomv1alpha1.Contact{},
					lifecycle.ContactSubjectIndex, lifecycle.ContactSubjectIndexer).
				Build()
			var requests atomic.Int32
			resend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			}))
			t.Cleanup(resend.Close)
			base, err := url.Parse(resend.URL + "/")
			if err != nil {
				t.Fatal(err)
			}
			logIDs, err := lifecycle.NewLogIDs(testLogKey)
			if err != nil {
				t.Fatal(err)
			}
			bucket("lifecycle-parked")
			parked, err := lifecycle.OpenParked(t.Context(), js, "lifecycle-parked")
			if err != nil {
				t.Fatal(err)
			}
			ledger := &lifecycle.Ledger{Sent: bucket("lifecycle-sent"), Messages: bucket("lifecycle-messages")}
			order, err := lifecycle.OpenOrder(t.Context(), js, "lifecycle-sent", "lifecycle-parked")
			if err != nil {
				t.Fatal(err)
			}
			processor := newLiveProcessor(cfg, ledger, parked, order,
				milo, milo, lifecycle.NewResendSender("re_test_not_a_real_key", base, 2, time.Second),
				lifecycle.NewSendMetrics(prometheus.NewRegistry()), logIDs)

			got := processor.Process(t.Context(), newLogger(),
				lifecycle.Call{Type: "track", Event: "Signed Up", UserID: "user-1", MessageID: "m-1"})
			if got != tc.want || requests.Load() != 0 {
				t.Fatalf("got %s with %d Resend requests, want %s with none", got, requests.Load(), tc.want)
			}
			if users, err := processor.ReadyUsers.ReadyUsers(t.Context()); err != nil || len(users) != 0 {
				t.Fatalf("ReadyUsers = %v, %v; want no one", users, err)
			}
			for user, want := range map[string]bool{"user-1": false, "user-2": true} {
				if deleted, err := processor.People.UserDeleted(t.Context(), user); err != nil || deleted != want {
					t.Fatalf("UserDeleted(%s) = %v, %v; want %v", user, deleted, err, want)
				}
			}
		})
	}
}
