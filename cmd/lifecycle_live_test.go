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

func startTestNATS(t *testing.T) (string, jetstream.JetStream) {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS did not start")
	}
	t.Cleanup(srv.Shutdown)
	nc, err := nats.Connect(srv.ClientURL())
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
			goodSent, jetstream.KeyValueConfig{Bucket: "lifecycle-parked", TTL: time.Hour}, "lifecycle-parked has a TTL",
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
			cfg := liveConfig{natsURL: url, sentBucket: "lifecycle-sent", messagesBucket: "lifecycle-messages",
				parkedBucket:    "lifecycle-parked",
				resendPerSecond: 2, resendMaxWait: time.Second, giveUpAfter: 2 * time.Hour}
			_, _, _, err := setupLive(ctx, cfg, liveEnv(), newLogger(), nil, nil, nil, func(error) {})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
			if _, err := js.KeyValue(ctx, "lifecycle-sent"); tc.sent.Bucket == "" && err == nil {
				t.Fatal("the intake created the sent bucket")
			}
		})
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
			processor := newLiveProcessor(cfg,
				&lifecycle.Ledger{Sent: bucket("lifecycle-sent"), Messages: bucket("lifecycle-messages")}, parked,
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
