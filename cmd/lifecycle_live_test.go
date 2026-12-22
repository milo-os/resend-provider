package main

import (
	"context"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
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
	for name, tc := range map[string]struct {
		sent jetstream.KeyValueConfig
		want string
	}{
		"missing":  {jetstream.KeyValueConfig{}, "opening KV bucket lifecycle-sent"},
		"with TTL": {jetstream.KeyValueConfig{Bucket: "lifecycle-sent", TTL: time.Hour}, "TTL"},
		"in memory": {
			jetstream.KeyValueConfig{Bucket: "lifecycle-sent", Storage: jetstream.MemoryStorage}, "not stored on file",
		},
	} {
		t.Run(name, func(t *testing.T) {
			url, js := startTestNATS(t)
			ctx := context.Background()
			if tc.sent.Bucket != "" {
				if _, err := js.CreateKeyValue(ctx, tc.sent); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "lifecycle-messages"}); err != nil {
				t.Fatal(err)
			}
			cfg := liveConfig{natsURL: url, sentBucket: "lifecycle-sent", messagesBucket: "lifecycle-messages",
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
