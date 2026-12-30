package worker

import (
	"encoding/base64"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/dhjohan/relayd/internal/crypto"
	"github.com/dhjohan/relayd/internal/sender"
	"github.com/dhjohan/relayd/internal/store"
	"github.com/dhjohan/relayd/pkg/webhookverify"
)

func TestNewPoolRequiresDeps(t *testing.T) {
	claims := store.NewClaimStore(nil)
	outcomes := store.NewOutcomeStore(nil)
	events := store.NewEventStore(nil)
	endpoints := &store.EndpointStore{}
	sc := sender.NewClient(sender.Config{})

	tests := []struct {
		name string
		deps Deps
	}{
		{"missing claims", Deps{Outcomes: outcomes, Events: events, Endpoints: endpoints, Sender: sc}},
		{"missing outcomes", Deps{Claims: claims, Events: events, Endpoints: endpoints, Sender: sc}},
		{"missing events", Deps{Claims: claims, Outcomes: outcomes, Endpoints: endpoints, Sender: sc}},
		{"missing endpoints", Deps{Claims: claims, Outcomes: outcomes, Events: events, Sender: sc}},
		{"missing sender", Deps{Claims: claims, Outcomes: outcomes, Events: events, Endpoints: endpoints}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewPool(Config{WorkerID: "w"}, tc.deps); err == nil {
				t.Fatal("NewPool() with incomplete deps: expected error, got nil")
			}
		})
	}

	if _, err := NewPool(Config{}, Deps{Claims: claims, Outcomes: outcomes, Events: events, Endpoints: endpoints, Sender: sc}); err == nil {
		t.Fatal("NewPool() with empty worker id: expected error, got nil")
	}
}

func TestNewPoolAppliesDefaults(t *testing.T) {
	p, err := NewPool(Config{WorkerID: "w"}, Deps{
		Claims:    store.NewClaimStore(nil),
		Outcomes:  store.NewOutcomeStore(nil),
		Events:    store.NewEventStore(nil),
		Endpoints: &store.EndpointStore{},
		Sender:    sender.NewClient(sender.Config{}),
	})
	if err != nil {
		t.Fatalf("NewPool(): %v", err)
	}
	if p.cfg.Concurrency != DefaultConcurrency {
		t.Errorf("Concurrency = %d, want %d", p.cfg.Concurrency, DefaultConcurrency)
	}
	if p.cfg.ClaimBatch != DefaultClaimBatch {
		t.Errorf("ClaimBatch = %d, want %d", p.cfg.ClaimBatch, DefaultClaimBatch)
	}
	if p.cfg.PollInterval != DefaultPollInterval {
		t.Errorf("PollInterval = %v, want %v", p.cfg.PollInterval, DefaultPollInterval)
	}
	if p.cfg.RetryDelay != store.DefaultRetryDelay {
		t.Errorf("RetryDelay = %v, want %v", p.cfg.RetryDelay, store.DefaultRetryDelay)
	}
	if p.cfg.ShutdownTimeout != DefaultShutdownTimeout {
		t.Errorf("ShutdownTimeout = %v, want %v", p.cfg.ShutdownTimeout, DefaultShutdownTimeout)
	}
	if p.cfg.ReaperInterval != DefaultReaperInterval {
		t.Errorf("ReaperInterval = %v, want %v", p.cfg.ReaperInterval, DefaultReaperInterval)
	}
}

func TestDefaultWorkerID(t *testing.T) {
	a, err := DefaultWorkerID()
	if err != nil {
		t.Fatalf("DefaultWorkerID(): %v", err)
	}
	b, err := DefaultWorkerID()
	if err != nil {
		t.Fatalf("DefaultWorkerID() second: %v", err)
	}
	if a == "" || b == "" {
		t.Fatalf("worker ids must be non-empty: %q, %q", a, b)
	}
	if a == b {
		t.Fatalf("worker ids must be process-unique: %q repeated", a)
	}
}

// fixedSecret derives a spec-compliant secret from fixed bytes so tests are
// deterministic.
func fixedSecret(t *testing.T, b byte) string {
	t.Helper()
	key := make([]byte, crypto.MinSecretBytes+8)
	for i := range key {
		key[i] = b + byte(i)
	}
	return crypto.SecretPrefix + base64.StdEncoding.EncodeToString(key)
}

func TestSignHeadersVerifiesAgainstReceiver(t *testing.T) {
	secret := fixedSecret(t, 1)
	d := store.ClaimedDelivery{WebhookID: "msg_0123456789abcdef0123456789abcdef"}
	payload := []byte(`{"order_id":"ord_1"}`)
	now := time.Now()

	h, err := signHeaders(d, store.EndpointSecrets{Current: secret}, payload, now)
	if err != nil {
		t.Fatalf("signHeaders(): %v", err)
	}
	if got := h.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := h.Get(crypto.HeaderID); got != d.WebhookID {
		t.Errorf("webhook-id = %q, want %q", got, d.WebhookID)
	}
	ts := h.Get(crypto.HeaderTimestamp)
	if got, err := strconv.ParseInt(ts, 10, 64); err != nil || got != now.Unix() {
		t.Errorf("webhook-timestamp = %q, want %d", ts, now.Unix())
	}

	// The headers must verify with the receiver's own verifier: this is the
	// wire contract, not an implementation detail.
	v, err := webhookverify.New(secret)
	if err != nil {
		t.Fatalf("webhookverify.New(): %v", err)
	}
	if err := v.VerifyHTTP(http.Header(h), payload); err != nil {
		t.Fatalf("receiver verification failed: %v", err)
	}

	// And it must fail for a different payload: the signature covers the
	// exact bytes on the wire.
	if err := v.VerifyHTTP(http.Header(h), []byte(`{"order_id":"tampered"}`)); err == nil {
		t.Fatal("verification passed for a tampered payload")
	}
}

func TestSignHeadersRotationWindow(t *testing.T) {
	current := fixedSecret(t, 1)
	previous := fixedSecret(t, 2)
	d := store.ClaimedDelivery{WebhookID: "msg_0123456789abcdef0123456789abcdef"}
	payload := []byte(`{"order_id":"ord_2"}`)

	h, err := signHeaders(d, store.EndpointSecrets{
		Current:     current,
		Previous:    previous,
		HasPrevious: true,
	}, payload, time.Now())
	if err != nil {
		t.Fatalf("signHeaders(): %v", err)
	}

	// During the grace window, both the new and the old secret verify.
	for name, secret := range map[string]string{"current": current, "previous": previous} {
		v, err := webhookverify.New(secret)
		if err != nil {
			t.Fatalf("webhookverify.New(%s): %v", name, err)
		}
		if err := v.VerifyHTTP(http.Header(h), payload); err != nil {
			t.Fatalf("receiver with the %s secret failed verification: %v", name, err)
		}
	}

	// The current secret's token comes first in the space-delimited header.
	sig := h.Get(crypto.HeaderSignature)
	cur, err := crypto.NewSigner(current)
	if err != nil {
		t.Fatalf("NewSigner(current): %v", err)
	}
	want, err := cur.Signature(d.WebhookID, time.Unix(mustUnix(t, h), 0), payload)
	if err != nil {
		t.Fatalf("Signature(current): %v", err)
	}
	if len(sig) < len(want)+1 || sig[:len(want)] != want {
		t.Errorf("signature header = %q, want the current secret's token %q first", sig, want)
	}
}

func mustUnix(t *testing.T, h http.Header) int64 {
	t.Helper()
	n, err := strconv.ParseInt(h.Get(crypto.HeaderTimestamp), 10, 64)
	if err != nil {
		t.Fatalf("parse webhook-timestamp: %v", err)
	}
	return n
}
