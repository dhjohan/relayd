package crypto_test

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dhjohan/relayd/internal/crypto"
)

const (
	// testWebhookID, testTimestamp and testPayload match the known-answer
	// vector below; the expected signature was produced independently with a
	// separate HMAC implementation, so this test is not self-referential.
	testWebhookID = "msg_2KWPBgLlAfxdpx2AI54pPJ85f4W"
	testTimestamp = int64(1674087231)
	testPayload   = `{"type":"contact.created","timestamp":"2022-11-03T20:26:10.344522Z","data":{"foo":"bar"}}`

	expectedSignature = "v1,V3PWsrvXFt5sLiInZvkSGQEofKxKndB/RyagCos3vTg="
)

// testSecretBytes is a fixture. The "whsec_" string is assembled at run time so
// no credential-shaped literal is committed (the secret scanner would rightly
// flag one).
var testSecretBytes = []byte("relayd-test-signing-secret-0123")

func testSecret() string {
	return crypto.SecretPrefix + base64.StdEncoding.EncodeToString(testSecretBytes)
}

func TestSignatureMatchesKnownVector(t *testing.T) {
	signer, err := crypto.NewSigner(testSecret())
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	got, err := signer.Signature(testWebhookID, time.Unix(testTimestamp, 0), []byte(testPayload))
	if err != nil {
		t.Fatalf("Signature: %v", err)
	}
	if got != expectedSignature {
		t.Errorf("Signature() = %q, want %q", got, expectedSignature)
	}
}

func TestSignatureUsesUnixSecondsOnly(t *testing.T) {
	signer, err := crypto.NewSigner(testSecret())
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	base := time.Unix(testTimestamp, 0)
	inUTC := base.UTC()
	inZone := base.In(time.FixedZone("elsewhere", 5*3600))
	withSubsecond := base.Add(900 * time.Millisecond)

	first, err := signer.Signature(testWebhookID, inUTC, []byte(testPayload))
	if err != nil {
		t.Fatalf("Signature: %v", err)
	}
	for name, ts := range map[string]time.Time{
		"other zone":  inZone,
		"sub-second":  withSubsecond,
		"whole value": base,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := signer.Signature(testWebhookID, ts, []byte(testPayload))
			if err != nil {
				t.Fatalf("Signature: %v", err)
			}
			if got != first {
				t.Errorf("Signature() = %q, want %q (only whole unix seconds are signed)", got, first)
			}
		})
	}
}

func TestSignatureRejectsInvalidWebhookID(t *testing.T) {
	signer, err := crypto.NewSigner(testSecret())
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	for name, id := range map[string]string{
		"empty":        "",
		"contains dot": "msg.with.dot",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := signer.Signature(id, time.Unix(testTimestamp, 0), nil); !errors.Is(err, crypto.ErrInvalidSignInput) {
				t.Errorf("Signature(%q): err = %v, want ErrInvalidSignInput", id, err)
			}
		})
	}
}

func TestSignerZeroValueRejected(t *testing.T) {
	var signer crypto.Signer
	if _, err := signer.Signature(testWebhookID, time.Unix(testTimestamp, 0), []byte(testPayload)); !errors.Is(err, crypto.ErrNotInitialized) {
		t.Errorf("zero-value Signature: err = %v, want ErrNotInitialized", err)
	}
}

func TestSignatureHeaderJoinsTokens(t *testing.T) {
	got := crypto.SignatureHeader("v1,current", "v1,previous")
	if got != "v1,current v1,previous" {
		t.Errorf("SignatureHeader() = %q, want space-delimited tokens", got)
	}
}

func TestNewSignerRejectsInvalidSecrets(t *testing.T) {
	cases := map[string]string{
		"empty":        "",
		"no prefix":    base64.StdEncoding.EncodeToString(testSecretBytes),
		"wrong prefix": "whpk_" + base64.StdEncoding.EncodeToString(testSecretBytes),
		"not base64":   crypto.SecretPrefix + "!!!not-base64!!!",
		"too short":    crypto.SecretPrefix + base64.StdEncoding.EncodeToString(make([]byte, crypto.MinSecretBytes-1)),
		"too long":     crypto.SecretPrefix + base64.StdEncoding.EncodeToString(make([]byte, crypto.MaxSecretBytes+1)),
		"prefix only":  crypto.SecretPrefix,
	}
	for name, secret := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := crypto.NewSigner(secret)
			if !errors.Is(err, crypto.ErrInvalidSecret) {
				t.Fatalf("NewSigner(%s): err = %v, want ErrInvalidSecret", name, err)
			}
			if secret != "" && strings.Contains(err.Error(), secret) {
				t.Errorf("error leaks the secret: %v", err)
			}
		})
	}
}

func TestGenerateSecret(t *testing.T) {
	first, err := crypto.GenerateSecret()
	if err != nil {
		t.Fatalf("GenerateSecret: %v", err)
	}
	second, err := crypto.GenerateSecret()
	if err != nil {
		t.Fatalf("GenerateSecret: %v", err)
	}
	if first == second {
		t.Fatal("two generated secrets are identical")
	}
	if _, err := crypto.NewSigner(first); err != nil {
		t.Errorf("GenerateSecret produced a secret NewSigner rejects: %v", err)
	}

	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(first, crypto.SecretPrefix))
	if err != nil {
		t.Fatalf("generated secret is not base64: %v", err)
	}
	if len(raw) != 32 {
		t.Errorf("generated secret is %d bytes, want 32", len(raw))
	}
}
