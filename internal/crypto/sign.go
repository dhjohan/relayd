package crypto

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// Standard Webhooks header names and wire constants. The values are fixed by
// the specification (https://www.standardwebhooks.com) and must never be
// "improved" locally: receivers verify against them literally.
const (
	HeaderID        = "webhook-id"
	HeaderTimestamp = "webhook-timestamp"
	HeaderSignature = "webhook-signature"

	// SecretPrefix marks a symmetric Standard Webhooks secret.
	SecretPrefix = "whsec_"

	// SignatureVersion is the symmetric signature identifier. The spec's
	// asymmetric counterpart (v2a) is not implemented.
	SignatureVersion = "v1"

	// MinSecretBytes and MaxSecretBytes bound a spec-compliant secret.
	MinSecretBytes = 24
	MaxSecretBytes = 64

	generatedSecretBytes = 32
)

var (
	// ErrInvalidSecret means a signing secret is not "whsec_" + base64 with a
	// spec-compliant length. It never carries the secret itself.
	ErrInvalidSecret = errors.New("crypto: invalid signing secret")

	// ErrInvalidSignInput means the caller handed signing input the spec
	// forbids, such as a webhook id containing a full stop.
	ErrInvalidSignInput = errors.New("crypto: invalid signature input")

	// ErrNotInitialized means a zero-value Signer or Envelope was used instead
	// of NewSigner or NewEnvelope. A valid signer key is never empty.
	ErrNotInitialized = errors.New("crypto: not initialized")
)

// Signer produces Standard Webhooks v1 signatures for one endpoint secret.
// It is safe for concurrent use. The zero value is not usable; use NewSigner.
type Signer struct {
	key []byte
}

// NewSigner parses a "whsec_" + base64 secret. Rotation keeps two Signers
// alive at once (current and previous) so both signatures can be emitted.
func NewSigner(secret string) (*Signer, error) {
	encoded, ok := strings.CutPrefix(secret, SecretPrefix)
	if !ok {
		return nil, fmt.Errorf("%w: missing %q prefix", ErrInvalidSecret, SecretPrefix)
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: payload is not standard base64", ErrInvalidSecret)
	}
	if len(key) < MinSecretBytes || len(key) > MaxSecretBytes {
		return nil, fmt.Errorf("%w: %d bytes, want %d..%d", ErrInvalidSecret, len(key), MinSecretBytes, MaxSecretBytes)
	}
	return &Signer{key: key}, nil
}

// GenerateSecret returns a fresh random secret in the spec's wire format.
func GenerateSecret() (string, error) {
	buf := make([]byte, generatedSecretBytes)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", fmt.Errorf("crypto: generate signing secret: %w", err)
	}
	return SecretPrefix + base64.StdEncoding.EncodeToString(buf), nil
}

// Signature returns the "v1,<base64(HMAC)>" token for one delivery attempt.
//
// webhookID is stable across retries of the same delivery, while timestamp is
// the attempt's own time, which is what bounds the receiver's replay window.
// The payload must be the exact bytes that go on the wire: any re-serialization
// changes the signature.
func (s *Signer) Signature(webhookID string, timestamp time.Time, payload []byte) (string, error) {
	if len(s.key) == 0 {
		return "", ErrNotInitialized
	}
	// A full stop is the field separator the receiver splits on, so an id
	// containing one could shift field boundaries (the spec forbids it too).
	if webhookID == "" || strings.Contains(webhookID, ".") {
		return "", fmt.Errorf("%w: webhook id must be non-empty and contain no %q", ErrInvalidSignInput, ".")
	}

	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte(webhookID))
	mac.Write([]byte("."))
	mac.Write([]byte(strconv.FormatInt(timestamp.Unix(), 10)))
	mac.Write([]byte("."))
	mac.Write(payload)

	return SignatureVersion + "," + base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// SignatureHeader joins tokens into the space-delimited header value. Emit the
// current secret's signature first: receivers accept any token, and a human
// reading a failed request sees the one that matters first.
func SignatureHeader(tokens ...string) string {
	return strings.Join(tokens, " ")
}
