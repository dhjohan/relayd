// Package webhookverify verifies Standard Webhooks signatures.
//
// It is relayd's public surface: consumers of relayd webhooks can import it to
// authenticate deliveries without depending on relayd itself, which is why it
// must not import internal/ packages (ARCHITECTURE.md, visibility rule).
//
// Verification follows the specification
// (https://www.standardwebhooks.com): the signature covers
// "webhook-id.webhook-timestamp.payload", comparison is constant time, the
// timestamp must fall inside a tolerance window to bound replay, and several
// signatures may be present so a secret can be rotated with zero downtime.
//
// Verification proves authenticity, not freshness of business state: relayd is
// at-least-once, so callers should also dedupe on the webhook-id header.
package webhookverify

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Header names and wire constants fixed by the specification.
const (
	HeaderID        = "webhook-id"
	HeaderTimestamp = "webhook-timestamp"
	HeaderSignature = "webhook-signature"

	// SecretPrefix marks a symmetric Standard Webhooks secret.
	SecretPrefix = "whsec_"

	// SignatureVersion is the only signature scheme this verifier accepts.
	// Tokens carrying another version are ignored rather than rejected, so a
	// sender may add speculative schemes without breaking verification.
	SignatureVersion = "v1"

	// DefaultTolerance bounds clock skew and replay when none is configured.
	DefaultTolerance = 5 * time.Minute

	minSecretBytes = 24
	maxSecretBytes = 64
)

var (
	// ErrMissingHeader means a required webhook-* header was absent.
	ErrMissingHeader = errors.New("webhookverify: missing required header")

	// ErrMalformedHeader means a header was present but unparseable.
	ErrMalformedHeader = errors.New("webhookverify: malformed header")

	// ErrTimestampOutsideTolerance means the timestamp is too far from now, so
	// the request may be a replay (or the clocks disagree).
	ErrTimestampOutsideTolerance = errors.New("webhookverify: timestamp outside tolerance")

	// ErrNoMatchingSignature means no v1 token verified against any secret.
	ErrNoMatchingSignature = errors.New("webhookverify: no matching signature")

	// ErrInvalidSecret means a configured secret is not "whsec_" + base64 of a
	// spec-compliant length.
	ErrInvalidSecret = errors.New("webhookverify: invalid secret")

	// ErrNotInitialized means the zero value was used instead of New.
	ErrNotInitialized = errors.New("webhookverify: verifier not initialized")
)

// Option configures a Verifier.
type Option func(*Verifier)

// WithTolerance overrides how far a timestamp may drift from now. Non-positive
// values are ignored: a zero window is never what a caller means, and it would
// reject every request.
func WithTolerance(d time.Duration) Option {
	return func(v *Verifier) {
		if d > 0 {
			v.tolerance = d
		}
	}
}

// WithClock overrides the time source, so tests can exercise the tolerance
// window without sleeping.
func WithClock(now func() time.Time) Option {
	return func(v *Verifier) {
		if now != nil {
			v.now = now
		}
	}
}

// Verifier checks signatures against one or more endpoint secrets. Pass the
// previous secret alongside the current one during a rotation window. The zero
// value is not usable; use New.
type Verifier struct {
	keys      [][]byte
	tolerance time.Duration
	now       func() time.Time
}

// New builds a Verifier. At least one secret is required; a bad secret fails
// here rather than silently failing every delivery later.
func New(secrets ...string) (*Verifier, error) {
	if len(secrets) == 0 {
		return nil, fmt.Errorf("%w: at least one secret is required", ErrInvalidSecret)
	}

	v := &Verifier{tolerance: DefaultTolerance, now: time.Now}
	for _, secret := range secrets {
		key, err := parseSecret(secret)
		if err != nil {
			return nil, err
		}
		v.keys = append(v.keys, key)
	}
	return v, nil
}

// parseSecret mirrors internal/crypto's parser. The duplication is forced by
// the visibility rule (this package must not import internal/); keep the two
// in step when either changes.
func parseSecret(secret string) ([]byte, error) {
	encoded, ok := strings.CutPrefix(secret, SecretPrefix)
	if !ok {
		return nil, fmt.Errorf("%w: missing %q prefix", ErrInvalidSecret, SecretPrefix)
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: payload is not standard base64", ErrInvalidSecret)
	}
	if len(key) < minSecretBytes || len(key) > maxSecretBytes {
		return nil, fmt.Errorf("%w: %d bytes, want %d..%d", ErrInvalidSecret, len(key), minSecretBytes, maxSecretBytes)
	}
	return key, nil
}

// VerifyHTTP verifies a received request's headers and body.
func (v *Verifier) VerifyHTTP(h http.Header, payload []byte) error {
	return v.Verify(
		h.Get(HeaderID),
		h.Get(HeaderTimestamp),
		h.Get(HeaderSignature),
		payload,
	)
}

// Verify checks the three Standard Webhooks values against payload.
//
// timestamp is the raw header value, not a parsed time: the signature covers
// the bytes as sent, so re-formatting it here would break verification for
// senders whose serialization differs from ours.
func (v *Verifier) Verify(msgID, timestamp, signatureHeader string, payload []byte) error {
	if v.now == nil {
		return fmt.Errorf("%w: zero value; use New", ErrNotInitialized)
	}
	switch {
	case msgID == "":
		return fmt.Errorf("%w: %s", ErrMissingHeader, HeaderID)
	case timestamp == "":
		return fmt.Errorf("%w: %s", ErrMissingHeader, HeaderTimestamp)
	case signatureHeader == "":
		return fmt.Errorf("%w: %s", ErrMissingHeader, HeaderSignature)
	}

	unixSeconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: %s is not an integer unix timestamp", ErrMalformedHeader, HeaderTimestamp)
	}
	if skew := v.now().Sub(time.Unix(unixSeconds, 0)); skew > v.tolerance || skew < -v.tolerance {
		return fmt.Errorf("%w: %.0fs from now, limit %s", ErrTimestampOutsideTolerance, skew.Seconds(), v.tolerance)
	}

	expected := make([][]byte, len(v.keys))
	for i, key := range v.keys {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(msgID))
		mac.Write([]byte("."))
		mac.Write([]byte(timestamp))
		mac.Write([]byte("."))
		mac.Write(payload)
		expected[i] = mac.Sum(nil)
	}

	for _, token := range strings.Fields(signatureHeader) {
		version, encoded, ok := strings.Cut(token, ",")
		if !ok || version != SignatureVersion {
			continue
		}
		got, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			continue
		}
		for _, want := range expected {
			// Constant time: a byte-wise comparison would let an attacker
			// forge a signature one byte at a time.
			if hmac.Equal(got, want) {
				return nil
			}
		}
	}

	return ErrNoMatchingSignature
}
