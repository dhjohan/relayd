// Package crypto holds relayd's symmetric primitives: the AES-256-GCM
// envelope that protects webhook signing secrets at rest, and the Standard
// Webhooks HMAC signer used on the wire.
//
// Nothing here logs or echoes plaintext secrets: callers hand a secret in,
// get ciphertext or a signature back, and the errors are static sentinels so
// a failure cannot echo key material into a log line. Open returns the
// decrypted plaintext to its caller by design.
package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
)

const (
	// KeySize is the master key length in bytes (AES-256).
	KeySize = 32

	nonceSize = 12

	// envelopeVersion identifies the sealed byte layout so a future format
	// change can be told apart from this one instead of silently failing to
	// decrypt. Bump it only together with the next migration.
	envelopeVersion byte = 1
)

var (
	// ErrInvalidKey means the master key is absent, not base64, or the wrong
	// length. It never carries the key itself.
	ErrInvalidKey = errors.New("crypto: invalid master key")

	// ErrDecrypt means the envelope failed authentication: wrong key, wrong
	// associated data, or tampered bytes. All three are one error on purpose —
	// distinguishing them hands an attacker an oracle.
	ErrDecrypt = errors.New("crypto: envelope authentication failed")
)

// Envelope seals and opens secrets with AES-256-GCM. It is safe for concurrent
// use: cipher.AEAD holds no per-call state. The zero value is not usable; use
// NewEnvelope.
type Envelope struct {
	aead cipher.AEAD
}

// NewEnvelope returns an Envelope bound to a 32-byte master key.
func NewEnvelope(masterKey []byte) (*Envelope, error) {
	if len(masterKey) != KeySize {
		return nil, fmt.Errorf("%w: got %d bytes, want %d", ErrInvalidKey, len(masterKey), KeySize)
	}
	block, err := aes.NewCipher(masterKey)
	if err != nil {
		return nil, fmt.Errorf("crypto: new aes cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("crypto: new gcm: %w", err)
	}
	return &Envelope{aead: aead}, nil
}

// ParseMasterKey decodes the base64-encoded master key from configuration.
// The error deliberately omits the input: configuration values are secrets.
func ParseMasterKey(encoded string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: not valid standard base64", ErrInvalidKey)
	}
	if len(raw) != KeySize {
		return nil, fmt.Errorf("%w: decoded %d bytes, want %d", ErrInvalidKey, len(raw), KeySize)
	}
	return raw, nil
}

// Seal encrypts plaintext under a random nonce, binding the ciphertext to aad.
//
// Callers must pass the owning endpoint's id as aad: a secret sealed for one
// endpoint then cannot be opened as another endpoint's, even by someone who
// can write rows (ARCHITECTURE.md invariant 9).
func (e *Envelope) Seal(plaintext, aad []byte) ([]byte, error) {
	if e.aead == nil {
		return nil, ErrNotInitialized
	}
	nonce := make([]byte, nonceSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("crypto: read nonce: %w", err)
	}
	// version || nonce || ciphertext+tag
	out := make([]byte, 0, 1+nonceSize+len(plaintext)+e.aead.Overhead())
	out = append(out, envelopeVersion)
	out = append(out, nonce...)
	return e.aead.Seal(out, nonce, plaintext, aad), nil
}

// Open authenticates and decrypts a value produced by Seal with the same aad.
func (e *Envelope) Open(sealed, aad []byte) ([]byte, error) {
	if e.aead == nil {
		return nil, ErrNotInitialized
	}
	if len(sealed) < 1+nonceSize+e.aead.Overhead() {
		return nil, ErrDecrypt
	}
	if sealed[0] != envelopeVersion {
		return nil, ErrDecrypt
	}
	nonce := sealed[1 : 1+nonceSize]
	plaintext, err := e.aead.Open(nil, nonce, sealed[1+nonceSize:], aad)
	if err != nil {
		return nil, ErrDecrypt
	}
	return plaintext, nil
}
