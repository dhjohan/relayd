package crypto_test

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/dhjohan/relayd/internal/crypto"
)

func keyOf(fill byte) []byte { return bytes.Repeat([]byte{fill}, crypto.KeySize) }

func newEnvelope(t *testing.T, fill byte) *crypto.Envelope {
	t.Helper()
	env, err := crypto.NewEnvelope(keyOf(fill))
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	return env
}

func TestEnvelopeRoundTrip(t *testing.T) {
	env := newEnvelope(t, 0x11)
	aad := []byte("ep_2fVZdC8Kx9TR4ZoCqHWt3NnLgRb")

	cases := map[string][]byte{
		"empty":   {},
		"one":     {'x'},
		"typical": []byte("whsec_cmVsYXlkLXRlc3Qtc2lnbmluZy1zZWNyZXQtMDEyMw=="),
		"large":   bytes.Repeat([]byte("payload-"), 8192),
	}
	for name, plaintext := range cases {
		t.Run(name, func(t *testing.T) {
			sealed, err := env.Seal(plaintext, aad)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if bytes.Contains(sealed, plaintext) && len(plaintext) > 3 {
				t.Fatal("ciphertext contains the plaintext")
			}
			got, err := env.Open(sealed, aad)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if !bytes.Equal(got, plaintext) {
				t.Errorf("Open() = %q, want %q", got, plaintext)
			}
		})
	}
}

func TestEnvelopeNonceIsUnique(t *testing.T) {
	env := newEnvelope(t, 0x11)
	plaintext := []byte("same plaintext every time")
	aad := []byte("ep_a")

	first, err := env.Seal(plaintext, aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	second, err := env.Seal(plaintext, aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if bytes.Equal(first, second) {
		t.Fatal("two seals of the same plaintext are identical: nonce is not random")
	}
	for _, sealed := range [][]byte{first, second} {
		if _, err := env.Open(sealed, aad); err != nil {
			t.Fatalf("Open of a fresh seal: %v", err)
		}
	}
}

func TestEnvelopeRejectsWrongKey(t *testing.T) {
	aad := []byte("ep_a")
	sealed, err := newEnvelope(t, 0x11).Seal([]byte("secret"), aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := newEnvelope(t, 0x22).Open(sealed, aad); !errors.Is(err, crypto.ErrDecrypt) {
		t.Errorf("Open with a different key: err = %v, want ErrDecrypt", err)
	}
}

func TestEnvelopeRejectsTamperedBytes(t *testing.T) {
	aad := []byte("ep_a")
	sealed, err := newEnvelope(t, 0x11).Seal([]byte("secret value"), aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	// One flipped byte in any segment must fail authentication: the version
	// byte, the nonce, and the ciphertext/tag are each covered.
	positions := map[string]int{
		"version": 0,
		"nonce":   1,
		"body":    len(sealed) - 1,
	}
	for name, at := range positions {
		t.Run(name, func(t *testing.T) {
			tampered := bytes.Clone(sealed)
			tampered[at] ^= 0xff
			if _, err := newEnvelope(t, 0x11).Open(tampered, aad); !errors.Is(err, crypto.ErrDecrypt) {
				t.Errorf("Open of tampered %s: err = %v, want ErrDecrypt", name, err)
			}
		})
	}
}

func TestEnvelopeBindsCiphertextToAAD(t *testing.T) {
	env := newEnvelope(t, 0x11)
	// Sealing under one endpoint id and opening under another simulates a row
	// swapped between endpoints by someone with database write access.
	sealed, err := env.Seal([]byte("endpoint a secret"), []byte("ep_a"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	for name, aad := range map[string][]byte{
		"other endpoint": []byte("ep_b"),
		"no aad":         nil,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := env.Open(sealed, aad); !errors.Is(err, crypto.ErrDecrypt) {
				t.Errorf("Open with %s: err = %v, want ErrDecrypt", name, err)
			}
		})
	}
}

func TestEnvelopeRejectsUndersizedInput(t *testing.T) {
	env := newEnvelope(t, 0x11)
	for name, sealed := range map[string][]byte{
		"nil":     nil,
		"garbage": {1, 2, 3},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := env.Open(sealed, nil); !errors.Is(err, crypto.ErrDecrypt) {
				t.Errorf("Open(%s): err = %v, want ErrDecrypt", name, err)
			}
		})
	}
}

func TestNewEnvelopeRejectsWrongKeySize(t *testing.T) {
	for _, size := range []int{0, 16, 31, 33, 64} {
		if _, err := crypto.NewEnvelope(make([]byte, size)); !errors.Is(err, crypto.ErrInvalidKey) {
			t.Errorf("NewEnvelope(%d bytes): err = %v, want ErrInvalidKey", size, err)
		}
	}
}

func TestEnvelopeZeroValueRejected(t *testing.T) {
	var env crypto.Envelope
	if _, err := env.Seal([]byte("secret"), []byte("ep_a")); !errors.Is(err, crypto.ErrNotInitialized) {
		t.Errorf("zero-value Seal: err = %v, want ErrNotInitialized", err)
	}
	if _, err := env.Open(nil, []byte("ep_a")); !errors.Is(err, crypto.ErrNotInitialized) {
		t.Errorf("zero-value Open: err = %v, want ErrNotInitialized", err)
	}
}

func TestParseMasterKey(t *testing.T) {
	valid := base64.StdEncoding.EncodeToString(keyOf(0x33))

	got, err := crypto.ParseMasterKey(valid)
	if err != nil {
		t.Fatalf("ParseMasterKey(valid): %v", err)
	}
	if !bytes.Equal(got, keyOf(0x33)) {
		t.Error("ParseMasterKey(valid) returned different bytes")
	}

	cases := map[string]string{
		"not base64":  "this is not base64!",
		"wrong size":  base64.StdEncoding.EncodeToString(make([]byte, 16)),
		"empty":       "",
		"base64 junk": "AAAA",
	}
	for name, encoded := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := crypto.ParseMasterKey(encoded)
			if !errors.Is(err, crypto.ErrInvalidKey) {
				t.Fatalf("ParseMasterKey(%q): err = %v, want ErrInvalidKey", name, err)
			}
			if encoded != "" && strings.Contains(err.Error(), encoded) {
				t.Errorf("error leaks the configured value: %v", err)
			}
		})
	}
}
