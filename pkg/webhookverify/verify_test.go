package webhookverify_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dhjohan/relayd/pkg/webhookverify"
)

const (
	testWebhookID = "msg_2KWPBgLlAfxdpx2AI54pPJ85f4W"
	testTimestamp = int64(1674087231)
	testPayload   = `{"type":"contact.created","timestamp":"2022-11-03T20:26:10.344522Z","data":{"foo":"bar"}}`

	// Independently generated known-answer vector (a separate HMAC
	// implementation produced these bytes), so the verifier is checked
	// against the specification rather than against itself.
	expectedSignature = "v1,V3PWsrvXFt5sLiInZvkSGQEofKxKndB/RyagCos3vTg="
)

var testSecretBytes = []byte("relayd-test-signing-secret-0123")

func testSecret() string {
	return webhookverify.SecretPrefix + base64.StdEncoding.EncodeToString(testSecretBytes)
}

// sign is a local, independent implementation of the sender side. It does not
// import internal/crypto on purpose: pkg/ must not depend on internal/, and a
// second implementation keeps the test honest.
func sign(t *testing.T, secret, msgID string, unixSeconds int64, payload []byte) string {
	t.Helper()
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, webhookverify.SecretPrefix))
	if err != nil {
		t.Fatalf("decoding test secret: %v", err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msgID))
	mac.Write([]byte("."))
	mac.Write([]byte(strconv.FormatInt(unixSeconds, 10)))
	mac.Write([]byte("."))
	mac.Write(payload)
	return webhookverify.SignatureVersion + "," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func fixedClock() func() time.Time {
	return func() time.Time { return time.Unix(testTimestamp, 0) }
}

func mustNew(t *testing.T, secrets []string, opts ...webhookverify.Option) *webhookverify.Verifier {
	t.Helper()
	v, err := webhookverify.New(secrets...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for _, opt := range opts {
		opt(v)
	}
	return v
}

func TestVerifyKnownVector(t *testing.T) {
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()))

	if err := v.Verify(testWebhookID, strconv.FormatInt(testTimestamp, 10), expectedSignature, []byte(testPayload)); err != nil {
		t.Fatalf("Verify(known vector): %v", err)
	}
}

func TestVerifyHTTP(t *testing.T) {
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()))

	h := http.Header{}
	h.Set(webhookverify.HeaderID, testWebhookID)
	h.Set(webhookverify.HeaderTimestamp, strconv.FormatInt(testTimestamp, 10))
	h.Set(webhookverify.HeaderSignature, sign(t, testSecret(), testWebhookID, testTimestamp, []byte(testPayload)))

	if err := v.VerifyHTTP(h, []byte(testPayload)); err != nil {
		t.Fatalf("VerifyHTTP: %v", err)
	}
}

func TestVerifyRotationWindow(t *testing.T) {
	previousSecret := webhookverify.SecretPrefix + base64.StdEncoding.EncodeToString([]byte("relayd-previous-secret-01234567"))
	v := mustNew(t, []string{testSecret(), previousSecret}, webhookverify.WithClock(fixedClock()))

	for name, secret := range map[string]string{
		"current":  testSecret(),
		"previous": previousSecret,
	} {
		t.Run(name, func(t *testing.T) {
			sig := sign(t, secret, testWebhookID, testTimestamp, []byte(testPayload))
			if err := v.Verify(testWebhookID, strconv.FormatInt(testTimestamp, 10), sig, []byte(testPayload)); err != nil {
				t.Errorf("Verify with %s secret: %v", name, err)
			}
		})
	}

	t.Run("unknown secret", func(t *testing.T) {
		stranger := webhookverify.SecretPrefix + base64.StdEncoding.EncodeToString([]byte("relayd-stranger-secret-0123456"))
		sig := sign(t, stranger, testWebhookID, testTimestamp, []byte(testPayload))
		err := v.Verify(testWebhookID, strconv.FormatInt(testTimestamp, 10), sig, []byte(testPayload))
		if !errors.Is(err, webhookverify.ErrNoMatchingSignature) {
			t.Errorf("Verify with an unknown secret: err = %v, want ErrNoMatchingSignature", err)
		}
	})
}

func TestVerifyRejectsAlteredInput(t *testing.T) {
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()))
	ts := strconv.FormatInt(testTimestamp, 10)
	sig := sign(t, testSecret(), testWebhookID, testTimestamp, []byte(testPayload))

	cases := map[string]struct {
		msgID, timestamp, signature string
		payload                     []byte
	}{
		"payload changed": {testWebhookID, ts, sig, []byte(testPayload + "x")},
		"id changed":      {"msg_other", ts, sig, []byte(testPayload)},
		"timestamp moved": {testWebhookID, strconv.FormatInt(testTimestamp+1, 10), sig, []byte(testPayload)},
		"signature junk":  {testWebhookID, ts, "v1,AAAA" + strings.TrimPrefix(sig, "v1,"), []byte(testPayload)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := v.Verify(tc.msgID, tc.timestamp, tc.signature, tc.payload)
			if !errors.Is(err, webhookverify.ErrNoMatchingSignature) {
				t.Errorf("Verify(%s): err = %v, want ErrNoMatchingSignature", name, err)
			}
		})
	}
}

func TestVerifyTimestampTolerance(t *testing.T) {
	const tolerance = 5 * time.Minute
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()), webhookverify.WithTolerance(tolerance))

	cases := map[string]struct {
		skew time.Duration
		ok   bool
	}{
		"zero":             {0, true},
		"just inside past": {-tolerance + time.Second, true},
		"just inside fut":  {tolerance - time.Second, true},
		"exactly past":     {-tolerance, true},
		"outside past":     {-tolerance - time.Second, false},
		"outside future":   {tolerance + time.Second, false},
		"replay next day":  {-24 * time.Hour, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ts := testTimestamp + int64(tc.skew.Seconds())
			sig := sign(t, testSecret(), testWebhookID, ts, []byte(testPayload))
			err := v.Verify(testWebhookID, strconv.FormatInt(ts, 10), sig, []byte(testPayload))
			if tc.ok && err != nil {
				t.Errorf("Verify(%s): unexpected error: %v", name, err)
			}
			if !tc.ok && !errors.Is(err, webhookverify.ErrTimestampOutsideTolerance) {
				t.Errorf("Verify(%s): err = %v, want ErrTimestampOutsideTolerance", name, err)
			}
		})
	}
}

func TestWithToleranceIgnoresNonPositive(t *testing.T) {
	// A zero window would reject every webhook, so it must fall back to the
	// default rather than being honoured literally.
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()), webhookverify.WithTolerance(0))

	ts := testTimestamp - 60
	sig := sign(t, testSecret(), testWebhookID, ts, []byte(testPayload))
	if err := v.Verify(testWebhookID, strconv.FormatInt(ts, 10), sig, []byte(testPayload)); err != nil {
		t.Errorf("Verify one minute old with WithTolerance(0): %v", err)
	}
}

func TestVerifyMissingHeaders(t *testing.T) {
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()))
	ts := strconv.FormatInt(testTimestamp, 10)
	sig := sign(t, testSecret(), testWebhookID, testTimestamp, []byte(testPayload))

	cases := map[string]struct{ msgID, timestamp, signature string }{
		"no id":        {"", ts, sig},
		"no timestamp": {testWebhookID, "", sig},
		"no signature": {testWebhookID, ts, ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := v.Verify(tc.msgID, tc.timestamp, tc.signature, []byte(testPayload)); !errors.Is(err, webhookverify.ErrMissingHeader) {
				t.Errorf("Verify(%s): err = %v, want ErrMissingHeader", name, err)
			}
		})
	}
}

func TestVerifyMalformedHeaders(t *testing.T) {
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()))
	sig := sign(t, testSecret(), testWebhookID, testTimestamp, []byte(testPayload))

	for name, ts := range map[string]string{
		"not a number": "yesterday",
		"float":        "1674087231.5",
		"empty-ish":    " ",
	} {
		t.Run(name, func(t *testing.T) {
			err := v.Verify(testWebhookID, ts, sig, []byte(testPayload))
			if !errors.Is(err, webhookverify.ErrMalformedHeader) {
				t.Errorf("Verify(timestamp=%q): err = %v, want ErrMalformedHeader", ts, err)
			}
		})
	}
}

func TestVerifyIgnoresUnknownSignatureVersions(t *testing.T) {
	v := mustNew(t, []string{testSecret()}, webhookverify.WithClock(fixedClock()))
	ts := strconv.FormatInt(testTimestamp, 10)
	sig := sign(t, testSecret(), testWebhookID, testTimestamp, []byte(testPayload))

	t.Run("v1 among others", func(t *testing.T) {
		header := "v2a,AAAA " + sig + " nonsense"
		if err := v.Verify(testWebhookID, ts, header, []byte(testPayload)); err != nil {
			t.Errorf("Verify with mixed versions: %v", err)
		}
	})
	t.Run("only unknown versions", func(t *testing.T) {
		header := "v2a,AAAA nonsense"
		if err := v.Verify(testWebhookID, ts, header, []byte(testPayload)); !errors.Is(err, webhookverify.ErrNoMatchingSignature) {
			t.Errorf("Verify with no v1 token: err = %v, want ErrNoMatchingSignature", err)
		}
	})
	t.Run("malformed base64 alongside a valid token", func(t *testing.T) {
		header := "v1,!!! " + sig
		if err := v.Verify(testWebhookID, ts, header, []byte(testPayload)); err != nil {
			t.Errorf("Verify with a malformed sibling token: %v", err)
		}
	})
}

func TestNewRejectsInvalidSecrets(t *testing.T) {
	cases := map[string][]string{
		"none":        {},
		"no prefix":   {base64.StdEncoding.EncodeToString(testSecretBytes)},
		"not base64":  {webhookverify.SecretPrefix + "!!!not-base64!!!"},
		"too short":   {webhookverify.SecretPrefix + base64.StdEncoding.EncodeToString(make([]byte, 23))},
		"too long":    {webhookverify.SecretPrefix + base64.StdEncoding.EncodeToString(make([]byte, 65))},
		"one of many": {testSecret(), webhookverify.SecretPrefix + "!!!"},
	}
	for name, secrets := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := webhookverify.New(secrets...); !errors.Is(err, webhookverify.ErrInvalidSecret) {
				t.Errorf("New(%s): err = %v, want ErrInvalidSecret", name, err)
			}
		})
	}
}

func TestVerifierZeroValueRejected(t *testing.T) {
	var verifier webhookverify.Verifier
	err := verifier.Verify(testWebhookID, strconv.FormatInt(testTimestamp, 10), expectedSignature, []byte(testPayload))
	if !errors.Is(err, webhookverify.ErrNotInitialized) {
		t.Errorf("zero-value Verify: err = %v, want ErrNotInitialized", err)
	}
}
