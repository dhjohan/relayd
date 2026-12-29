package sender

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// newTestClient builds a Client that is allowed to reach the loopback httptest
// servers used throughout these tests.
func newTestClient(timeout time.Duration) *Client {
	return NewClient(Config{AllowPrivateIPs: true, Timeout: timeout})
}

func TestSendSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("accepted"))
	}))
	defer srv.Close()

	res := newTestClient(5*time.Second).Send(context.Background(), Request{
		URL:  srv.URL + "/hook",
		Body: []byte(`{"event":"order.created"}`),
	})
	if res.Outcome != OutcomeSuccess {
		t.Fatalf("outcome = %v, want success (err %v)", res.Outcome, res.Err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	if res.Snippet != "accepted" {
		t.Fatalf("snippet = %q, want %q", res.Snippet, "accepted")
	}
	if res.Err != nil {
		t.Fatalf("err = %v, want nil", res.Err)
	}
}

func TestSendOutcomeMatrix(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/"))
		if err != nil {
			code = http.StatusInternalServerError
		}
		w.WriteHeader(code)
	}))
	defer srv.Close()

	tests := []struct {
		code int
		want Outcome
	}{
		{200, OutcomeSuccess},
		{201, OutcomeSuccess},
		{204, OutcomeSuccess},
		{400, OutcomeTerminal},
		{404, OutcomeTerminal},
		{418, OutcomeTerminal},
		{408, OutcomeRetryable},
		{429, OutcomeRetryable},
		{500, OutcomeRetryable},
		{503, OutcomeRetryable},
	}
	client := newTestClient(5 * time.Second)
	for _, tc := range tests {
		res := client.Send(context.Background(), Request{URL: srv.URL + "/" + strconv.Itoa(tc.code)})
		if res.Outcome != tc.want {
			t.Fatalf("status %d: outcome = %v, want %v (err %v)", tc.code, res.Outcome, tc.want, res.Err)
		}
		if res.StatusCode != tc.code {
			t.Fatalf("status %d: StatusCode = %d", tc.code, res.StatusCode)
		}
	}
}

func TestSendDoesNotFollowRedirect(t *testing.T) {
	var targetHits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/target" {
			atomic.AddInt32(&targetHits, 1)
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, "/target", http.StatusFound)
	}))
	defer srv.Close()

	res := newTestClient(5*time.Second).Send(context.Background(), Request{URL: srv.URL + "/start"})
	if res.StatusCode != http.StatusFound {
		t.Fatalf("status = %d, want 302 (redirect must not be followed)", res.StatusCode)
	}
	if res.Outcome != OutcomeTerminal {
		t.Fatalf("outcome = %v, want terminal for 3xx", res.Outcome)
	}
	if got := atomic.LoadInt32(&targetHits); got != 0 {
		t.Fatalf("redirect target hit %d times, want 0", got)
	}
}

func TestSendTimeoutIsRetryable(t *testing.T) {
	// A slowloris-style receiver: it never sends response headers, so the
	// client's per-request deadline must fire and map to a retryable outcome.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	res := newTestClient(150*time.Millisecond).Send(context.Background(), Request{URL: srv.URL + "/slow"})
	if res.Outcome != OutcomeRetryable {
		t.Fatalf("outcome = %v, want retryable on timeout (err %v)", res.Outcome, res.Err)
	}
	if res.Err == nil {
		t.Fatal("expected a transport error on timeout")
	}
	if !errors.Is(res.Err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", res.Err)
	}
}

func TestSendConnectionRefusedIsRetryable(t *testing.T) {
	// Bind then immediately release a loopback port so nothing is listening.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	res := newTestClient(2*time.Second).Send(context.Background(), Request{URL: "http://" + addr + "/"})
	if res.Outcome != OutcomeRetryable {
		t.Fatalf("outcome = %v, want retryable on connection refused (err %v)", res.Outcome, res.Err)
	}
	if res.Err == nil {
		t.Fatal("expected a transport error on connection refused")
	}
}

func TestSendSSRFBlockedIsTerminal(t *testing.T) {
	// The SSRF guard is enabled; a loopback target must be rejected at dial
	// time and surfaced as a terminal outcome, never retried.
	client := NewClient(Config{}) // AllowPrivateIPs defaults to false
	res := client.Send(context.Background(), Request{URL: "http://127.0.0.1:9/"})
	if res.Outcome != OutcomeTerminal {
		t.Fatalf("outcome = %v, want terminal for blocked address (err %v)", res.Outcome, res.Err)
	}
	if !errors.Is(res.Err, ErrBlockedAddress) {
		t.Fatalf("err = %v, want ErrBlockedAddress", res.Err)
	}
}

func TestSendRetryAfter(t *testing.T) {
	future := time.Now().Add(30 * time.Second).UTC().Format(http.TimeFormat)
	tests := []struct {
		name       string
		header     string
		wantStatus int
		minWait    time.Duration
		maxWait    time.Duration
	}{
		{"seconds", "120", http.StatusTooManyRequests, 120 * time.Second, 120 * time.Second},
		{"http date", future, http.StatusServiceUnavailable, 25 * time.Second, 35 * time.Second},
		{"invalid ignored", "not-a-duration", http.StatusTooManyRequests, 0, 0},
		{"missing ignored", "", http.StatusTooManyRequests, 0, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.header != "" {
					w.Header().Set("Retry-After", tc.header)
				}
				w.WriteHeader(tc.wantStatus)
			}))
			defer srv.Close()

			res := newTestClient(5*time.Second).Send(context.Background(), Request{URL: srv.URL + "/"})
			if res.Outcome != outcomeForStatus(tc.wantStatus) {
				t.Fatalf("outcome = %v for status %d", res.Outcome, tc.wantStatus)
			}
			if res.RetryAfter < tc.minWait || res.RetryAfter > tc.maxWait {
				t.Fatalf("RetryAfter = %v, want within [%v, %v]", res.RetryAfter, tc.minWait, tc.maxWait)
			}
		})
	}
}

func TestSendCapsLargeBody(t *testing.T) {
	// The receiver streams a very large body; the sender must capture only a
	// bounded snippet and must not read (or buffer) the whole response.
	const totalChunks = 800 // 800 * 64 KiB ~= 50 MiB
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		chunk := bytes.Repeat([]byte("x"), 64*1024)
		flusher, ok := w.(http.Flusher)
		if !ok {
			return
		}
		for i := 0; i < totalChunks; i++ {
			if _, err := w.Write(chunk); err != nil {
				return // client stopped reading
			}
			flusher.Flush()
			if r.Context().Err() != nil {
				return
			}
		}
	}))
	defer srv.Close()

	res := newTestClient(10*time.Second).Send(context.Background(), Request{URL: srv.URL + "/huge"})
	if res.Outcome != OutcomeSuccess {
		t.Fatalf("outcome = %v, want success (err %v)", res.Outcome, res.Err)
	}
	if len(res.Snippet) > snippetCap {
		t.Fatalf("snippet length = %d, want <= %d", len(res.Snippet), snippetCap)
	}
}

// countingReader produces an endless stream of bytes and counts how many were
// read, so readSnippet's bound can be asserted precisely.
type countingReader struct{ read int64 }

func (c *countingReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'a'
	}
	c.read += int64(len(p))
	return len(p), nil
}

func TestReadSnippetCaps(t *testing.T) {
	cr := &countingReader{}
	snippet := readSnippet(cr)
	if len(snippet) > snippetCap {
		t.Fatalf("snippet length = %d, want <= %d", len(snippet), snippetCap)
	}
	if max := int64(snippetCap + drainCap); cr.read > max {
		t.Fatalf("read %d bytes from an endless body, want <= %d", cr.read, max)
	}
}

func TestNewTransportTuningAndNoProxy(t *testing.T) {
	tr := newTransport(false)
	if tr.TLSHandshakeTimeout != tlsHandshakeTimeout {
		t.Fatalf("TLSHandshakeTimeout = %v, want %v", tr.TLSHandshakeTimeout, tlsHandshakeTimeout)
	}
	if tr.ResponseHeaderTimeout != responseHeaderTimeout {
		t.Fatalf("ResponseHeaderTimeout = %v, want %v", tr.ResponseHeaderTimeout, responseHeaderTimeout)
	}
	if tr.MaxIdleConnsPerHost != maxIdleConnsPerHost {
		t.Fatalf("MaxIdleConnsPerHost = %d, want %d", tr.MaxIdleConnsPerHost, maxIdleConnsPerHost)
	}

	// Environment proxies must be ignored even when set: Proxy is pinned.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:9")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:9")
	proxy, err := tr.Proxy(httptest.NewRequest(http.MethodGet, "https://example.com/hook", nil))
	if err != nil {
		t.Fatalf("Proxy err = %v, want nil", err)
	}
	if proxy != nil {
		t.Fatalf("Proxy = %v, want nil (no environment proxies)", proxy)
	}
}

func TestNewClientDefaults(t *testing.T) {
	if c := NewClient(Config{}); c.timeout != defaultRequestTimeout {
		t.Fatalf("default timeout = %v, want %v", c.timeout, defaultRequestTimeout)
	}
	if c := NewClient(Config{Timeout: 5 * time.Second}); c.timeout != 5*time.Second {
		t.Fatalf("timeout = %v, want 5s", c.timeout)
	}
}

func TestOutcomeForStatus(t *testing.T) {
	tests := []struct {
		code int
		want Outcome
	}{
		{200, OutcomeSuccess},
		{299, OutcomeSuccess},
		{300, OutcomeTerminal},
		{302, OutcomeTerminal},
		{400, OutcomeTerminal},
		{404, OutcomeTerminal},
		{408, OutcomeRetryable},
		{429, OutcomeRetryable},
		{500, OutcomeRetryable},
		{599, OutcomeRetryable},
	}
	for _, tc := range tests {
		if got := outcomeForStatus(tc.code); got != tc.want {
			t.Fatalf("outcomeForStatus(%d) = %v, want %v", tc.code, got, tc.want)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	tests := []struct {
		name   string
		header string
		want   time.Duration
	}{
		{"empty", "", 0},
		{"garbage", "soon", 0},
		{"zero clamps to 1s", "0", time.Second},
		{"negative clamps to 1s", "-5", time.Second},
		{"seconds", "45", 45 * time.Second},
		{"over an hour clamps", "99999", time.Hour},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseRetryAfter(tc.header); got != tc.want {
				t.Fatalf("parseRetryAfter(%q) = %v, want %v", tc.header, got, tc.want)
			}
		})
	}

	// HTTP-date form: a near-future date yields a positive, bounded delay.
	future := time.Now().Add(30 * time.Second).UTC().Format(http.TimeFormat)
	got := parseRetryAfter(future)
	if got <= 0 || got > time.Hour {
		t.Fatalf("parseRetryAfter(date) = %v, want within (0, 1h]", got)
	}
}
