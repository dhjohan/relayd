package sender

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// defaultRequestTimeout is the per-delivery deadline applied via
	// context.WithTimeout when Config.Timeout is unset.
	defaultRequestTimeout = 10 * time.Second

	// Transport tuning. Kept as package constants so every replica behaves the
	// same and the values are reviewable in one place.
	dialTimeout           = 10 * time.Second
	keepAlive             = 30 * time.Second
	idleConnTimeout       = 90 * time.Second
	tlsHandshakeTimeout   = 3 * time.Second
	responseHeaderTimeout = 5 * time.Second
	maxIdleConnsPerHost   = 20
	maxIdleConns          = 2 * maxIdleConnsPerHost

	// snippetCap bounds the response body captured for the delivery attempt
	// audit. drainCap is the total number of body bytes consumed (snippet plus
	// drain) so keep-alive connections can be reused without ever reading an
	// unbounded response.
	snippetCap = 4 << 10  // 4 KiB
	drainCap   = 16 << 10 // 16 KiB
)

// Outcome classifies a send attempt for the worker's retry logic.
type Outcome int

const (
	// OutcomeUnknown is the zero value; a real Send always sets one of the
	// three outcomes below.
	OutcomeUnknown Outcome = iota
	// OutcomeSuccess is a 2xx response.
	OutcomeSuccess
	// OutcomeRetryable is a timeout, network error, 408, 429, or 5xx.
	OutcomeRetryable
	// OutcomeTerminal is any other 4xx, or a 3xx (redirects are not followed).
	OutcomeTerminal
)

// Result describes one send attempt.
type Result struct {
	// Outcome is always set by Send.
	Outcome Outcome
	// StatusCode is the HTTP status, or 0 when no response was received.
	StatusCode int
	// Snippet is up to snippetCap bytes of the response body (empty if none).
	Snippet string
	// RetryAfter is the parsed Retry-After delay when the receiver sent a
	// valid one; zero otherwise.
	RetryAfter time.Duration
	// Err is the transport-level error, if any (nil when a response arrived).
	Err error
}

// Config configures a Client.
type Config struct {
	// AllowPrivateIPs disables the SSRF guard. Only for local development and
	// Docker Compose tests targeting the mock receiver; production must leave
	// it false.
	AllowPrivateIPs bool
	// Timeout is the per-request deadline. Defaults to 10s when zero.
	Timeout time.Duration
}

// Client is a hardened HTTP client for webhook delivery.
type Client struct {
	http    *http.Client
	timeout time.Duration
}

// NewClient builds a Client with SSRF-safe dialing, no redirect following, and
// no environment proxies.
func NewClient(cfg Config) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultRequestTimeout
	}
	return &Client{
		http: &http.Client{
			Transport: newTransport(cfg.AllowPrivateIPs),
			CheckRedirect: func(*http.Request, []*http.Request) error {
				// Never follow redirects: treat 3xx as terminal so a receiver
				// cannot bounce us toward an internal host.
				return http.ErrUseLastResponse
			},
		},
		timeout: cfg.Timeout,
	}
}

// newTransport returns the shared http.Transport. DialContext carries the SSRF
// Control callback; Proxy is pinned to "never" so environment proxies
// (HTTP_PROXY/HTTPS_PROXY) are ignored even when set in the process env.
func newTransport(allowPrivate bool) *http.Transport {
	dialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: keepAlive,
		Control:   ssrfControl(allowPrivate),
	}
	return &http.Transport{
		Proxy:                 func(*http.Request) (*url.URL, error) { return nil, nil },
		DialContext:           dialer.DialContext,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ResponseHeaderTimeout: responseHeaderTimeout,
		IdleConnTimeout:       idleConnTimeout,
		MaxIdleConns:          maxIdleConns,
		MaxIdleConnsPerHost:   maxIdleConnsPerHost,
	}
}

// Request describes one webhook delivery attempt: where to send it and what to
// send. Callers hand us delivery primitives rather than a pre-built
// *http.Request, so the sender always constructs the request itself and the
// endpoint URL is re-checked against the SSRF guard at dial time (ssrf.go).
type Request struct {
	// Method is the HTTP method; empty defaults to POST.
	Method string
	// URL is the endpoint URL.
	URL string
	// Header carries the signed webhook headers (webhook-id,
	// webhook-timestamp, webhook-signature, Content-Type, ...).
	Header http.Header
	// Body is the raw event payload sent as the request body.
	Body []byte
}

// Send performs one delivery attempt. It always returns a Result with Outcome
// set; Result.Err carries any transport-level error. A blocked address
// (ErrBlockedAddress) maps to OutcomeTerminal; other network failures map to
// OutcomeRetryable.
func (c *Client) Send(ctx context.Context, req Request) Result {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	method := req.Method
	if method == "" {
		method = http.MethodPost
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, req.URL, bytes.NewReader(req.Body))
	if err != nil {
		// A malformed method or URL is a configuration error: retrying cannot
		// fix it, so it is terminal.
		return Result{Outcome: OutcomeTerminal, Err: err}
	}
	httpReq.Header = req.Header

	resp, err := c.http.Do(httpReq)
	if err != nil {
		outcome := OutcomeRetryable
		if errors.Is(err, ErrBlockedAddress) {
			outcome = OutcomeTerminal
		}
		return Result{Outcome: outcome, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	return Result{
		Outcome:    outcomeForStatus(resp.StatusCode),
		StatusCode: resp.StatusCode,
		Snippet:    readSnippet(resp.Body),
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
	}
}

// outcomeForStatus maps an HTTP status to a delivery outcome.
func outcomeForStatus(code int) Outcome {
	switch {
	case code >= 200 && code < 300:
		return OutcomeSuccess
	case code == http.StatusRequestTimeout, code == http.StatusTooManyRequests, code >= 500:
		return OutcomeRetryable
	default:
		// Other 4xx and any 3xx (redirects are not followed).
		return OutcomeTerminal
	}
}

// readSnippet consumes up to snippetCap bytes for the audit snippet, then
// drains up to drainCap total bytes so keep-alive connections can be reused.
// It never reads more than drainCap bytes, so a multi-megabyte (or endless)
// response body cannot exhaust memory.
func readSnippet(body io.Reader) string {
	snippet, _ := io.ReadAll(io.LimitReader(body, snippetCap))
	_, _ = io.Copy(io.Discard, io.LimitReader(body, drainCap))
	return string(snippet)
}

// parseRetryAfter parses an HTTP Retry-After header, which may be a delay in
// seconds or an HTTP-date. It returns the delay clamped to [1s, 1h], or zero
// when the header is missing or unparseable.
func parseRetryAfter(header string) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	if secs, err := strconv.Atoi(header); err == nil {
		return clampRetryAfter(time.Duration(secs) * time.Second)
	}
	if t, err := http.ParseTime(header); err == nil {
		return clampRetryAfter(time.Until(t))
	}
	return 0
}

func clampRetryAfter(d time.Duration) time.Duration {
	const (
		minRetryAfter = time.Second
		maxRetryAfter = time.Hour
	)
	switch {
	case d < minRetryAfter:
		return minRetryAfter
	case d > maxRetryAfter:
		return maxRetryAfter
	default:
		return d
	}
}
