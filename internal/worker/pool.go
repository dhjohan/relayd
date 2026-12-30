// Package worker runs the delivery loop: claim fair batches of due
// deliveries, sign and send each one, record the attempt, and drive the
// delivery's state transition. A lease reaper reclaims deliveries from
// workers that died mid-send, so the queue is at-least-once end to end.
package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/crypto"
	"github.com/dhjohan/relayd/internal/sender"
	"github.com/dhjohan/relayd/internal/store"
)

const (
	// DefaultConcurrency bounds concurrent sends per replica.
	DefaultConcurrency = 64
	// DefaultClaimBatch is the per-poll claim size (matches the store default).
	DefaultClaimBatch = 50
	// DefaultPollInterval is the idle delay between claims.
	DefaultPollInterval = 100 * time.Millisecond
	// DefaultShutdownTimeout bounds how long in-flight sends may finish after
	// the shutdown signal. Must stay above the sender's per-request timeout
	// (10s) so graceful shutdown never abandons a request that would have
	// completed.
	DefaultShutdownTimeout = 15 * time.Second

	// releaseTimeout bounds the shutdown-time release of unstarted claimed
	// rows. It runs on a context detached from the shutdown signal: the run
	// context is already cancelled at that point.
	releaseTimeout = 5 * time.Second
)

// Config configures one Pool.
type Config struct {
	// WorkerID is this replica's identity in deliveries.locked_by. Required;
	// DefaultWorkerID generates a process-unique value.
	WorkerID string
	// Concurrency is the maximum number of concurrent sends.
	Concurrency int
	// ClaimBatch is the per-poll claim size.
	ClaimBatch int
	// PollInterval is the idle delay between claims. A full batch re-polls
	// immediately.
	PollInterval time.Duration
	// RetryDelay is the fixed delay a failed delivery waits before its next
	// attempt (Phase-4 semantics; backoff lands in a later step).
	RetryDelay time.Duration
	// ShutdownTimeout bounds the graceful drain of in-flight sends.
	ShutdownTimeout time.Duration
	// ReaperInterval is how often the lease reaper runs.
	ReaperInterval time.Duration
}

// Deps wires the pool to its collaborators.
type Deps struct {
	Claims    *store.ClaimStore
	Outcomes  *store.OutcomeStore
	Events    *store.EventStore
	Endpoints *store.EndpointStore
	Sender    *sender.Client
	Logger    *slog.Logger
	// Clock is optional; RealClock is used when nil.
	Clock clock.Clock
}

// Pool claims and delivers webhook deliveries. Run is the lifecycle owner;
// a Pool value is safe to build once and Run once.
type Pool struct {
	claims    *store.ClaimStore
	outcomes  *store.OutcomeStore
	events    *store.EventStore
	endpoints *store.EndpointStore
	sender    *sender.Client
	reaper    *Reaper
	cfg       Config
	log       *slog.Logger
	clock     clock.Clock
}

// NewPool validates the configuration and collaborators and returns a Pool.
func NewPool(cfg Config, deps Deps) (*Pool, error) {
	switch {
	case deps.Claims == nil:
		return nil, fmt.Errorf("worker: claim store is required")
	case deps.Outcomes == nil:
		return nil, fmt.Errorf("worker: outcome store is required")
	case deps.Events == nil:
		return nil, fmt.Errorf("worker: event store is required")
	case deps.Endpoints == nil:
		return nil, fmt.Errorf("worker: endpoint store is required")
	case deps.Sender == nil:
		return nil, fmt.Errorf("worker: sender is required")
	}
	if cfg.WorkerID == "" {
		return nil, fmt.Errorf("worker: worker id is required")
	}
	log := deps.Logger
	if log == nil {
		log = slog.Default()
	}
	clk := deps.Clock
	if clk == nil {
		clk = clock.RealClock{}
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = DefaultConcurrency
	}
	if cfg.ClaimBatch <= 0 {
		cfg.ClaimBatch = DefaultClaimBatch
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = store.DefaultRetryDelay
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	if cfg.ReaperInterval <= 0 {
		cfg.ReaperInterval = DefaultReaperInterval
	}
	return &Pool{
		claims:    deps.Claims,
		outcomes:  deps.Outcomes,
		events:    deps.Events,
		endpoints: deps.Endpoints,
		sender:    deps.Sender,
		reaper:    NewReaper(deps.Outcomes, cfg.ReaperInterval, log),
		cfg:       cfg,
		log:       log,
		clock:     clk,
	}, nil
}

// DefaultWorkerID returns a process-unique identity for deliveries.locked_by:
// hostname-pid-random, so two replicas — or restarts of one — never share a
// lease identity.
func DefaultWorkerID() (string, error) {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "relayd"
	}
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("worker: generate worker id: %w", err)
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(buf[:])), nil
}

// Run claims and delivers until ctx is done, then drains gracefully:
//
//  1. stop claiming,
//  2. wait up to Config.ShutdownTimeout for in-flight sends to finish and
//     commit their state (sends run on a context detached from the shutdown
//     signal, so SIGTERM does not kill a request that would have completed),
//  3. release claimed-but-unstarted rows back to pending immediately.
//
// Rows abandoned by the shutdown timeout keep their lease; the reaper
// reclaims them once it expires. Run returns nil after a graceful stop.
func (p *Pool) Run(ctx context.Context) error {
	cfg := p.cfg
	p.log.Info("worker pool starting",
		"worker_id", cfg.WorkerID,
		"concurrency", cfg.Concurrency,
		"claim_batch", cfg.ClaimBatch,
		"poll_interval", cfg.PollInterval.String(),
	)

	reaperDone := make(chan struct{})
	go func() {
		defer close(reaperDone)
		p.reaper.Run(ctx)
	}()

	work := make(chan store.ClaimedDelivery, cfg.Concurrency)

	var sends sync.WaitGroup
	var mu sync.Mutex
	var unstarted []string
	addUnstarted := func(ids []string) {
		if len(ids) == 0 {
			return
		}
		mu.Lock()
		unstarted = append(unstarted, ids...)
		mu.Unlock()
	}

	for range cfg.Concurrency {
		sends.Add(1)
		go func() {
			defer sends.Done()
			for d := range work {
				// After the shutdown signal, queued work is unstarted:
				// release it rather than beginning a new send.
				if ctx.Err() != nil {
					addUnstarted([]string{d.ID})
					continue
				}
				p.deliver(ctx, d)
			}
		}()
	}

	poll := time.NewTicker(cfg.PollInterval)
	defer poll.Stop()

claim:
	for {
		if ctx.Err() != nil {
			break claim
		}
		batch, err := p.claims.Claim(ctx, cfg.WorkerID, cfg.ClaimBatch)
		if err != nil {
			if ctx.Err() != nil {
				break claim
			}
			p.log.Error("claim deliveries", "err", err)
		} else {
			var leftover []string
			for _, d := range batch {
				if ctx.Err() != nil {
					leftover = append(leftover, d.ID)
					continue
				}
				select {
				case work <- d:
				case <-ctx.Done():
					leftover = append(leftover, d.ID)
				}
			}
			addUnstarted(leftover)

			// A full batch means there is likely more due work: poll
			// again immediately instead of waiting out the idle tick.
			if len(batch) == cfg.ClaimBatch {
				continue
			}
		}

		select {
		case <-ctx.Done():
			break claim
		case <-poll.C:
		}
	}

	// Stop claiming: close the work channel so the senders drain it. Queued
	// deliveries are collected as unstarted by the senders above.
	close(work)

	done := make(chan struct{})
	go func() {
		sends.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(cfg.ShutdownTimeout):
		p.log.Warn("shutdown timeout: in-flight sends abandoned; their leases expire and the reaper reclaims them",
			"timeout", cfg.ShutdownTimeout.String())
	}

	mu.Lock()
	ids := unstarted
	unstarted = nil
	mu.Unlock()
	if len(ids) > 0 {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		n, err := p.outcomes.Release(releaseCtx, ids, cfg.WorkerID)
		cancel()
		if err != nil {
			p.log.Error("release unstarted deliveries", "count", len(ids), "err", err)
		} else {
			p.log.Info("released unstarted deliveries", "count", n)
		}
	}

	<-reaperDone
	p.log.Info("worker pool stopped", "worker_id", cfg.WorkerID)
	return nil
}

// deliver executes one claimed delivery: fetch the payload, decrypt the
// endpoint's signing secrets, sign the Standard Webhooks headers, send, and
// record the attempt plus the state transition. Every step runs on a context
// detached from the shutdown signal so graceful shutdown lets in-flight
// deliveries finish; the sender still applies its own per-request deadline.
func (p *Pool) deliver(ctx context.Context, d store.ClaimedDelivery) {
	sendCtx := context.WithoutCancel(ctx)
	started := p.clock.Now()

	event, err := p.events.Get(sendCtx, d.TenantID, d.EventID)
	if err != nil {
		p.failBeforeSend(sendCtx, d, "payload_unavailable", started, err)
		return
	}

	secrets, err := p.endpoints.OpenDeliverySecrets(d.EndpointID, d.SecretEnc, d.PrevSecretEnc, d.PrevSecretExpiresAt)
	if err != nil {
		p.failBeforeSend(sendCtx, d, "secret_unavailable", started, err)
		return
	}

	header, err := signHeaders(d, secrets, event.Payload, p.clock.Now())
	if err != nil {
		p.failBeforeSend(sendCtx, d, "sign_error", started, err)
		return
	}

	res := p.sender.Send(sendCtx, sender.Request{
		URL:    d.EndpointURL,
		Header: header,
		Body:   event.Payload,
	})
	latency := int(p.clock.Now().Sub(started).Milliseconds())

	attempt := store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   p.cfg.WorkerID,
		AttemptNum: d.AttemptCount,
		Snippet:    res.Snippet,
		LatencyMS:  latency,
	}
	if res.StatusCode != 0 {
		status := res.StatusCode
		attempt.HTTPStatus = &status
	}
	if res.Err != nil {
		// A transport-level failure: no response (or an unusable one). The
		// static code keeps the audit row readable without echoing error
		// strings that may embed addresses.
		attempt.ErrorCode = "network_error"
	}

	switch res.Outcome {
	case sender.OutcomeSuccess:
		if err := p.outcomes.Complete(sendCtx, attempt); err != nil {
			p.logOutcomeError(d, "complete", err)
			return
		}
		p.log.Info("delivered",
			"delivery_id", d.ID,
			"attempt", d.AttemptCount,
			"status_code", res.StatusCode,
			"latency_ms", latency,
		)
	default:
		status, err := p.outcomes.Reschedule(sendCtx, attempt, p.cfg.RetryDelay)
		if err != nil {
			p.logOutcomeError(d, "reschedule", err)
			return
		}
		// Phase-4 retry semantics: every non-2xx outcome reschedules with a
		// fixed delay. Distinguishing terminal outcomes, backoff with
		// jitter and Retry-After, and circuit-breaker updates land in the
		// next steps.
		p.log.Info("delivery not delivered",
			"delivery_id", d.ID,
			"attempt", d.AttemptCount,
			"outcome", int(res.Outcome),
			"status_code", res.StatusCode,
			"next_status", status,
			"retry_delay", p.cfg.RetryDelay.String(),
		)
	}
}

// failBeforeSend records a pre-send failure (payload, secret, or signing) as
// a rescheduled attempt: the claim reserved an attempt number, so the audit
// trail must account for it even though nothing hit the wire.
func (p *Pool) failBeforeSend(ctx context.Context, d store.ClaimedDelivery, code string, started time.Time, cause error) {
	p.log.Error("delivery attempt failed before send",
		"delivery_id", d.ID,
		"code", code,
		"err", cause,
	)
	latency := int(p.clock.Now().Sub(started).Milliseconds())
	_, err := p.outcomes.Reschedule(ctx, store.AttemptResult{
		DeliveryID: d.ID,
		WorkerID:   p.cfg.WorkerID,
		AttemptNum: d.AttemptCount,
		ErrorCode:  code,
		LatencyMS:  latency,
	}, p.cfg.RetryDelay)
	if err != nil {
		p.logOutcomeError(d, "reschedule", err)
	}
}

// logOutcomeError reports a failed state transition. The most common cause is
// a lost lease: the send happened, but another worker now owns the row. The
// attempt row is still recorded by the store, and the reaper covers anything
// left behind — so this is logged, never retried here.
func (p *Pool) logOutcomeError(d store.ClaimedDelivery, op string, err error) {
	if errors.Is(err, store.ErrLeaseLost) {
		p.log.Warn("delivery lease lost; outcome not applied",
			"delivery_id", d.ID,
			"op", op,
		)
		return
	}
	p.log.Error("record delivery outcome",
		"delivery_id", d.ID,
		"op", op,
		"err", err,
	)
}

// signHeaders builds the Standard Webhooks headers for one delivery attempt:
// the stable webhook-id, the attempt's unix-second timestamp, and the v1
// signature over the exact payload bytes that go on the wire. During a
// rotation grace window the previous secret's signature is appended so the
// receiver can adopt the new secret without downtime.
func signHeaders(d store.ClaimedDelivery, secrets store.EndpointSecrets, payload []byte, now time.Time) (http.Header, error) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set(crypto.HeaderID, d.WebhookID)
	h.Set(crypto.HeaderTimestamp, strconv.FormatInt(now.Unix(), 10))

	current, err := crypto.NewSigner(secrets.Current)
	if err != nil {
		return nil, fmt.Errorf("parse current secret: %w", err)
	}
	sig, err := current.Signature(d.WebhookID, now, payload)
	if err != nil {
		return nil, err
	}
	tokens := []string{sig}
	if secrets.HasPrevious {
		previous, err := crypto.NewSigner(secrets.Previous)
		if err != nil {
			return nil, fmt.Errorf("parse previous secret: %w", err)
		}
		prevSig, err := previous.Signature(d.WebhookID, now, payload)
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, prevSig)
	}
	h.Set(crypto.HeaderSignature, crypto.SignatureHeader(tokens...))
	return h, nil
}
