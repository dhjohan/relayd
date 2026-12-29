package api

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	// ErrNotFound maps to HTTP 404.
	ErrNotFound = errors.New("api: not found")
	// ErrInvalidInput maps to HTTP 400.
	ErrInvalidInput = errors.New("api: invalid input")
	// ErrIdempotencyConflict maps to HTTP 409.
	ErrIdempotencyConflict = errors.New("api: idempotency key conflict")
)

// Tenant is the authenticated tenant returned by TenantAuthenticator.
type Tenant struct {
	ID         string
	Name       string
	APIKeyHash string
}

// Endpoint is the safe public representation of an endpoint (no secret bytes).
type Endpoint struct {
	ID                  string     `json:"id"`
	TenantID            string     `json:"tenant_id"`
	URL                 string     `json:"url"`
	EventTypes          []string   `json:"event_types"`
	MaxConcurrency      int        `json:"max_concurrency"`
	Enabled             bool       `json:"enabled"`
	CircuitState        string     `json:"circuit_state"`
	CircuitOpenUntil    *time.Time `json:"circuit_open_until,omitempty"`
	HalfOpenUntil       *time.Time `json:"half_open_until,omitempty"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	PrevSecretExpiresAt *time.Time `json:"prev_secret_expires_at,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
}

// EndpointWithSecret is returned only on endpoint creation and secret rotation.
type EndpointWithSecret struct {
	Endpoint
	Secret string `json:"secret"`
}

// EndpointCursor identifies the pagination position for GET /v1/endpoints.
type EndpointCursor struct {
	CreatedAt time.Time
	ID        string
}

// EndpointListResponse is the response envelope for GET /v1/endpoints.
type EndpointListResponse struct {
	Items      []Endpoint `json:"items"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

// CreateEndpointRequest is the body for POST /v1/endpoints.
type CreateEndpointRequest struct {
	URL            string   `json:"url"`
	EventTypes     []string `json:"event_types"`
	MaxConcurrency *int     `json:"max_concurrency"`
	Enabled        *bool    `json:"enabled"`
}

// UpdateEndpointRequest is the body for PATCH /v1/endpoints/{id}.
type UpdateEndpointRequest struct {
	URL            *string   `json:"url"`
	EventTypes     *[]string `json:"event_types"`
	MaxConcurrency *int      `json:"max_concurrency"`
	Enabled        *bool     `json:"enabled"`
}

// RotateSecretRequest is the optional body for POST /v1/endpoints/{id}/rotate-secret.
type RotateSecretRequest struct {
	GracePeriodSeconds *int `json:"grace_period_seconds"`
}

// IngestEventRequest is the body for POST /v1/events.
type IngestEventRequest struct {
	EventType string          `json:"event_type"`
	Payload   json.RawMessage `json:"payload"`
}

// EventResponse is returned on POST /v1/events (202 new, 200 idempotent replay).
type EventResponse struct {
	ID             string    `json:"id"`
	EventType      string    `json:"event_type"`
	IdempotencyKey string    `json:"idempotency_key"`
	CreatedAt      time.Time `json:"created_at"`
}

// EventDetail is GET /v1/events/{id}: the ingest response plus the stored
// payload. The payload is sensitive customer data and must never be logged.
type EventDetail struct {
	EventResponse
	Payload json.RawMessage `json:"payload"`
}

// EventListResponse is the response envelope for GET /v1/events.
type EventListResponse struct {
	Items      []EventResponse `json:"items"`
	NextCursor string          `json:"next_cursor,omitempty"`
}

// Delivery is the public view of a deliveries row (queue-state lease
// columns are internal to the worker and never exposed).
type Delivery struct {
	ID             string     `json:"id"`
	TenantID       string     `json:"tenant_id"`
	EventID        string     `json:"event_id"`
	EndpointID     string     `json:"endpoint_id"`
	WebhookID      string     `json:"webhook_id"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attempt_count"`
	MaxAttempts    int        `json:"max_attempts"`
	NextAttemptAt  time.Time  `json:"next_attempt_at"`
	IsRetry        bool       `json:"is_retry"`
	LastHTTPStatus *int       `json:"last_http_status,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
}

// DeliveryAttempt is one immutable audit row from delivery_attempts.
type DeliveryAttempt struct {
	ID              string    `json:"id"`
	DeliveryID      string    `json:"delivery_id"`
	AttemptNum      int       `json:"attempt_num"`
	HTTPStatus      *int      `json:"http_status,omitempty"`
	ErrorCode       string    `json:"error_code"`
	ResponseSnippet string    `json:"response_snippet"`
	LatencyMS       *int      `json:"latency_ms,omitempty"`
	AttemptedAt     time.Time `json:"attempted_at"`
}

// DeliveryListResponse is the response envelope for GET /v1/deliveries and
// GET /v1/events/{id}/deliveries.
type DeliveryListResponse struct {
	Items      []Delivery `json:"items"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

// TenantAuthenticator resolves a tenant by lowercase SHA-256 hex API key hash.
type TenantAuthenticator interface {
	GetTenantByAPIKeyHash(ctx context.Context, keyHash string) (Tenant, error)
}

// EndpointStore abstracts endpoint persistence for HTTP handlers.
type EndpointStore interface {
	CreateEndpoint(ctx context.Context, tenantID string, req CreateEndpointRequest) (Endpoint, string, error)
	GetEndpoint(ctx context.Context, tenantID, endpointID string) (Endpoint, error)
	ListEndpoints(ctx context.Context, tenantID string, limit int, cursor *EndpointCursor) ([]Endpoint, *EndpointCursor, error)
	UpdateEndpoint(ctx context.Context, tenantID, endpointID string, req UpdateEndpointRequest) (Endpoint, error)
	DeleteEndpoint(ctx context.Context, tenantID, endpointID string) error
	RotateEndpointSecret(ctx context.Context, tenantID, endpointID string, grace time.Duration) (Endpoint, string, error)
}

// EventStore abstracts event ingest and event reads for HTTP handlers.
type EventStore interface {
	IngestEvent(ctx context.Context, tenantID, eventType, idempotencyKey string, payload json.RawMessage, payloadHash string) (EventResponse, bool, error)
	GetEvent(ctx context.Context, tenantID, eventID string) (EventDetail, error)
	ListEvents(ctx context.Context, tenantID string, limit int, cursor *EndpointCursor) ([]EventResponse, *EndpointCursor, error)
}

// DeliveryStore abstracts tenant-scoped delivery and attempt reads. It never
// writes: queue-state transitions belong to the worker's SQL.
type DeliveryStore interface {
	ListDeliveries(ctx context.Context, tenantID string, limit int, cursor *EndpointCursor) ([]Delivery, *EndpointCursor, error)
	ListEventDeliveries(ctx context.Context, tenantID, eventID string, limit int, cursor *EndpointCursor) ([]Delivery, *EndpointCursor, error)
	ListDeliveryAttempts(ctx context.Context, tenantID, deliveryID string) ([]DeliveryAttempt, error)
}

// Deps bundles the dependencies required by control-plane routes.
type Deps struct {
	Tenants    TenantAuthenticator
	Endpoints  EndpointStore
	Events     EventStore
	Deliveries DeliveryStore
}
