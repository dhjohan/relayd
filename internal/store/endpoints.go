package store

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dhjohan/relayd/internal/clock"
	"github.com/dhjohan/relayd/internal/crypto"
)

const (
	// DefaultMaxConcurrency matches migrations/00001_init_schema.sql.
	DefaultMaxConcurrency = 5
	// DefaultRotationGrace is how long the previous secret stays valid after rotation.
	DefaultRotationGrace = 24 * time.Hour
	// MaxEndpointURLLength matches the octet_length(url) <= 2048 DB CHECK.
	MaxEndpointURLLength = 2048
	// DefaultListLimit and MaxListLimit bound keyset-paginated endpoint queries.
	DefaultListLimit = 50
	MaxListLimit     = 100
)

// Endpoint is the public metadata view of an endpoints row. Encrypted secret
// columns are intentionally absent so they cannot leak through API responses.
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

// EndpointSecrets holds decrypted signing secrets for one endpoint.
type EndpointSecrets struct {
	Current     string
	Previous    string
	HasPrevious bool
}

// CreateEndpointInput holds validated inputs for creating an endpoint.
type CreateEndpointInput struct {
	URL            string
	EventTypes     []string
	MaxConcurrency *int
	Enabled        *bool
}

// UpdateEndpointInput holds optional partial-update fields. Nil fields are left
// unchanged; EventTypes pointing to an empty slice clears the filter to all events.
type UpdateEndpointInput struct {
	URL            *string
	EventTypes     *[]string
	MaxConcurrency *int
	Enabled        *bool
}

// EndpointCursor identifies the last seen row in (created_at, id) keyset order.
type EndpointCursor struct {
	CreatedAt time.Time
	ID        string
}

// EndpointStore manages tenant-scoped webhook endpoints and AAD-sealed secrets.
// The AAD for every secret_enc/prev_secret_enc value is []byte(endpoint.ID)
// where endpoint.ID is the canonical lowercase UUID text.
type EndpointStore struct {
	pool  *pgxpool.Pool
	env   *crypto.Envelope
	clock clock.Clock
}

// NewEndpointStore constructs an EndpointStore. env must be non-nil; if clk is
// nil, clock.RealClock{} is used.
func NewEndpointStore(pool *pgxpool.Pool, env *crypto.Envelope, clk clock.Clock) (*EndpointStore, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: database pool is required", ErrInvalidInput)
	}
	if env == nil {
		return nil, fmt.Errorf("%w: crypto envelope is required", ErrInvalidInput)
	}
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &EndpointStore{pool: pool, env: env, clock: clk}, nil
}

const endpointSelectCols = `
	id::text, tenant_id::text, url, event_types, max_concurrency, enabled,
	circuit_state, circuit_open_until, half_open_until,
	consecutive_failures, prev_secret_expires_at, created_at`

func scanEndpoint(row pgx.Row) (Endpoint, error) {
	var ep Endpoint
	err := row.Scan(
		&ep.ID, &ep.TenantID, &ep.URL, &ep.EventTypes, &ep.MaxConcurrency, &ep.Enabled,
		&ep.CircuitState, &ep.CircuitOpenUntil, &ep.HalfOpenUntil,
		&ep.ConsecutiveFailures, &ep.PrevSecretExpiresAt, &ep.CreatedAt,
	)
	if err != nil {
		return Endpoint{}, err
	}
	if ep.EventTypes == nil {
		ep.EventTypes = []string{}
	}
	return ep, nil
}

// Create generates an endpoint UUID from Postgres, seals a fresh CSPRNG secret
// using that canonical UUID as AAD, inserts the row, and returns the endpoint
// plus the one-time plaintext signing secret.
func (s *EndpointStore) Create(ctx context.Context, tenantID string, in CreateEndpointInput) (Endpoint, string, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return Endpoint{}, "", ErrNotFound
	}
	cleanURL, err := validateEndpointURL(in.URL)
	if err != nil {
		return Endpoint{}, "", err
	}
	eventTypes, err := validateEventTypes(in.EventTypes)
	if err != nil {
		return Endpoint{}, "", err
	}
	maxConc := DefaultMaxConcurrency
	if in.MaxConcurrency != nil {
		if *in.MaxConcurrency < 1 {
			return Endpoint{}, "", fmt.Errorf("%w: max_concurrency must be >= 1", ErrInvalidInput)
		}
		maxConc = *in.MaxConcurrency
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}

	plaintextSecret, err := crypto.GenerateSecret()
	if err != nil {
		return Endpoint{}, "", err
	}

	// Obtain the UUID before INSERT because secret_enc is NOT NULL and must be
	// sealed with the canonical lowercase UUID as AAD.
	var id string
	if err := s.pool.QueryRow(ctx, `SELECT gen_random_uuid()::text`).Scan(&id); err != nil {
		return Endpoint{}, "", fmt.Errorf("generate endpoint id: %w", err)
	}
	sealed, err := s.env.Seal([]byte(plaintextSecret), []byte(id))
	if err != nil {
		return Endpoint{}, "", fmt.Errorf("seal endpoint secret: %w", err)
	}

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
		INSERT INTO endpoints (id, tenant_id, url, secret_enc, event_types, max_concurrency, enabled)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING `+endpointSelectCols,
		id, tid, cleanURL, sealed, eventTypes, maxConc, enabled,
	))
	if err != nil {
		return Endpoint{}, "", fmt.Errorf("insert endpoint: %w", err)
	}
	return ep, plaintextSecret, nil
}

// Get fetches one active (non-deleted) endpoint owned by tenantID.
func (s *EndpointStore) Get(ctx context.Context, tenantID, endpointID string) (Endpoint, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return Endpoint{}, ErrNotFound
	}
	eid, ok := normalizeUUID(endpointID)
	if !ok {
		return Endpoint{}, ErrNotFound
	}

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
		SELECT `+endpointSelectCols+`
		FROM endpoints
		WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL`,
		eid, tid,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Endpoint{}, ErrNotFound
		}
		return Endpoint{}, fmt.Errorf("get endpoint: %w", err)
	}
	return ep, nil
}

// List returns active endpoints for tenantID ordered by (created_at ASC, id ASC)
// using keyset pagination (never OFFSET).
func (s *EndpointStore) List(ctx context.Context, tenantID string, limit int, cursor *EndpointCursor) ([]Endpoint, *EndpointCursor, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return nil, nil, ErrNotFound
	}
	if limit <= 0 {
		limit = DefaultListLimit
	}
	if limit > MaxListLimit {
		limit = MaxListLimit
	}
	fetch := limit + 1

	var (
		rows pgx.Rows
		err  error
	)
	if cursor == nil {
		rows, err = s.pool.Query(ctx, `
			SELECT `+endpointSelectCols+`
			FROM endpoints
			WHERE tenant_id = $1 AND deleted_at IS NULL
			ORDER BY created_at ASC, id ASC
			LIMIT $2`,
			tid, fetch,
		)
	} else {
		cid, ok := normalizeUUID(cursor.ID)
		if !ok {
			return nil, nil, fmt.Errorf("%w: invalid cursor id", ErrInvalidInput)
		}
		rows, err = s.pool.Query(ctx, `
			SELECT `+endpointSelectCols+`
			FROM endpoints
			WHERE tenant_id = $1 AND deleted_at IS NULL
			  AND (created_at, id) > ($2, $3::uuid)
			ORDER BY created_at ASC, id ASC
			LIMIT $4`,
			tid, cursor.CreatedAt.UTC(), cid, fetch,
		)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("list endpoints: %w", err)
	}
	defer rows.Close()

	out := make([]Endpoint, 0, fetch)
	for rows.Next() {
		ep, err := scanEndpoint(rows)
		if err != nil {
			return nil, nil, fmt.Errorf("scan endpoint: %w", err)
		}
		out = append(out, ep)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate endpoints: %w", err)
	}

	var next *EndpointCursor
	if len(out) > limit {
		out = out[:limit]
		last := out[limit-1]
		next = &EndpointCursor{
			CreatedAt: last.CreatedAt.UTC(),
			ID:        last.ID,
		}
	}
	return out, next, nil
}

// Update applies partial updates to an active endpoint owned by tenantID.
func (s *EndpointStore) Update(ctx context.Context, tenantID, endpointID string, in UpdateEndpointInput) (Endpoint, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return Endpoint{}, ErrNotFound
	}
	eid, ok := normalizeUUID(endpointID)
	if !ok {
		return Endpoint{}, ErrNotFound
	}

	var (
		cleanURL   *string
		eventTypes []string // nil tells Postgres COALESCE to keep existing array
	)
	if in.URL != nil {
		u, err := validateEndpointURL(*in.URL)
		if err != nil {
			return Endpoint{}, err
		}
		cleanURL = &u
	}
	if in.EventTypes != nil {
		et, err := validateEventTypes(*in.EventTypes)
		if err != nil {
			return Endpoint{}, err
		}
		eventTypes = et // non-nil (possibly empty) slice replaces existing array
	}
	if in.MaxConcurrency != nil && *in.MaxConcurrency < 1 {
		return Endpoint{}, fmt.Errorf("%w: max_concurrency must be >= 1", ErrInvalidInput)
	}

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
		UPDATE endpoints
		SET url             = COALESCE($3, url),
		    event_types     = COALESCE($4, event_types),
		    max_concurrency = COALESCE($5, max_concurrency),
		    enabled         = COALESCE($6, enabled)
		WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL
		RETURNING `+endpointSelectCols,
		eid, tid, cleanURL, eventTypes, in.MaxConcurrency, in.Enabled,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Endpoint{}, ErrNotFound
		}
		return Endpoint{}, fmt.Errorf("update endpoint: %w", err)
	}
	return ep, nil
}

// Delete soft-deletes an active endpoint owned by tenantID so historical
// deliveries retain a valid foreign-key target.
func (s *EndpointStore) Delete(ctx context.Context, tenantID, endpointID string) error {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return ErrNotFound
	}
	eid, ok := normalizeUUID(endpointID)
	if !ok {
		return ErrNotFound
	}

	tag, err := s.pool.Exec(ctx, `
		UPDATE endpoints
		SET deleted_at = $3
		WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL`,
		eid, tid, s.clock.Now().UTC(),
	)
	if err != nil {
		return fmt.Errorf("delete endpoint: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RotateSecret moves the current encrypted secret into prev_secret_enc with a
// grace expiry, seals a new CSPRNG secret with []byte(canonicalID) as AAD, and
// returns the updated endpoint plus the one-time new plaintext secret.
func (s *EndpointStore) RotateSecret(ctx context.Context, tenantID, endpointID string, grace time.Duration) (Endpoint, string, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return Endpoint{}, "", ErrNotFound
	}
	eid, ok := normalizeUUID(endpointID)
	if !ok {
		return Endpoint{}, "", ErrNotFound
	}
	if grace <= 0 {
		grace = DefaultRotationGrace
	}

	newSecret, err := crypto.GenerateSecret()
	if err != nil {
		return Endpoint{}, "", err
	}
	sealed, err := s.env.Seal([]byte(newSecret), []byte(eid))
	if err != nil {
		return Endpoint{}, "", fmt.Errorf("seal rotated endpoint secret: %w", err)
	}
	expiresAt := s.clock.Now().UTC().Add(grace)

	ep, err := scanEndpoint(s.pool.QueryRow(ctx, `
		UPDATE endpoints
		SET prev_secret_enc        = secret_enc,
		    prev_secret_expires_at = $4,
		    secret_enc             = $3
		WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL
		RETURNING `+endpointSelectCols,
		eid, tid, sealed, expiresAt,
	))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Endpoint{}, "", ErrNotFound
		}
		return Endpoint{}, "", fmt.Errorf("rotate endpoint secret: %w", err)
	}
	return ep, newSecret, nil
}

// OpenSecrets decrypts the endpoint's current secret (and previous secret if
// still inside its rotation grace window) using the canonical lowercase UUID as AAD.
func (s *EndpointStore) OpenSecrets(ctx context.Context, tenantID, endpointID string) (EndpointSecrets, error) {
	tid, ok := normalizeUUID(tenantID)
	if !ok {
		return EndpointSecrets{}, ErrNotFound
	}
	eid, ok := normalizeUUID(endpointID)
	if !ok {
		return EndpointSecrets{}, ErrNotFound
	}

	var (
		curEnc    []byte
		prevEnc   []byte
		expiresAt *time.Time
	)
	err := s.pool.QueryRow(ctx, `
		SELECT secret_enc, prev_secret_enc, prev_secret_expires_at
		FROM endpoints
		WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL`,
		eid, tid,
	).Scan(&curEnc, &prevEnc, &expiresAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return EndpointSecrets{}, ErrNotFound
		}
		return EndpointSecrets{}, fmt.Errorf("select endpoint secrets: %w", err)
	}
	return s.openSealedSecrets(eid, curEnc, prevEnc, expiresAt)
}

// OpenDeliverySecrets decrypts the secret columns a worker received with a
// claimed delivery (secret_enc, prev_secret_enc, prev_secret_expires_at), so
// signing needs no extra endpoint lookup. The AAD and rotation-grace rules are
// the same as OpenSecrets; they live here so the worker cannot drift from
// them. The secrets stay in memory for the duration of one send.
func (s *EndpointStore) OpenDeliverySecrets(endpointID string, secretEnc, prevSecretEnc []byte, prevSecretExpiresAt *time.Time) (EndpointSecrets, error) {
	eid, ok := normalizeUUID(endpointID)
	if !ok {
		return EndpointSecrets{}, fmt.Errorf("%w: endpoint id must be a uuid", ErrInvalidInput)
	}
	return s.openSealedSecrets(eid, secretEnc, prevSecretEnc, prevSecretExpiresAt)
}

// openSealedSecrets decrypts the current secret and, when one exists and is
// still inside its rotation grace window, the previous secret. aad is the
// canonical lowercase endpoint UUID the secrets were sealed with.
func (s *EndpointStore) openSealedSecrets(eid string, curEnc, prevEnc []byte, prevExpiresAt *time.Time) (EndpointSecrets, error) {
	aad := []byte(eid)
	curPlain, err := s.env.Open(curEnc, aad)
	if err != nil {
		return EndpointSecrets{}, fmt.Errorf("open current secret: %w", err)
	}
	out := EndpointSecrets{Current: string(curPlain)}

	if len(prevEnc) > 0 && prevExpiresAt != nil && prevExpiresAt.After(s.clock.Now().UTC()) {
		prevPlain, err := s.env.Open(prevEnc, aad)
		if err != nil {
			return EndpointSecrets{}, fmt.Errorf("open previous secret: %w", err)
		}
		out.Previous = string(prevPlain)
		out.HasPrevious = true
	}
	return out, nil
}

func validateEndpointURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: url must not be empty", ErrInvalidInput)
	}
	if len(trimmed) > MaxEndpointURLLength {
		return "", fmt.Errorf("%w: url exceeds %d bytes", ErrInvalidInput, MaxEndpointURLLength)
	}
	if strings.ContainsAny(trimmed, " \t\r\n") {
		return "", fmt.Errorf("%w: url must not contain whitespace", ErrInvalidInput)
	}
	// Check lowercase prefix explicitly because the DB CHECK (~ '^https?://')
	// is case-sensitive.
	if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
		return "", fmt.Errorf("%w: url scheme must be http or https", ErrInvalidInput)
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("%w: url must be a valid http(s) URL with host", ErrInvalidInput)
	}
	return trimmed, nil
}

func validateEventTypes(in []string) ([]string, error) {
	out := make([]string, 0, len(in))
	for _, et := range in {
		trimmed := strings.TrimSpace(et)
		if trimmed == "" {
			return nil, fmt.Errorf("%w: event_types entries must not be empty", ErrInvalidInput)
		}
		out = append(out, trimmed)
	}
	return out, nil
}
