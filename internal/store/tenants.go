package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	apiKeyPrefix      = "rld_"
	apiKeyRandomBytes = 32
)

// Tenant is a row from the tenants table. Plaintext API keys are never stored.
type Tenant struct {
	ID         string
	Name       string
	APIKeyHash string
	CreatedAt  time.Time
}

// TenantStore manages tenant provisioning and API key lookups.
type TenantStore struct {
	pool *pgxpool.Pool
}

// NewTenantStore builds a TenantStore backed by pool.
func NewTenantStore(pool *pgxpool.Pool) *TenantStore {
	return &TenantStore{pool: pool}
}

// GenerateAPIKey creates a new CSPRNG tenant API key.
func GenerateAPIKey() (string, error) {
	buf := make([]byte, apiKeyRandomBytes)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", fmt.Errorf("generate api key: %w", err)
	}
	return apiKeyPrefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

// HashAPIKey returns the lowercase SHA-256 hex digest of a plaintext API key.
func HashAPIKey(plaintext string) string {
	sum := sha256.Sum256([]byte(plaintext))
	return hex.EncodeToString(sum[:])
}

// Create provisions a tenant and returns both the stored record and the
// one-time plaintext API key.
func (s *TenantStore) Create(ctx context.Context, name string) (Tenant, string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return Tenant{}, "", fmt.Errorf("%w: tenant name must not be empty", ErrInvalidInput)
	}
	plaintextKey, err := GenerateAPIKey()
	if err != nil {
		return Tenant{}, "", err
	}
	keyHash := HashAPIKey(plaintextKey)

	var t Tenant
	err = s.pool.QueryRow(ctx, `
		INSERT INTO tenants (name, api_key_hash)
		VALUES ($1, $2)
		RETURNING id::text, name, api_key_hash, created_at
	`, trimmed, keyHash).Scan(&t.ID, &t.Name, &t.APIKeyHash, &t.CreatedAt)
	if err != nil {
		return Tenant{}, "", fmt.Errorf("insert tenant: %w", err)
	}
	return t, plaintextKey, nil
}

// GetByAPIKeyHash retrieves a tenant by lowercase SHA-256 hex API key hash.
func (s *TenantStore) GetByAPIKeyHash(ctx context.Context, keyHash string) (Tenant, error) {
	var t Tenant
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, name, api_key_hash, created_at
		FROM tenants
		WHERE api_key_hash = $1
	`, keyHash).Scan(&t.ID, &t.Name, &t.APIKeyHash, &t.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Tenant{}, ErrNotFound
		}
		return Tenant{}, fmt.Errorf("select tenant by api key hash: %w", err)
	}
	return t, nil
}
