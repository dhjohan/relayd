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
	credentialPrefix      = "rld_"
	credentialRandomBytes = 32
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

// GenerateCredential creates a new CSPRNG tenant API key. The key is a
// 256-bit random credential, not a user-chosen password, so a fast SHA-256
// digest is appropriate for storage and constant-time equality comparisons.
func GenerateCredential() (string, error) {
	buf := make([]byte, credentialRandomBytes)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", fmt.Errorf("generate tenant credential: %w", err)
	}
	return credentialPrefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

// HashCredential returns the lowercase SHA-256 hex digest of a plaintext
// tenant credential.
func HashCredential(plaintext string) string {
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
	plaintextCredential, err := GenerateCredential()
	if err != nil {
		return Tenant{}, "", err
	}
	keyHash := HashCredential(plaintextCredential)

	var t Tenant
	err = s.pool.QueryRow(ctx, `
		INSERT INTO tenants (name, api_key_hash)
		VALUES ($1, $2)
		RETURNING id::text, name, api_key_hash, created_at
	`, trimmed, keyHash).Scan(&t.ID, &t.Name, &t.APIKeyHash, &t.CreatedAt)
	if err != nil {
		return Tenant{}, "", fmt.Errorf("insert tenant: %w", err)
	}
	return t, plaintextCredential, nil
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
