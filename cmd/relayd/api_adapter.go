package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/dhjohan/relayd/internal/api"
	"github.com/dhjohan/relayd/internal/store"
)

type apiAdapter struct {
	tenants    *store.TenantStore
	endpoints  *store.EndpointStore
	events     *store.EventStore
	deliveries *store.DeliveryStore
}

func (a *apiAdapter) deps() api.Deps {
	return api.Deps{
		Tenants:    a,
		Endpoints:  a,
		Events:     a,
		Deliveries: a,
	}
}

func (a *apiAdapter) GetTenantByAPIKeyHash(ctx context.Context, keyHash string) (api.Tenant, error) {
	t, err := a.tenants.GetByAPIKeyHash(ctx, keyHash)
	if err != nil {
		return api.Tenant{}, mapStoreErr(err)
	}
	return api.Tenant{
		ID:         t.ID,
		Name:       t.Name,
		APIKeyHash: t.APIKeyHash,
	}, nil
}

func (a *apiAdapter) CreateEndpoint(ctx context.Context, tenantID string, req api.CreateEndpointRequest) (api.Endpoint, string, error) {
	ep, secret, err := a.endpoints.Create(ctx, tenantID, store.CreateEndpointInput{
		URL:            req.URL,
		EventTypes:     req.EventTypes,
		MaxConcurrency: req.MaxConcurrency,
		Enabled:        req.Enabled,
	})
	if err != nil {
		return api.Endpoint{}, "", mapStoreErr(err)
	}
	return toAPIEndpoint(ep), secret, nil
}

func (a *apiAdapter) GetEndpoint(ctx context.Context, tenantID, endpointID string) (api.Endpoint, error) {
	ep, err := a.endpoints.Get(ctx, tenantID, endpointID)
	if err != nil {
		return api.Endpoint{}, mapStoreErr(err)
	}
	return toAPIEndpoint(ep), nil
}

func (a *apiAdapter) ListEndpoints(ctx context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.Endpoint, *api.EndpointCursor, error) {
	rows, next, err := a.endpoints.List(ctx, tenantID, limit, toStoreCursor(cursor))
	if err != nil {
		return nil, nil, mapStoreErr(err)
	}
	items := make([]api.Endpoint, 0, len(rows))
	for _, r := range rows {
		items = append(items, toAPIEndpoint(r))
	}
	return items, toAPICursor(next), nil
}

func (a *apiAdapter) UpdateEndpoint(ctx context.Context, tenantID, endpointID string, req api.UpdateEndpointRequest) (api.Endpoint, error) {
	ep, err := a.endpoints.Update(ctx, tenantID, endpointID, store.UpdateEndpointInput{
		URL:            req.URL,
		EventTypes:     req.EventTypes,
		MaxConcurrency: req.MaxConcurrency,
		Enabled:        req.Enabled,
	})
	if err != nil {
		return api.Endpoint{}, mapStoreErr(err)
	}
	return toAPIEndpoint(ep), nil
}

func (a *apiAdapter) DeleteEndpoint(ctx context.Context, tenantID, endpointID string) error {
	return mapStoreErr(a.endpoints.Delete(ctx, tenantID, endpointID))
}

func (a *apiAdapter) RotateEndpointSecret(ctx context.Context, tenantID, endpointID string, grace time.Duration) (api.Endpoint, string, error) {
	ep, secret, err := a.endpoints.RotateSecret(ctx, tenantID, endpointID, grace)
	if err != nil {
		return api.Endpoint{}, "", mapStoreErr(err)
	}
	return toAPIEndpoint(ep), secret, nil
}

func (a *apiAdapter) IngestEvent(ctx context.Context, tenantID, eventType, idempotencyKey string, payload json.RawMessage, payloadHash string) (api.EventResponse, bool, error) {
	ev, created, err := a.events.Ingest(ctx, tenantID, eventType, idempotencyKey, payload, payloadHash)
	if err != nil {
		return api.EventResponse{}, false, mapStoreErr(err)
	}
	return api.EventResponse{
		ID:             ev.ID,
		EventType:      ev.EventType,
		IdempotencyKey: ev.IdempotencyKey,
		CreatedAt:      ev.CreatedAt,
	}, created, nil
}

func (a *apiAdapter) GetEvent(ctx context.Context, tenantID, eventID string) (api.EventDetail, error) {
	ev, err := a.events.Get(ctx, tenantID, eventID)
	if err != nil {
		return api.EventDetail{}, mapStoreErr(err)
	}
	return api.EventDetail{
		EventResponse: api.EventResponse{
			ID:             ev.ID,
			EventType:      ev.EventType,
			IdempotencyKey: ev.IdempotencyKey,
			CreatedAt:      ev.CreatedAt,
		},
		Payload: ev.Payload,
	}, nil
}

func (a *apiAdapter) ListEvents(ctx context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.EventResponse, *api.EndpointCursor, error) {
	sc := toStoreCursor(cursor)
	rows, next, err := a.events.List(ctx, tenantID, limit, sc)
	if err != nil {
		return nil, nil, mapStoreErr(err)
	}
	items := make([]api.EventResponse, 0, len(rows))
	for _, r := range rows {
		items = append(items, api.EventResponse{
			ID:             r.ID,
			EventType:      r.EventType,
			IdempotencyKey: r.IdempotencyKey,
			CreatedAt:      r.CreatedAt,
		})
	}
	return items, toAPICursor(next), nil
}

func (a *apiAdapter) ListDeliveries(ctx context.Context, tenantID string, limit int, cursor *api.EndpointCursor) ([]api.Delivery, *api.EndpointCursor, error) {
	sc := toStoreCursor(cursor)
	rows, next, err := a.deliveries.List(ctx, tenantID, limit, sc)
	if err != nil {
		return nil, nil, mapStoreErr(err)
	}
	return toAPIDeliveries(rows), toAPICursor(next), nil
}

func (a *apiAdapter) ListEventDeliveries(ctx context.Context, tenantID, eventID string, limit int, cursor *api.EndpointCursor) ([]api.Delivery, *api.EndpointCursor, error) {
	sc := toStoreCursor(cursor)
	rows, next, err := a.deliveries.ListByEvent(ctx, tenantID, eventID, limit, sc)
	if err != nil {
		return nil, nil, mapStoreErr(err)
	}
	return toAPIDeliveries(rows), toAPICursor(next), nil
}

func (a *apiAdapter) ListDeliveryAttempts(ctx context.Context, tenantID, deliveryID string) ([]api.DeliveryAttempt, error) {
	rows, err := a.deliveries.ListAttempts(ctx, tenantID, deliveryID)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	out := make([]api.DeliveryAttempt, 0, len(rows))
	for _, r := range rows {
		out = append(out, api.DeliveryAttempt{
			ID:              r.ID,
			DeliveryID:      r.DeliveryID,
			AttemptNum:      r.AttemptNum,
			HTTPStatus:      r.HTTPStatus,
			ErrorCode:       r.ErrorCode,
			ResponseSnippet: r.ResponseSnippet,
			LatencyMS:       r.LatencyMS,
			AttemptedAt:     r.AttemptedAt,
		})
	}
	return out, nil
}

func toStoreCursor(c *api.EndpointCursor) *store.EndpointCursor {
	if c == nil {
		return nil
	}
	return &store.EndpointCursor{CreatedAt: c.CreatedAt, ID: c.ID}
}

func toAPICursor(c *store.EndpointCursor) *api.EndpointCursor {
	if c == nil {
		return nil
	}
	return &api.EndpointCursor{CreatedAt: c.CreatedAt, ID: c.ID}
}

func toAPIDeliveries(rows []store.Delivery) []api.Delivery {
	out := make([]api.Delivery, 0, len(rows))
	for _, r := range rows {
		out = append(out, api.Delivery{
			ID:             r.ID,
			TenantID:       r.TenantID,
			EventID:        r.EventID,
			EndpointID:     r.EndpointID,
			WebhookID:      r.WebhookID,
			Status:         r.Status,
			AttemptCount:   r.AttemptCount,
			MaxAttempts:    r.MaxAttempts,
			NextAttemptAt:  r.NextAttemptAt,
			IsRetry:        r.IsRetry,
			LastHTTPStatus: r.LastHTTPStatus,
			CreatedAt:      r.CreatedAt,
			DeliveredAt:    r.DeliveredAt,
		})
	}
	return out
}

func toAPIEndpoint(ep store.Endpoint) api.Endpoint {
	return api.Endpoint{
		ID:                  ep.ID,
		TenantID:            ep.TenantID,
		URL:                 ep.URL,
		EventTypes:          ep.EventTypes,
		MaxConcurrency:      ep.MaxConcurrency,
		Enabled:             ep.Enabled,
		CircuitState:        ep.CircuitState,
		CircuitOpenUntil:    ep.CircuitOpenUntil,
		HalfOpenUntil:       ep.HalfOpenUntil,
		ConsecutiveFailures: ep.ConsecutiveFailures,
		PrevSecretExpiresAt: ep.PrevSecretExpiresAt,
		CreatedAt:           ep.CreatedAt,
	}
}

func mapStoreErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotFound):
		return api.ErrNotFound
	case errors.Is(err, store.ErrInvalidInput):
		return api.ErrInvalidInput
	case errors.Is(err, store.ErrIdempotencyConflict):
		return api.ErrIdempotencyConflict
	default:
		return err
	}
}
