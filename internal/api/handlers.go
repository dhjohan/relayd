package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	maxIdempotencyKeyBytes = 255
	maxEventTypeBytes      = 255
	maxRotationGraceSec    = 7 * 24 * 60 * 60 // 7 days
	defaultListLimit       = 50
	maxListLimit           = 100
)

type apiHandlers struct {
	endpoints  EndpointStore
	events     EventStore
	deliveries DeliveryStore
}

func (h *apiHandlers) createEndpoint(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	var req CreateEndpointRequest
	if !decodeStrictJSON(w, raw, &req, false) {
		return
	}

	ep, secret, err := h.endpoints.CreateEndpoint(r.Context(), tenantID, req)
	if err != nil {
		handleStoreError(w, "create endpoint", err)
		return
	}
	writeJSON(w, http.StatusCreated, EndpointWithSecret{
		Endpoint: ep,
		Secret:   secret,
	})
}

func (h *apiHandlers) listEndpoints(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	limit, cursor, ok := parsePagination(w, r)
	if !ok {
		return
	}

	items, next, err := h.endpoints.ListEndpoints(r.Context(), tenantID, limit, cursor)
	if err != nil {
		handleStoreError(w, "list endpoints", err)
		return
	}
	if items == nil {
		items = []Endpoint{}
	}
	resp := EndpointListResponse{Items: items}
	if next != nil {
		resp.NextCursor = encodeCursor(*next)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *apiHandlers) getEndpoint(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	ep, err := h.endpoints.GetEndpoint(r.Context(), tenantID, r.PathValue("id"))
	if err != nil {
		handleStoreError(w, "get endpoint", err)
		return
	}
	writeJSON(w, http.StatusOK, ep)
}

func (h *apiHandlers) updateEndpoint(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	var req UpdateEndpointRequest
	if !decodeStrictJSON(w, raw, &req, false) {
		return
	}

	ep, err := h.endpoints.UpdateEndpoint(r.Context(), tenantID, r.PathValue("id"), req)
	if err != nil {
		handleStoreError(w, "update endpoint", err)
		return
	}
	writeJSON(w, http.StatusOK, ep)
}

func (h *apiHandlers) deleteEndpoint(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	if err := h.endpoints.DeleteEndpoint(r.Context(), tenantID, r.PathValue("id")); err != nil {
		handleStoreError(w, "delete endpoint", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *apiHandlers) rotateEndpointSecret(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	var req RotateSecretRequest
	if !decodeStrictJSON(w, raw, &req, true) {
		return
	}

	var grace time.Duration
	if req.GracePeriodSeconds != nil {
		sec := *req.GracePeriodSeconds
		if sec < 1 || sec > maxRotationGraceSec {
			writeError(w, http.StatusBadRequest, "grace_period_seconds must be between 1 and 604800")
			return
		}
		grace = time.Duration(sec) * time.Second
	}

	ep, newSecret, err := h.endpoints.RotateEndpointSecret(r.Context(), tenantID, r.PathValue("id"), grace)
	if err != nil {
		handleStoreError(w, "rotate endpoint secret", err)
		return
	}
	writeJSON(w, http.StatusOK, EndpointWithSecret{
		Endpoint: ep,
		Secret:   newSecret,
	})
}

func (h *apiHandlers) ingestEvent(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		writeError(w, http.StatusBadRequest, "missing Idempotency-Key header")
		return
	}
	if len(idemKey) > maxIdempotencyKeyBytes {
		writeError(w, http.StatusBadRequest, "Idempotency-Key exceeds maximum length")
		return
	}

	// Read raw bytes BEFORE parsing JSON so payload_hash matches the wire body.
	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	payloadHash := sha256Hex(raw)

	var req IngestEventRequest
	if !decodeStrictJSON(w, raw, &req, false) {
		return
	}
	eventType := strings.TrimSpace(req.EventType)
	if eventType == "" {
		writeError(w, http.StatusBadRequest, "event_type must not be empty")
		return
	}
	if len(eventType) > maxEventTypeBytes {
		writeError(w, http.StatusBadRequest, "event_type exceeds maximum length")
		return
	}
	trimmedPayload := bytes.TrimSpace(req.Payload)
	if len(trimmedPayload) == 0 || bytes.Equal(trimmedPayload, []byte("null")) {
		writeError(w, http.StatusBadRequest, "payload must be a non-null JSON value")
		return
	}

	ev, created, err := h.events.IngestEvent(r.Context(), tenantID, eventType, idemKey, req.Payload, payloadHash)
	if err != nil {
		handleStoreError(w, "ingest event", err)
		return
	}
	if created {
		writeJSON(w, http.StatusAccepted, ev)
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (h *apiHandlers) listEvents(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	limit, cursor, ok := parsePagination(w, r)
	if !ok {
		return
	}

	items, next, err := h.events.ListEvents(r.Context(), tenantID, limit, cursor)
	if err != nil {
		handleStoreError(w, "list events", err)
		return
	}
	if items == nil {
		items = []EventResponse{}
	}
	resp := EventListResponse{Items: items}
	if next != nil {
		resp.NextCursor = encodeCursor(*next)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *apiHandlers) getEvent(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	detail, err := h.events.GetEvent(r.Context(), tenantID, r.PathValue("id"))
	if err != nil {
		handleStoreError(w, "get event", err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (h *apiHandlers) listEventDeliveries(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	limit, cursor, ok := parsePagination(w, r)
	if !ok {
		return
	}

	items, next, err := h.deliveries.ListEventDeliveries(r.Context(), tenantID, r.PathValue("id"), limit, cursor)
	if err != nil {
		handleStoreError(w, "list event deliveries", err)
		return
	}
	if items == nil {
		items = []Delivery{}
	}
	resp := DeliveryListResponse{Items: items}
	if next != nil {
		resp.NextCursor = encodeCursor(*next)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *apiHandlers) listDeliveries(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	limit, cursor, ok := parsePagination(w, r)
	if !ok {
		return
	}

	items, next, err := h.deliveries.ListDeliveries(r.Context(), tenantID, limit, cursor)
	if err != nil {
		handleStoreError(w, "list deliveries", err)
		return
	}
	if items == nil {
		items = []Delivery{}
	}
	resp := DeliveryListResponse{Items: items}
	if next != nil {
		resp.NextCursor = encodeCursor(*next)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *apiHandlers) listDeliveryAttempts(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := tenantIDFromContext(r.Context())
	if !ok {
		writeUnauthorized(w)
		return
	}

	attempts, err := h.deliveries.ListDeliveryAttempts(r.Context(), tenantID, r.PathValue("id"))
	if err != nil {
		handleStoreError(w, "list delivery attempts", err)
		return
	}
	if attempts == nil {
		attempts = []DeliveryAttempt{}
	}
	writeJSON(w, http.StatusOK, attempts)
}

// parsePagination validates the shared limit/cursor query parameters and
// returns them; it writes the 400 response and returns false when invalid.
func parsePagination(w http.ResponseWriter, r *http.Request) (int, *EndpointCursor, bool) {
	limit := defaultListLimit
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 1 || n > maxListLimit {
			writeError(w, http.StatusBadRequest, "limit must be an integer between 1 and 100")
			return 0, nil, false
		}
		limit = n
	}

	var cursor *EndpointCursor
	if rawCursor := strings.TrimSpace(r.URL.Query().Get("cursor")); rawCursor != "" {
		c, err := decodeCursor(rawCursor)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid cursor")
			return 0, nil, false
		}
		cursor = c
	}
	return limit, cursor, true
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return nil, false
		}
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return nil, false
	}
	return raw, true
}

func decodeStrictJSON(w http.ResponseWriter, raw []byte, dst any, allowEmpty bool) bool {
	if len(bytes.TrimSpace(raw)) == 0 {
		if allowEmpty {
			return true
		}
		writeError(w, http.StatusBadRequest, "request body must not be empty")
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON request body")
		return false
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		writeError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return false
	}
	return true
}

func handleStoreError(w http.ResponseWriter, op string, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, ErrInvalidInput):
		writeError(w, http.StatusBadRequest, "invalid input")
	case errors.Is(err, ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, "idempotency key already used with a different payload")
	default:
		slog.Error(op+" failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func encodeCursor(c EndpointCursor) string {
	raw := c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(encoded string) (*EndpointCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	tsRaw, id, ok := strings.Cut(string(raw), "|")
	if !ok || id == "" {
		return nil, ErrInvalidInput
	}
	ts, err := time.Parse(time.RFC3339Nano, tsRaw)
	if err != nil {
		return nil, err
	}
	return &EndpointCursor{CreatedAt: ts.UTC(), ID: id}, nil
}
