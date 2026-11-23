package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nchapman/tacet-resolver/internal/resolver"
)

type stubResolver struct {
	albumResp resolver.AlbumResolveResponse
	albumErr  error
	trackResp resolver.TrackBatchResolveResponse
	trackErr  error
}

func (s *stubResolver) ResolveAlbum(_ context.Context, _ resolver.AlbumResolveRequest) (resolver.AlbumResolveResponse, error) {
	return s.albumResp, s.albumErr
}

func (s *stubResolver) ResolveTracks(_ context.Context, _ resolver.TrackBatchResolveRequest) (resolver.TrackBatchResolveResponse, error) {
	return s.trackResp, s.trackErr
}

func TestHealthEndpoint(t *testing.T) {
	srv := NewServer(&stubResolver{}, Config{Version: "1.2.3"})
	req := httptest.NewRequest(http.MethodGet, "/v1/health", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["status"] != "ok" || body["version"] != "1.2.3" {
		t.Fatalf("unexpected health body: %+v", body)
	}
}

func TestResolveAlbumValidationAndSuccess(t *testing.T) {
	stub := &stubResolver{
		albumResp: resolver.AlbumResolveResponse{
			Matched:          true,
			Confidence:       0.95,
			MatchedBy:        []resolver.MatchSource{resolver.MatchSourceUPC},
			Tracks:           []resolver.ResolvedTrack{{Index: 0, Matched: true, Confidence: 0.95}},
			UnmatchedIndices: []int{},
		},
	}
	srv := NewServer(stub, Config{})

	// Invalid: empty tracks
	req := httptest.NewRequest(http.MethodPost, "/v1/resolve/album", bytes.NewBufferString(`{"tracks":[]}`))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty tracks, got %d", rec.Code)
	}

	// Invalid: duplicate index
	req = httptest.NewRequest(http.MethodPost, "/v1/resolve/album", bytes.NewBufferString(`{"tracks":[{"index":0},{"index":0}]}`))
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for duplicate index, got %d", rec.Code)
	}

	// Valid request
	req = httptest.NewRequest(http.MethodPost, "/v1/resolve/album", bytes.NewBufferString(`{"album":"OK Computer","tracks":[{"index":0,"title":"Airbag"}]}`))
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp resolver.AlbumResolveResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !resp.Matched || resp.Confidence != 0.95 {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestResolveTracksBatchLimitAndInternalError(t *testing.T) {
	stub := &stubResolver{trackErr: errors.New("db down")}
	srv := NewServer(stub, Config{})

	// Exceeds 50 track limit
	tracks := make([]resolver.TrackInput, 51)
	for i := range tracks {
		tracks[i] = resolver.TrackInput{Index: i}
	}
	payload, _ := json.Marshal(resolver.TrackBatchResolveRequest{Tracks: tracks})
	req := httptest.NewRequest(http.MethodPost, "/v1/resolve/tracks", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for >50 tracks, got %d", rec.Code)
	}

	// Valid request hitting internal error
	req = httptest.NewRequest(http.MethodPost, "/v1/resolve/tracks", bytes.NewBufferString(`{"tracks":[{"index":0,"title":"Airbag"}]}`))
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestRateLimitingReturns429(t *testing.T) {
	srv := NewServer(&stubResolver{}, Config{
		RateLimitRPS:   1,
		RateLimitBurst: 1,
	})

	body := `{"tracks":[{"index":0,"title":"Airbag"}]}`
	req1 := httptest.NewRequest(http.MethodPost, "/v1/resolve/tracks", bytes.NewBufferString(body))
	rec1 := httptest.NewRecorder()
	srv.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected first request 200, got %d", rec1.Code)
	}

	req2 := httptest.NewRequest(http.MethodPost, "/v1/resolve/tracks", bytes.NewBufferString(body))
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("expected second request 429, got %d", rec2.Code)
	}
	if rec2.Header().Get("Retry-After") == "" {
		t.Fatalf("expected Retry-After header on 429")
	}
}

func TestReadyzAndAPIKeyAndValidation(t *testing.T) {
	srv := NewServer(&stubResolver{}, Config{
		APIKey: "secret-key",
		ReadinessCheck: func(_ context.Context) error {
			return errors.New("db down")
		},
	})

	// /v1/readyz returns 503 when DB ping fails (and is not gated by API key).
	req := httptest.NewRequest(http.MethodGet, "/v1/readyz", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on failing readyz, got %d", rec.Code)
	}

	// Missing API key -> 401.
	body := `{"tracks":[{"index":0,"title":"Airbag"}]}`
	req = httptest.NewRequest(http.MethodPost, "/v1/resolve/tracks", bytes.NewBufferString(body))
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without API key, got %d", rec.Code)
	}

	// Valid API key + invalid recordingMbid -> 400.
	badBody := `{"tracks":[{"index":0,"recordingMbid":"not-a-uuid"}]}`
	req = httptest.NewRequest(http.MethodPost, "/v1/resolve/tracks", bytes.NewBufferString(badBody))
	req.Header.Set("Authorization", "Bearer secret-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid recordingMbid, got %d", rec.Code)
	}

	// Unknown route -> JSON 404.
	req = httptest.NewRequest(http.MethodGet, "/v1/nonexistent", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("expected JSON 404, got %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
}
