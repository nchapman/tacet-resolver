package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nchapman/tacet-resolver/internal/resolver"
)

type captureResolver struct {
	lastAlbumReq  resolver.AlbumResolveRequest
	lastTracksReq resolver.TrackBatchResolveRequest
}

func (c *captureResolver) ResolveAlbum(_ context.Context, req resolver.AlbumResolveRequest) (resolver.AlbumResolveResponse, error) {
	c.lastAlbumReq = req
	yr := 1997
	dur := 284.0
	return resolver.AlbumResolveResponse{
		Matched:    true,
		Confidence: 0.92,
		MatchedBy:  []resolver.MatchSource{resolver.MatchSourceMetadata},
		Album: &resolver.ResolvedAlbum{
			ReleaseMBID:      "0c324f3a-dcbb-4f09-b33a-c03c676b4044",
			ReleaseGroupMBID: "b1392450-e666-3926-a536-22c65f834433",
			ArtistMBID:       "a74b1b7f-71a5-4011-9441-d0b5e4122711",
			Title:            "OK Computer",
			Artist:           "Radiohead",
			Year:             &yr,
			UPC:              "634904078126",
			Genres:           []string{"alternative rock"},
		},
		Tracks: []resolver.ResolvedTrack{{
			Index:            0,
			Matched:          true,
			Confidence:       0.92,
			MatchedBy:        []resolver.MatchSource{resolver.MatchSourceMetadata},
			RecordingMBID:    "9f9cf187-d6f9-437f-9d98-d59cdbd52757",
			ArtistMBID:       "a74b1b7f-71a5-4011-9441-d0b5e4122711",
			ReleaseMBID:      "0c324f3a-dcbb-4f09-b33a-c03c676b4044",
			ReleaseGroupMBID: "b1392450-e666-3926-a536-22c65f834433",
			Title:            "Airbag",
			Artist:           "Radiohead",
			DurationSec:      &dur,
		}},
		UnmatchedIndices: []int{},
	}, nil
}

func (c *captureResolver) ResolveTracks(_ context.Context, req resolver.TrackBatchResolveRequest) (resolver.TrackBatchResolveResponse, error) {
	c.lastTracksReq = req
	dur := 383.0
	return resolver.TrackBatchResolveResponse{
		Tracks: []resolver.ResolvedTrack{{
			Index:            0,
			Matched:          true,
			Confidence:       0.95,
			MatchedBy:        []resolver.MatchSource{resolver.MatchSourceISRC},
			RecordingMBID:    "9f9cf187-d6f9-437f-9d98-d59cdbd52757",
			ArtistMBID:       "a74b1b7f-71a5-4011-9441-d0b5e4122711",
			ReleaseMBID:      "0c324f3a-dcbb-4f09-b33a-c03c676b4044",
			ReleaseGroupMBID: "b1392450-e666-3926-a536-22c65f834433",
			Title:            "Paranoid Android",
			Artist:           "Radiohead",
			DurationSec:      &dur,
		}},
	}, nil
}

func TestResolveReleaseAndRecordings_SnakeCase(t *testing.T) {
	stub := &captureResolver{}
	srv := NewServer(stub, Config{APIKey: "k"})

	// POST /v1/resolve/release
	body := `{
		"artist_name": "Radiohead",
		"title": "OK Computer",
		"year": 1997,
		"barcode": "634904078126",
		"release_mbid": "0c324f3a-dcbb-4f09-b33a-c03c676b4044",
		"recordings": [
			{"index": 0, "title": "Airbag", "duration_ms": 284000, "recording_mbid": "9f9cf187-d6f9-437f-9d98-d59cdbd52757"}
		]
	}`
	req := httptest.NewRequest(http.MethodPost, "/v1/resolve/release", bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer k")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/resolve/release expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if stub.lastAlbumReq.Artist != "Radiohead" || stub.lastAlbumReq.Album != "OK Computer" || stub.lastAlbumReq.UPC != "634904078126" || stub.lastAlbumReq.ReleaseMBID != "0c324f3a-dcbb-4f09-b33a-c03c676b4044" {
		t.Fatalf("request mapping mismatch: %+v", stub.lastAlbumReq)
	}
	if stub.lastAlbumReq.Tracks[0].DurationSec == nil || *stub.lastAlbumReq.Tracks[0].DurationSec != 284.0 {
		t.Fatalf("expected duration_ms 284000 -> 284.0s, got %v", stub.lastAlbumReq.Tracks[0].DurationSec)
	}
	raw := rec.Body.String()
	for _, want := range []string{`"matched_by"`, `"release_mbid"`, `"release_group_mbid"`, `"artist_mbid"`, `"artist_name"`, `"barcode"`, `"recording_mbid"`, `"duration_ms":284000`, `"unmatched_indices"`, `"release"`, `"recordings"`} {
		if !strings.Contains(raw, want) {
			t.Errorf("expected MB-native snake_case key %s in response: %s", want, raw)
		}
	}
	for _, forbidden := range []string{`"matchedBy"`, `"releaseMbid"`, `"releaseGroupMbid"`, `"recordingMbid"`, `"durationSec"`, `"duration_sec"`, `"unmatchedIndices"`, `"upc"`, `"artist":`} {
		if strings.Contains(raw, forbidden) {
			t.Errorf("unexpected legacy key %s in response: %s", forbidden, raw)
		}
	}
	if rec.Header().Get("Deprecation") != "" {
		t.Errorf("new endpoint should not send Deprecation header")
	}

	// POST /v1/resolve/recordings
	recBody := `{"recordings": [{"index": 0, "title": "Paranoid Android", "artist_name": "Radiohead", "release": "OK Computer", "duration_ms": 383000}]}`
	req = httptest.NewRequest(http.MethodPost, "/v1/resolve/recordings", bytes.NewBufferString(recBody))
	req.Header.Set("Authorization", "Bearer k")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/resolve/recordings expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if len(stub.lastTracksReq.Tracks) != 1 || stub.lastTracksReq.Tracks[0].Album != "OK Computer" {
		t.Fatalf("recordings request mapping mismatch: %+v", stub.lastTracksReq)
	}
	var recResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &recResp); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if _, ok := recResp["recordings"]; !ok {
		t.Fatalf("expected 'recordings' key in response: %v", recResp)
	}
}

func TestDeprecatedResolveEndpoints_EmitDeprecationHeaders(t *testing.T) {
	stub := &captureResolver{}
	srv := NewServer(stub, Config{APIKey: "k"})

	cases := []struct {
		path string
		body string
		link string
	}{
		{"/v1/resolve/album", `{"artist":"Radiohead","album":"OK Computer","tracks":[{"index":0,"title":"Airbag"}]}`, `</v1/resolve/release>; rel="successor-version"`},
		{"/v1/resolve/tracks", `{"tracks":[{"index":0,"title":"Paranoid Android","artist":"Radiohead"}]}`, `</v1/resolve/recordings>; rel="successor-version"`},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewBufferString(tc.body))
		req.Header.Set("Authorization", "Bearer k")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s expected 200, got %d (%s)", tc.path, rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Deprecation") != "true" {
			t.Errorf("POST %s missing Deprecation: true header", tc.path)
		}
		if rec.Header().Get("Link") != tc.link {
			t.Errorf("POST %s Link header = %q, want %q", tc.path, rec.Header().Get("Link"), tc.link)
		}
	}
}

func TestOpenAPISpecEndpoint_Public(t *testing.T) {
	srv := NewServer(&captureResolver{}, Config{APIKey: "secret"})
	req := httptest.NewRequest(http.MethodGet, "/v1/openapi.yaml", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/openapi.yaml expected 200 without API key, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/yaml") {
		t.Errorf("unexpected Content-Type: %q", ct)
	}
	if !strings.Contains(rec.Body.String(), "openapi: 3.1.0") || !strings.Contains(rec.Body.String(), "/v1/resolve/release") {
		t.Errorf("unexpected OpenAPI spec body prefix: %.120s", rec.Body.String())
	}
}
