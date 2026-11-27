package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nchapman/tacet-resolver/internal/resolver"
)

type stubCatalog struct {
	artist       *resolver.ArtistDetail
	credits      *resolver.ArtistCreditsPage
	releaseGroup *resolver.ReleaseGroupDetail
	release      *resolver.ReleaseDetail
	recording    *resolver.RecordingDetail
	labelRGs     *resolver.LabelReleaseGroupsPage
	workRecs     *resolver.WorkRecordingsDetail
	err          error
}

func (s *stubCatalog) GetArtistDetail(_ context.Context, _ string) (*resolver.ArtistDetail, error) {
	return s.artist, s.err
}
func (s *stubCatalog) GetArtistCredits(_ context.Context, _ string, _ string, _, _ int) (*resolver.ArtistCreditsPage, error) {
	return s.credits, s.err
}
func (s *stubCatalog) GetReleaseGroupDetail(_ context.Context, _ string) (*resolver.ReleaseGroupDetail, error) {
	return s.releaseGroup, s.err
}
func (s *stubCatalog) GetReleaseDetail(_ context.Context, _ string) (*resolver.ReleaseDetail, error) {
	return s.release, s.err
}
func (s *stubCatalog) GetRecordingDetail(_ context.Context, _ string) (*resolver.RecordingDetail, error) {
	return s.recording, s.err
}
func (s *stubCatalog) GetLabelReleaseGroups(_ context.Context, _ string, _, _ int) (*resolver.LabelReleaseGroupsPage, error) {
	return s.labelRGs, s.err
}
func (s *stubCatalog) GetWorkRecordings(_ context.Context, _ string, _, _ int) (*resolver.WorkRecordingsDetail, error) {
	return s.workRecs, s.err
}

type noopResolver struct{}

func (noopResolver) ResolveAlbum(_ context.Context, _ resolver.AlbumResolveRequest) (resolver.AlbumResolveResponse, error) {
	return resolver.AlbumResolveResponse{}, nil
}
func (noopResolver) ResolveTracks(_ context.Context, _ resolver.TrackBatchResolveRequest) (resolver.TrackBatchResolveResponse, error) {
	return resolver.TrackBatchResolveResponse{}, nil
}

func TestCatalogEndpoints(t *testing.T) {
	const validUUID = "a74b1b7f-71a5-4011-9441-d0b5e4122711"
	cat := &stubCatalog{
		artist: &resolver.ArtistDetail{
			MBID: validUUID,
			Name: "Radiohead",
			Type: "Group",
		},
		credits: &resolver.ArtistCreditsPage{
			ArtistMBID: validUUID,
			RoleGroup:  "production",
			Limit:      10,
			Offset:     0,
			Items:      []resolver.ArtistCreditItem{{EntityType: "recording", EntityMBID: validUUID, RoleGroup: "production", Role: "producer"}},
		},
		releaseGroup: &resolver.ReleaseGroupDetail{
			MBID:  validUUID,
			Title: "OK Computer",
		},
		release: &resolver.ReleaseDetail{
			MBID:  validUUID,
			Title: "OK Computer",
		},
		recording: &resolver.RecordingDetail{
			MBID:  validUUID,
			Title: "Paranoid Android",
		},
		labelRGs: &resolver.LabelReleaseGroupsPage{
			LabelMBID: validUUID,
			LabelName: "Parlophone",
			Items:     []resolver.ReleaseGroupSummary{{MBID: validUUID, Title: "OK Computer"}},
		},
		workRecs: &resolver.WorkRecordingsDetail{
			MBID:       validUUID,
			Title:      "Paranoid Android",
			Recordings: []resolver.WorkRecordingItem{{RecordingMBID: validUUID, Title: "Paranoid Android"}},
		},
	}

	srv := NewServer(noopResolver{}, Config{
		APIKey:  "secret-key",
		Catalog: cat,
	})

	// Missing API key -> 401
	req := httptest.NewRequest(http.MethodGet, "/v1/artists/"+validUUID, nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without API key, got %d", rec.Code)
	}

	// Invalid UUID -> 400
	req = httptest.NewRequest(http.MethodGet, "/v1/artists/not-a-uuid", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid UUID, got %d", rec.Code)
	}

	// Invalid role_group -> 400
	req = httptest.NewRequest(http.MethodGet, "/v1/artists/"+validUUID+"/credits?role_group=bogus", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid role_group, got %d", rec.Code)
	}

	// Invalid limit -> 400
	req = httptest.NewRequest(http.MethodGet, "/v1/labels/"+validUUID+"/release-groups?limit=999", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for limit>200, got %d", rec.Code)
	}

	// All 7 endpoints return 200 JSON on happy path
	paths := []string{
		"/v1/artists/" + validUUID,
		"/v1/artists/" + validUUID + "/credits?role_group=production&limit=10&offset=0",
		"/v1/release-groups/" + validUUID,
		"/v1/releases/" + validUUID,
		"/v1/recordings/" + validUUID,
		"/v1/labels/" + validUUID + "/release-groups?limit=20",
		"/v1/works/" + validUUID + "/recordings?limit=20",
	}
	for _, p := range paths {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		req.Header.Set("Authorization", "Bearer secret-key")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d (%s)", p, rec.Code, rec.Body.String())
		}
		var payload map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("GET %s invalid JSON: %v", p, err)
		}
	}

	// ErrNotFound -> 404
	cat.err = resolver.ErrNotFound
	req = httptest.NewRequest(http.MethodGet, "/v1/recordings/"+validUUID, nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on ErrNotFound, got %d", rec.Code)
	}
}
