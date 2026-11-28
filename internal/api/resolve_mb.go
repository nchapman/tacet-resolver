package api

import (
	"math"
	"net/http"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/nchapman/tacet-resolver/internal/resolver"
)

// --- Snake-case MusicBrainz-terminology wire types for /v1/resolve/release & /v1/resolve/recordings ---

type recordingResolveInput struct {
	Index         int    `json:"index"`
	Disc          *int   `json:"disc,omitempty"`
	Track         *int   `json:"track,omitempty"`
	Title         string `json:"title,omitempty"`
	ArtistName    string `json:"artist_name,omitempty"`
	Release       string `json:"release,omitempty"`
	Year          *int   `json:"year,omitempty"`
	DurationMs    *int   `json:"duration_ms,omitempty"`
	ISRC          string `json:"isrc,omitempty"`
	RecordingMBID string `json:"recording_mbid,omitempty"`
	Fingerprint   string `json:"fingerprint,omitempty"`
}

type releaseResolveRequest struct {
	ArtistName  string                  `json:"artist_name,omitempty"`
	Title       string                  `json:"title,omitempty"`
	Year        *int                    `json:"year,omitempty"`
	Barcode     string                  `json:"barcode,omitempty"`
	ReleaseMBID string                  `json:"release_mbid,omitempty"`
	Recordings  []recordingResolveInput `json:"recordings"`
}

type resolvedReleaseDTO struct {
	ReleaseMBID      string   `json:"release_mbid"`
	ReleaseGroupMBID string   `json:"release_group_mbid,omitempty"`
	ArtistMBID       string   `json:"artist_mbid,omitempty"`
	Title            string   `json:"title"`
	ArtistName       string   `json:"artist_name"`
	Year             *int     `json:"year,omitempty"`
	Barcode          string   `json:"barcode,omitempty"`
	Genres           []string `json:"genres,omitempty"`
}

type resolvedRecordingDTO struct {
	Index            int                    `json:"index"`
	Matched          bool                   `json:"matched"`
	Confidence       float64                `json:"confidence"`
	MatchedBy        []resolver.MatchSource `json:"matched_by,omitempty"`
	RecordingMBID    string                 `json:"recording_mbid,omitempty"`
	ArtistMBID       string                 `json:"artist_mbid,omitempty"`
	ReleaseMBID      string                 `json:"release_mbid,omitempty"`
	ReleaseGroupMBID string                 `json:"release_group_mbid,omitempty"`
	ISRC             string                 `json:"isrc,omitempty"`
	Title            string                 `json:"title,omitempty"`
	ArtistName       string                 `json:"artist_name,omitempty"`
	DurationMs       *int                   `json:"duration_ms,omitempty"`
	Genres           []string               `json:"genres,omitempty"`
}

type releaseResolveResponse struct {
	Matched          bool                   `json:"matched"`
	Confidence       float64                `json:"confidence"`
	MatchedBy        []resolver.MatchSource `json:"matched_by,omitempty"`
	Release          *resolvedReleaseDTO    `json:"release,omitempty"`
	Recordings       []resolvedRecordingDTO `json:"recordings"`
	UnmatchedIndices []int                  `json:"unmatched_indices"`
}

type recordingBatchResolveRequest struct {
	Recordings []recordingResolveInput `json:"recordings"`
}

type recordingBatchResolveResponse struct {
	Recordings []resolvedRecordingDTO `json:"recordings"`
}

func toTrackInputs(in []recordingResolveInput) []resolver.TrackInput {
	out := make([]resolver.TrackInput, len(in))
	for i, r := range in {
		var durSec *float64
		if r.DurationMs != nil {
			sec := float64(*r.DurationMs) / 1000.0
			durSec = &sec
		}
		out[i] = resolver.TrackInput{
			Index:         r.Index,
			Disc:          r.Disc,
			Track:         r.Track,
			Title:         r.Title,
			Artist:        r.ArtistName,
			Album:         r.Release,
			Year:          r.Year,
			DurationSec:   durSec,
			ISRC:          r.ISRC,
			RecordingMBID: r.RecordingMBID,
			Fingerprint:   r.Fingerprint,
		}
	}
	return out
}

func toResolvedRecordings(in []resolver.ResolvedTrack) []resolvedRecordingDTO {
	out := make([]resolvedRecordingDTO, len(in))
	for i, t := range in {
		var durMs *int
		if t.DurationSec != nil {
			ms := int(math.Round(*t.DurationSec * 1000.0))
			durMs = &ms
		}
		out[i] = resolvedRecordingDTO{
			Index:            t.Index,
			Matched:          t.Matched,
			Confidence:       t.Confidence,
			MatchedBy:        t.MatchedBy,
			RecordingMBID:    t.RecordingMBID,
			ArtistMBID:       t.ArtistMBID,
			ReleaseMBID:      t.ReleaseMBID,
			ReleaseGroupMBID: t.ReleaseGroupMBID,
			ISRC:             t.ISRC,
			Title:            t.Title,
			ArtistName:       t.Artist,
			DurationMs:       durMs,
			Genres:           t.Genres,
		}
	}
	return out
}

func (s *Server) handleResolveRelease(w http.ResponseWriter, r *http.Request) {
	var wireReq releaseResolveRequest
	if status, code, msg := decodeJSON(w, r, &wireReq); status != 0 {
		writeError(w, status, code, msg)
		return
	}
	req := resolver.AlbumResolveRequest{
		Artist:      wireReq.ArtistName,
		Album:       wireReq.Title,
		Year:        wireReq.Year,
		UPC:         wireReq.Barcode,
		ReleaseMBID: wireReq.ReleaseMBID,
		Tracks:      toTrackInputs(wireReq.Recordings),
	}
	if err := validateAlbumRequest(req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	resp, err := s.resolver.ResolveAlbum(r.Context(), req)
	if err != nil {
		if isTimeoutErr(r.Context(), err) {
			writeError(w, http.StatusGatewayTimeout, "timeout", "request timed out")
			return
		}
		s.logger.Error("resolve release failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to resolve release")
		return
	}

	wireResp := releaseResolveResponse{
		Matched:          resp.Matched,
		Confidence:       resp.Confidence,
		MatchedBy:        resp.MatchedBy,
		Recordings:       toResolvedRecordings(resp.Tracks),
		UnmatchedIndices: resp.UnmatchedIndices,
	}
	if wireResp.UnmatchedIndices == nil {
		wireResp.UnmatchedIndices = []int{}
	}
	if resp.Album != nil {
		wireResp.Release = &resolvedReleaseDTO{
			ReleaseMBID:      resp.Album.ReleaseMBID,
			ReleaseGroupMBID: resp.Album.ReleaseGroupMBID,
			ArtistMBID:       resp.Album.ArtistMBID,
			Title:            resp.Album.Title,
			ArtistName:       resp.Album.Artist,
			Year:             resp.Album.Year,
			Barcode:          resp.Album.UPC,
			Genres:           resp.Album.Genres,
		}
	}
	writeJSON(w, http.StatusOK, wireResp)
}

func (s *Server) handleResolveRecordings(w http.ResponseWriter, r *http.Request) {
	var wireReq recordingBatchResolveRequest
	if status, code, msg := decodeJSON(w, r, &wireReq); status != 0 {
		writeError(w, status, code, msg)
		return
	}
	req := resolver.TrackBatchResolveRequest{
		Tracks: toTrackInputs(wireReq.Recordings),
	}
	if err := validateTrackBatchRequest(req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	resp, err := s.resolver.ResolveTracks(r.Context(), req)
	if err != nil {
		if isTimeoutErr(r.Context(), err) {
			writeError(w, http.StatusGatewayTimeout, "timeout", "request timed out")
			return
		}
		s.logger.Error("resolve recordings failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to resolve recordings")
		return
	}

	writeJSON(w, http.StatusOK, recordingBatchResolveResponse{
		Recordings: toResolvedRecordings(resp.Tracks),
	})
}
