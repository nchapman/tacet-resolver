package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/nchapman/tacet-resolver/internal/resolver"
)

const (
	defaultPageLimit = 50
	maxPageLimit     = 200
)

var validRoleGroups = map[string]bool{
	"":             true,
	"production":   true,
	"composition":  true,
	"performance":  true,
	"engineering":  true,
	"visual_admin": true,
}

func isValidMBID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
				return false
			}
		}
	}
	return true
}

func parsePagination(r *http.Request) (limit, offset int, err error) {
	limit = defaultPageLimit
	offset = 0
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		v, convErr := strconv.Atoi(raw)
		if convErr != nil || v < 1 || v > maxPageLimit {
			return 0, 0, errors.New("limit must be an integer between 1 and 200")
		}
		limit = v
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		v, convErr := strconv.Atoi(raw)
		if convErr != nil || v < 0 || v > 100000 {
			return 0, 0, errors.New("offset must be an integer between 0 and 100000")
		}
		offset = v
	}
	return limit, offset, nil
}

func (s *Server) requireCatalogMBID(w http.ResponseWriter, r *http.Request) (string, bool) {
	if s.catalog == nil {
		writeError(w, http.StatusNotImplemented, "not_implemented", "catalog lookup is not enabled")
		return "", false
	}
	mbid := strings.TrimSpace(chi.URLParam(r, "mbid"))
	if !isValidMBID(mbid) {
		writeError(w, http.StatusBadRequest, "invalid_mbid", "mbid must be a valid UUID")
		return "", false
	}
	return mbid, true
}

func (s *Server) writeCatalogError(w http.ResponseWriter, r *http.Request, op string, err error) {
	if errors.Is(err, resolver.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "entity not found")
		return
	}
	if isTimeoutErr(r.Context(), err) {
		s.logger.Warn(op+" timed out", "error", err)
		writeError(w, http.StatusGatewayTimeout, "timeout", "catalog lookup timed out")
		return
	}
	s.logger.Error(op+" failed", "error", err)
	writeError(w, http.StatusInternalServerError, "internal_error", op+" failed")
}

func (s *Server) handleGetArtist(w http.ResponseWriter, r *http.Request) {
	mbid, ok := s.requireCatalogMBID(w, r)
	if !ok {
		return
	}
	res, err := s.catalog.GetArtistDetail(r.Context(), mbid)
	if err != nil {
		s.writeCatalogError(w, r, "get_artist", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetArtistCredits(w http.ResponseWriter, r *http.Request) {
	mbid, ok := s.requireCatalogMBID(w, r)
	if !ok {
		return
	}
	roleGroup := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("role_group")))
	if !validRoleGroups[roleGroup] {
		writeError(w, http.StatusBadRequest, "invalid_role_group", "role_group must be one of production, composition, performance, engineering, visual_admin")
		return
	}
	limit, offset, err := parsePagination(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_pagination", err.Error())
		return
	}
	res, err := s.catalog.GetArtistCredits(r.Context(), mbid, roleGroup, limit, offset)
	if err != nil {
		s.writeCatalogError(w, r, "get_artist_credits", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetReleaseGroup(w http.ResponseWriter, r *http.Request) {
	mbid, ok := s.requireCatalogMBID(w, r)
	if !ok {
		return
	}
	res, err := s.catalog.GetReleaseGroupDetail(r.Context(), mbid)
	if err != nil {
		s.writeCatalogError(w, r, "get_release_group", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetRelease(w http.ResponseWriter, r *http.Request) {
	mbid, ok := s.requireCatalogMBID(w, r)
	if !ok {
		return
	}
	res, err := s.catalog.GetReleaseDetail(r.Context(), mbid)
	if err != nil {
		s.writeCatalogError(w, r, "get_release", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetRecording(w http.ResponseWriter, r *http.Request) {
	mbid, ok := s.requireCatalogMBID(w, r)
	if !ok {
		return
	}
	res, err := s.catalog.GetRecordingDetail(r.Context(), mbid)
	if err != nil {
		s.writeCatalogError(w, r, "get_recording", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetLabelReleaseGroups(w http.ResponseWriter, r *http.Request) {
	mbid, ok := s.requireCatalogMBID(w, r)
	if !ok {
		return
	}
	limit, offset, err := parsePagination(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_pagination", err.Error())
		return
	}
	res, err := s.catalog.GetLabelReleaseGroups(r.Context(), mbid, limit, offset)
	if err != nil {
		s.writeCatalogError(w, r, "get_label_release_groups", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetWorkRecordings(w http.ResponseWriter, r *http.Request) {
	mbid, ok := s.requireCatalogMBID(w, r)
	if !ok {
		return
	}
	limit, offset, err := parsePagination(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_pagination", err.Error())
		return
	}
	res, err := s.catalog.GetWorkRecordings(r.Context(), mbid, limit, offset)
	if err != nil {
		s.writeCatalogError(w, r, "get_work_recordings", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}
