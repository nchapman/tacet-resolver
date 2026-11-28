// Package api implements the chi HTTP server for the Tacet Metadata Resolver OpenAPI 3.1 spec.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/time/rate"

	tacetresolver "github.com/nchapman/tacet-resolver"
	"github.com/nchapman/tacet-resolver/internal/resolver"
)

const (
	maxRequestBodyBytes = 1 << 20 // 1 MiB
	maxAlbumTracks      = 250
	maxBatchTracks      = 50
	maxTextFieldBytes   = 512
	maxIDFieldBytes     = 64
	maxFingerprintBytes = 64 << 10 // 64 KiB
	maxLimiterClients   = 10000
)

// Resolver defines the resolution operations exposed by the HTTP API.
type Resolver interface {
	ResolveAlbum(ctx context.Context, req resolver.AlbumResolveRequest) (resolver.AlbumResolveResponse, error)
	ResolveTracks(ctx context.Context, req resolver.TrackBatchResolveRequest) (resolver.TrackBatchResolveResponse, error)
}

// Config configures the HTTP router and middleware.
type Config struct {
	Version        string
	RateLimitRPS   float64
	RateLimitBurst int
	TrustProxy     bool
	APIKey         string
	Catalog        resolver.CatalogStore
	ReadinessCheck func(ctx context.Context) error
	Logger         *slog.Logger
}

// ErrorResponse matches the OpenAPI ErrorResponse schema.
type ErrorResponse struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

type clientLimiter struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

// Server wraps the chi router and resolver backend.
type Server struct {
	router         chi.Router
	resolver       Resolver
	catalog        resolver.CatalogStore
	version        string
	logger         *slog.Logger
	readinessCheck func(ctx context.Context) error
	apiKey         string

	rateRPS   float64
	rateBurst int
	limitMu   sync.Mutex
	limiters  map[string]*clientLimiter
}

// NewServer constructs the chi router with middleware and v1 endpoints.
func NewServer(res Resolver, cfg Config) *Server {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	version := cfg.Version
	if version == "" {
		version = "dev"
	}

	burst := cfg.RateLimitBurst
	if cfg.RateLimitRPS > 0 && burst <= 0 {
		burst = max(1, int(cfg.RateLimitRPS))
	}

	cat := cfg.Catalog
	if cat == nil {
		if cs, ok := res.(resolver.CatalogStore); ok {
			cat = cs
		}
	}

	s := &Server{
		resolver:       res,
		catalog:        cat,
		version:        version,
		logger:         logger,
		readinessCheck: cfg.ReadinessCheck,
		apiKey:         cfg.APIKey,
		rateRPS:        cfg.RateLimitRPS,
		rateBurst:      burst,
		limiters:       make(map[string]*clientLimiter),
	}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	if cfg.TrustProxy {
		r.Use(middleware.RealIP)
	}
	r.Use(s.slogMiddleware)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(30 * time.Second))

	r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "endpoint not found")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	})

	r.Route("/v1", func(r chi.Router) {
		r.Get("/health", s.handleHealth)
		r.Get("/readyz", s.handleReadyz)
		r.Get("/openapi.yaml", s.handleOpenAPISpec)

		r.Group(func(r chi.Router) {
			if s.apiKey != "" {
				r.Use(s.apiKeyMiddleware)
			}
			if s.rateRPS > 0 {
				r.Use(s.rateLimitMiddleware)
			}
			r.Post("/resolve/release", s.handleResolveRelease)
			r.Post("/resolve/recordings", s.handleResolveRecordings)
			// Deprecated camelCase endpoints kept for backwards compatibility.
			r.Post("/resolve/album", s.handleResolveAlbum)
			r.Post("/resolve/tracks", s.handleResolveTracks)

			r.Get("/artists/{mbid}", s.handleGetArtist)
			r.Get("/artists/{mbid}/credits", s.handleGetArtistCredits)
			r.Get("/release-groups/{mbid}", s.handleGetReleaseGroup)
			r.Get("/releases/{mbid}", s.handleGetRelease)
			r.Get("/recordings/{mbid}", s.handleGetRecording)
			r.Get("/labels/{mbid}/release-groups", s.handleGetLabelReleaseGroups)
			r.Get("/works/{mbid}/recordings", s.handleGetWorkRecordings)
		})
	})

	s.router = r
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"version": s.version,
	})
}

func (s *Server) handleOpenAPISpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=300")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(tacetresolver.OpenAPISpec)
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.readinessCheck != nil {
		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.readinessCheck(pingCtx); err != nil {
			s.logger.Warn("readiness check failed", "error", err)
			writeError(w, http.StatusServiceUnavailable, "not_ready", "database is not ready")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ready",
		"version": s.version,
	})
}

func (s *Server) handleResolveAlbum(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Deprecation", "true")
	w.Header().Set("Link", `</v1/resolve/release>; rel="successor-version"`)

	var req resolver.AlbumResolveRequest
	if status, code, msg := decodeJSON(w, r, &req); status != 0 {
		writeError(w, status, code, msg)
		return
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
		s.logger.Error("resolve album failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to resolve album")
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleResolveTracks(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Deprecation", "true")
	w.Header().Set("Link", `</v1/resolve/recordings>; rel="successor-version"`)

	var req resolver.TrackBatchResolveRequest
	if status, code, msg := decodeJSON(w, r, &req); status != 0 {
		writeError(w, status, code, msg)
		return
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
		s.logger.Error("resolve tracks failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to resolve tracks")
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func isTimeoutErr(ctx context.Context, err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return true
	}
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "57014"
}

func (s *Server) apiKeyMiddleware(next http.Handler) http.Handler {
	expected := []byte(s.apiKey)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimSpace(r.Header.Get("X-API-Key"))
		if token == "" {
			if auth := r.Header.Get("Authorization"); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
				token = strings.TrimSpace(auth[7:])
			}
		}
		if subtle.ConstantTimeCompare([]byte(token), expected) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or missing API key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := clientIP(r)
		if !s.getLimiter(key).Allow() {
			w.Header().Set("Retry-After", strconv.Itoa(1))
			writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded; retry shortly")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) getLimiter(key string) *rate.Limiter {
	now := time.Now()
	s.limitMu.Lock()
	defer s.limitMu.Unlock()

	if cl, ok := s.limiters[key]; ok {
		cl.lastSeen = now
		return cl.limiter
	}
	if len(s.limiters) >= maxLimiterClients {
		cutoff := now.Add(-5 * time.Minute)
		for k, cl := range s.limiters {
			if cl.lastSeen.Before(cutoff) {
				delete(s.limiters, k)
			}
		}
		// If still full under heavy unique-IP load, evict one arbitrary entry.
		if len(s.limiters) >= maxLimiterClients {
			for k := range s.limiters {
				delete(s.limiters, k)
				break
			}
		}
	}
	lim := rate.NewLimiter(rate.Limit(s.rateRPS), s.rateBurst)
	s.limiters[key] = &clientLimiter{limiter: lim, lastSeen: now}
	return lim
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(r.RemoteAddr)
}

func (s *Server) slogMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)
		s.logger.Info("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", ww.Status(),
			"duration_ms", time.Since(start).Milliseconds(),
			"request_id", middleware.GetReqID(r.Context()),
		)
	})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (status int, code, msg string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return http.StatusRequestEntityTooLarge, "payload_too_large", fmt.Sprintf("request body exceeds %d bytes", maxRequestBodyBytes)
		}
		if errors.Is(err, io.EOF) {
			return http.StatusBadRequest, "invalid_request", "request body is required"
		}
		return http.StatusBadRequest, "invalid_request", "malformed JSON request body"
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return http.StatusBadRequest, "invalid_request", "request body must contain a single JSON object"
	}
	return 0, "", ""
}

func validateAlbumRequest(req resolver.AlbumResolveRequest) error {
	if len(req.Artist) > maxTextFieldBytes {
		return fmt.Errorf("artist exceeds %d bytes", maxTextFieldBytes)
	}
	if len(req.Album) > maxTextFieldBytes {
		return fmt.Errorf("album exceeds %d bytes", maxTextFieldBytes)
	}
	if len(req.UPC) > maxIDFieldBytes {
		return fmt.Errorf("upc exceeds %d bytes", maxIDFieldBytes)
	}
	if id := strings.TrimSpace(req.ReleaseMBID); id != "" && !isValidUUID(id) {
		return errors.New("releaseMbid must be a valid UUID")
	}
	if len(req.Tracks) == 0 {
		return errors.New("tracks must contain at least 1 item")
	}
	if len(req.Tracks) > maxAlbumTracks {
		return fmt.Errorf("tracks must contain at most %d items", maxAlbumTracks)
	}
	return validateTracks(req.Tracks)
}

func validateTrackBatchRequest(req resolver.TrackBatchResolveRequest) error {
	if len(req.Tracks) == 0 {
		return errors.New("tracks must contain at least 1 item")
	}
	if len(req.Tracks) > maxBatchTracks {
		return fmt.Errorf("tracks must contain at most %d items", maxBatchTracks)
	}
	return validateTracks(req.Tracks)
}

func validateTracks(tracks []resolver.TrackInput) error {
	seenIdx := make(map[int]bool, len(tracks))
	for i, tr := range tracks {
		if tr.Index < 0 {
			return fmt.Errorf("tracks[%d].index must be >= 0", i)
		}
		if seenIdx[tr.Index] {
			return fmt.Errorf("duplicate tracks index %d", tr.Index)
		}
		seenIdx[tr.Index] = true

		if tr.Disc != nil && *tr.Disc < 1 {
			return fmt.Errorf("tracks[%d].disc must be >= 1", i)
		}
		if tr.Track != nil && *tr.Track < 1 {
			return fmt.Errorf("tracks[%d].track must be >= 1", i)
		}
		if tr.DurationSec != nil && *tr.DurationSec < 0 {
			return fmt.Errorf("tracks[%d].durationSec must be >= 0", i)
		}
		if len(tr.Title) > maxTextFieldBytes {
			return fmt.Errorf("tracks[%d].title exceeds %d bytes", i, maxTextFieldBytes)
		}
		if len(tr.Artist) > maxTextFieldBytes {
			return fmt.Errorf("tracks[%d].artist exceeds %d bytes", i, maxTextFieldBytes)
		}
		if len(tr.Album) > maxTextFieldBytes {
			return fmt.Errorf("tracks[%d].album exceeds %d bytes", i, maxTextFieldBytes)
		}
		if len(tr.ISRC) > maxIDFieldBytes {
			return fmt.Errorf("tracks[%d].isrc exceeds %d bytes", i, maxIDFieldBytes)
		}
		if len(tr.Fingerprint) > maxFingerprintBytes {
			return fmt.Errorf("tracks[%d].fingerprint exceeds %d bytes", i, maxFingerprintBytes)
		}
		if id := strings.TrimSpace(tr.RecordingMBID); id != "" && !isValidUUID(id) {
			return fmt.Errorf("tracks[%d].recordingMbid must be a valid UUID", i)
		}
	}
	return nil
}

func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, ErrorResponse{
		Code:  code,
		Error: msg,
	})
}
