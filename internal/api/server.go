// Package api implements the chi HTTP server for the Tacet Metadata Resolver OpenAPI 3.1 spec.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"golang.org/x/time/rate"

	"github.com/nchapman/tacet-resolver/internal/resolver"
)

const (
	maxRequestBodyBytes = 8 << 20 // 8 MiB
	maxAlbumTracks      = 250
	maxBatchTracks      = 50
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
	Logger         *slog.Logger
}

// ErrorResponse matches the OpenAPI ErrorResponse schema.
type ErrorResponse struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

// Server wraps the chi router and resolver backend.
type Server struct {
	router   chi.Router
	resolver Resolver
	version  string
	logger   *slog.Logger
	limiter  *rate.Limiter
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

	var limiter *rate.Limiter
	if cfg.RateLimitRPS > 0 {
		burst := cfg.RateLimitBurst
		if burst <= 0 {
			burst = max(1, int(cfg.RateLimitRPS))
		}
		limiter = rate.NewLimiter(rate.Limit(cfg.RateLimitRPS), burst)
	}

	s := &Server{
		resolver: res,
		version:  version,
		logger:   logger,
		limiter:  limiter,
	}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(s.slogMiddleware)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(30 * time.Second))

	r.Route("/v1", func(r chi.Router) {
		r.Get("/health", s.handleHealth)

		r.Group(func(r chi.Router) {
			if s.limiter != nil {
				r.Use(s.rateLimitMiddleware)
			}
			r.Post("/resolve/album", s.handleResolveAlbum)
			r.Post("/resolve/tracks", s.handleResolveTracks)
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

func (s *Server) handleResolveAlbum(w http.ResponseWriter, r *http.Request) {
	var req resolver.AlbumResolveRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if err := validateAlbumRequest(req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	resp, err := s.resolver.ResolveAlbum(r.Context(), req)
	if err != nil {
		s.logger.Error("resolve album failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to resolve album")
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleResolveTracks(w http.ResponseWriter, r *http.Request) {
	var req resolver.TrackBatchResolveRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if err := validateTrackBatchRequest(req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	resp, err := s.resolver.ResolveTracks(r.Context(), req)
	if err != nil {
		s.logger.Error("resolve tracks failed", "error", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to resolve tracks")
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.limiter.Allow() {
			w.Header().Set("Retry-After", strconv.Itoa(1))
			writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded; retry shortly")
			return
		}
		next.ServeHTTP(w, r)
	})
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

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("request body is required")
		}
		return fmt.Errorf("invalid JSON payload: %w", err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func validateAlbumRequest(req resolver.AlbumResolveRequest) error {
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
	}
	return nil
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
