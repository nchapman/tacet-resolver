package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/nchapman/tacet-resolver/internal/api"
	"github.com/nchapman/tacet-resolver/internal/db"
	"github.com/nchapman/tacet-resolver/internal/fpindex"
	"github.com/nchapman/tacet-resolver/internal/resolver"
)

var version = "dev"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	databaseURL := os.Getenv("DATABASE_URL")
	maxConns := int32(envInt("DB_MAX_CONNS", 32))
	minConns := int32(envInt("DB_MIN_CONNS", 4))
	stmtTimeoutMs := envInt("DB_STATEMENT_TIMEOUT_MS", 5000)

	pool, err := db.ConnectWithOptions(ctx, databaseURL, db.PoolOptions{
		MaxConns:         maxConns,
		MinConns:         minConns,
		MaxConnLifetime:  30 * time.Minute,
		StatementTimeout: time.Duration(stmtTimeoutMs) * time.Millisecond,
	})
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if os.Getenv("AUTO_MIGRATE") == "true" {
		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("database migration failed", "error", err)
			os.Exit(1)
		}
		logger.Info("database migrations applied")
	}

	var fpClient resolver.FingerprintIndex
	if fpURL := os.Getenv("FPINDEX_URL"); fpURL != "" {
		idxName := envOrDefault("FPINDEX_NAME", "main")
		c := fpindex.NewClient(fpURL, idxName)
		if err := c.EnsureIndex(ctx); err != nil {
			logger.Warn("fpindex ensure index failed; fingerprint search will retry on demand", "error", err)
		}
		fpClient = c
		logger.Info("acoustid-index configured", "url", fpURL, "index", idxName)
	}

	store := resolver.NewPostgresStore(pool)
	engine := resolver.NewEngine(store, fpClient, logger)

	rps, _ := strconv.ParseFloat(os.Getenv("RATE_LIMIT_RPS"), 64)
	burst, _ := strconv.Atoi(os.Getenv("RATE_LIMIT_BURST"))

	srv := api.NewServer(engine, api.Config{
		Version:        version,
		RateLimitRPS:   rps,
		RateLimitBurst: burst,
		TrustProxy:     os.Getenv("TRUST_PROXY") == "true",
		APIKey:         os.Getenv("API_KEY"),
		ReadinessCheck: store.Ping,
		Logger:         logger,
	})

	listenAddr := envOrDefault("LISTEN_ADDR", ":8080")
	httpSrv := &http.Server{
		Addr:              listenAddr,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      35 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting tacet-resolver", "addr", listenAddr, "version", version)
		errCh <- httpSrv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down server")
		shutCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			logger.Error("server shutdown error", "error", err)
		}
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return fallback
}
