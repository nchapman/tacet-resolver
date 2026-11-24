package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nchapman/tacet-resolver/internal/resolver"
	"golang.org/x/time/rate"
)

type config struct {
	baseURL        string
	databaseURL    string
	apiKey         string
	scenarios      string
	concurrency    int
	duration       time.Duration
	warmup         time.Duration
	rps            float64
	timeout        time.Duration
	fixtures       int
	batchSize      int
	readyzInterval time.Duration
	maxErrorRate   float64
	jsonOutput     bool
	seed           uint64
}

type preparedRequest struct {
	scenario string
	path     string
	body     []byte
}

type fixtureSet struct {
	byScenario map[string][]preparedRequest
}

type sample struct {
	scenario   string
	latency    time.Duration
	statusCode int
	matched    bool
	errKind    string // "", "net", "timeout", "http_5xx", "http_429", "http_4xx", "decode"
}

type scenarioStats struct {
	Scenario    string  `json:"scenario"`
	Requests    int     `json:"requests"`
	RPS         float64 `json:"rps"`
	Errors      int     `json:"errors"`
	ErrorRate   float64 `json:"errorRate"`
	Timeouts    int     `json:"timeouts"`
	HTTP5xx     int     `json:"http5xx"`
	HTTP429     int     `json:"http429"`
	Matched     int     `json:"matched"`
	MatchRate   float64 `json:"matchRate"`
	MinMs       float64 `json:"minMs"`
	P50Ms       float64 `json:"p50Ms"`
	P90Ms       float64 `json:"p90Ms"`
	P95Ms       float64 `json:"p95Ms"`
	P99Ms       float64 `json:"p99Ms"`
	MaxMs       float64 `json:"maxMs"`
}

type readyzStats struct {
	Probes   int     `json:"probes"`
	Failures int     `json:"failures"`
	P50Ms    float64 `json:"p50Ms"`
	P95Ms    float64 `json:"p95Ms"`
	MaxMs    float64 `json:"maxMs"`
}

type report struct {
	URL         string          `json:"url"`
	Scenario    string          `json:"scenario"`
	Concurrency int             `json:"concurrency"`
	DurationSec float64         `json:"durationSec"`
	RPSLimit    float64         `json:"rpsLimit"`
	Overall     scenarioStats   `json:"overall"`
	ByScenario  []scenarioStats `json:"byScenario"`
	Readyz      *readyzStats    `json:"readyz,omitempty"`
}

type weightedScenario struct {
	name   string
	weight int
}

var mixedWeights = []weightedScenario{
	{name: "isrc", weight: 25},
	{name: "metadata", weight: 20},
	{name: "fingerprint", weight: 20},
	{name: "typo", weight: 10},
	{name: "album-upc", weight: 10},
	{name: "fp-batch", weight: 5},
	{name: "album-meta", weight: 5},
	{name: "album-fp", weight: 3},
	{name: "adversarial", weight: 2},
}

var allScenarios = []string{
	"isrc",
	"metadata",
	"typo",
	"fingerprint",
	"fp-batch",
	"album-upc",
	"album-meta",
	"album-fp",
	"adversarial",
}

func main() {
	cfg := parseFlags()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "stresstest: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() config {
	defaultDB := os.Getenv("DATABASE_URL")
	if defaultDB == "" {
		defaultDB = "postgres://tacet:tacet@127.0.0.1:5439/tacet_resolver?sslmode=disable"
	}

	var cfg config
	flag.StringVar(&cfg.baseURL, "url", "http://127.0.0.1:8090", "Resolver base URL")
	flag.StringVar(&cfg.databaseURL, "db", defaultDB, "Postgres connection URL for sampling real fixtures")
	flag.StringVar(&cfg.apiKey, "api-key", os.Getenv("API_KEY"), "Optional X-API-Key header")
	flag.StringVar(&cfg.scenarios, "scenario", "mixed", "Scenario to run: mixed, all, or comma-separated list ("+strings.Join(allScenarios, ",")+")")
	flag.IntVar(&cfg.concurrency, "concurrency", 16, "Number of concurrent worker goroutines")
	flag.DurationVar(&cfg.duration, "duration", 15*time.Second, "Measured load duration per run")
	flag.DurationVar(&cfg.warmup, "warmup", 2*time.Second, "Warmup duration before recording metrics")
	flag.Float64Var(&cfg.rps, "rps", 0, "Optional global requests/sec cap (0 = unlimited)")
	flag.DurationVar(&cfg.timeout, "timeout", 15*time.Second, "Per-request HTTP timeout")
	flag.IntVar(&cfg.fixtures, "fixtures", 200, "Number of real catalog fixtures to sample per scenario")
	flag.IntVar(&cfg.batchSize, "batch-size", 10, "Tracks per request for fp-batch scenario")
	flag.DurationVar(&cfg.readyzInterval, "readyz-interval", 100*time.Millisecond, "Background /v1/readyz probe interval (0 = disabled)")
	flag.Float64Var(&cfg.maxErrorRate, "max-error-rate", 0.01, "Exit non-zero if overall error rate exceeds this threshold")
	flag.BoolVar(&cfg.jsonOutput, "json", false, "Emit machine-readable JSON summary to stdout")
	flag.Uint64Var(&cfg.seed, "seed", uint64(time.Now().UnixNano()), "PRNG seed for reproducible request selection")
	flag.Parse()

	cfg.baseURL = strings.TrimRight(cfg.baseURL, "/")
	return cfg
}

func run(ctx context.Context, cfg config, stdout, stderr io.Writer) error {
	if cfg.concurrency < 1 {
		return fmt.Errorf("concurrency must be >= 1")
	}
	if cfg.duration <= 0 {
		return fmt.Errorf("duration must be > 0")
	}
	if cfg.fixtures < 1 {
		return fmt.Errorf("fixtures must be >= 1")
	}
	if cfg.batchSize < 1 || cfg.batchSize > 50 {
		return fmt.Errorf("batch-size must be in [1, 50]")
	}

	modes, neededFixtures, err := resolveScenarioPlan(cfg.scenarios)
	if err != nil {
		return err
	}

	client := newHTTPClient(cfg.concurrency, cfg.timeout)

	// Verify resolver is reachable before sampling Postgres.
	readyCtx, readyCancel := context.WithTimeout(ctx, 10*time.Second)
	err = checkReadyz(readyCtx, client, cfg.baseURL)
	readyCancel()
	if err != nil {
		return fmt.Errorf("resolver not ready at %s: %w", cfg.baseURL, err)
	}

	if !cfg.jsonOutput {
		fmt.Fprintf(stderr, "Sampling up to %d fixtures/scenario from Postgres (%s)...\n", cfg.fixtures, strings.Join(neededFixtures, ", "))
	}
	t0 := time.Now()
	fixCtx, fixCancel := context.WithTimeout(ctx, 60*time.Second)
	fixtures, err := loadFixtures(fixCtx, cfg.databaseURL, neededFixtures, cfg.fixtures, cfg.batchSize)
	fixCancel()
	if err != nil {
		return fmt.Errorf("load fixtures: %w", err)
	}
	if !cfg.jsonOutput {
		totalFix := 0
		for _, list := range fixtures.byScenario {
			totalFix += len(list)
		}
		fmt.Fprintf(stderr, "Loaded %d fixtures in %s.\n", totalFix, time.Since(t0).Round(time.Millisecond))
	}

	var reports []report
	failedThreshold := false

	for _, mode := range modes {
		picker, err := buildPicker(mode, fixtures)
		if err != nil {
			return err
		}
		if !cfg.jsonOutput {
			fmt.Fprintf(stderr, "\nRunning scenario=%s concurrency=%d warmup=%s duration=%s rps=%.0f...\n",
				mode, cfg.concurrency, cfg.warmup, cfg.duration, cfg.rps)
		}

		rep := executeRun(ctx, cfg, client, mode, picker)
		reports = append(reports, rep)
		if rep.Overall.ErrorRate > cfg.maxErrorRate {
			failedThreshold = true
		}

		if !cfg.jsonOutput {
			printReport(stdout, rep)
		}
	}

	if cfg.jsonOutput {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if len(reports) == 1 {
			if err := enc.Encode(reports[0]); err != nil {
				return err
			}
		} else {
			if err := enc.Encode(reports); err != nil {
				return err
			}
		}
	}

	if failedThreshold {
		return fmt.Errorf("overall error rate exceeded --max-error-rate=%.4f", cfg.maxErrorRate)
	}
	return nil
}

// resolveScenarioPlan parses --scenario into:
// - modes: list of benchmark runs to execute (e.g. ["mixed"] or each scenario in "all")
// - neededFixtures: deduplicated list of fixture types to sample from Postgres.
func resolveScenarioPlan(spec string) (modes []string, neededFixtures []string, err error) {
	spec = strings.TrimSpace(strings.ToLower(spec))
	if spec == "" || spec == "mixed" {
		return []string{"mixed"}, append([]string(nil), allScenarios...), nil
	}
	if spec == "all" {
		return append([]string(nil), allScenarios...), append([]string(nil), allScenarios...), nil
	}

	parts := strings.Split(spec, ",")
	seenMode := make(map[string]bool)
	seenFix := make(map[string]bool)
	for _, raw := range parts {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if name == "mixed" {
			if !seenMode[name] {
				seenMode[name] = true
				modes = append(modes, name)
			}
			for _, s := range allScenarios {
				if !seenFix[s] {
					seenFix[s] = true
					neededFixtures = append(neededFixtures, s)
				}
			}
			continue
		}
		if !slices.Contains(allScenarios, name) {
			return nil, nil, fmt.Errorf("unknown scenario %q (valid: mixed, all, %s)", name, strings.Join(allScenarios, ", "))
		}
		if !seenMode[name] {
			seenMode[name] = true
			modes = append(modes, name)
		}
		if !seenFix[name] {
			seenFix[name] = true
			neededFixtures = append(neededFixtures, name)
		}
	}
	if len(modes) == 0 {
		return nil, nil, fmt.Errorf("no scenarios specified")
	}
	return modes, neededFixtures, nil
}

func newHTTPClient(concurrency int, timeout time.Duration) *http.Client {
	poolSize := concurrency + 8
	if poolSize < 32 {
		poolSize = 32
	}
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        poolSize,
		MaxIdleConnsPerHost: poolSize,
		MaxConnsPerHost:     poolSize,
		IdleConnTimeout:     90 * time.Second,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}
}

func checkReadyz(ctx context.Context, client *http.Client, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/readyz", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET /v1/readyz returned %d", resp.StatusCode)
	}
	return nil
}

type requestPicker func(rng *rand.Rand) preparedRequest

func buildPicker(mode string, fixtures *fixtureSet) (requestPicker, error) {
	if mode != "mixed" {
		reqs := fixtures.byScenario[mode]
		if len(reqs) == 0 {
			return nil, fmt.Errorf("no fixtures available for scenario %q", mode)
		}
		return func(rng *rand.Rand) preparedRequest {
			return reqs[rng.IntN(len(reqs))]
		}, nil
	}

	var active []weightedScenario
	totalWeight := 0
	for _, ws := range mixedWeights {
		if len(fixtures.byScenario[ws.name]) > 0 {
			active = append(active, ws)
			totalWeight += ws.weight
		}
	}
	if totalWeight == 0 {
		return nil, fmt.Errorf("no fixtures available for mixed scenario")
	}

	return func(rng *rand.Rand) preparedRequest {
		r := rng.IntN(totalWeight)
		for _, ws := range active {
			if r < ws.weight {
				list := fixtures.byScenario[ws.name]
				return list[rng.IntN(len(list))]
			}
			r -= ws.weight
		}
		list := fixtures.byScenario[active[0].name]
		return list[rng.IntN(len(list))]
	}, nil
}

func executeRun(ctx context.Context, cfg config, client *http.Client, mode string, pick requestPicker) report {
	var limiter *rate.Limiter
	if cfg.rps > 0 {
		burst := int(math.Ceil(cfg.rps / 10))
		if burst < 1 {
			burst = 1
		}
		if burst > cfg.concurrency {
			burst = cfg.concurrency
		}
		limiter = rate.NewLimiter(rate.Limit(cfg.rps), burst)
	}

	// Warmup phase (unrecorded).
	if cfg.warmup > 0 {
		warmCtx, cancel := context.WithTimeout(ctx, cfg.warmup)
		runWorkers(warmCtx, cfg, client, pick, limiter, false)
		cancel()
	}

	// Measured phase + optional background /v1/readyz monitor.
	runCtx, cancel := context.WithTimeout(ctx, cfg.duration)
	defer cancel()

	var readyzDone chan readyzStats
	if cfg.readyzInterval > 0 {
		readyzDone = make(chan readyzStats, 1)
		go func() {
			readyzDone <- probeReadyz(runCtx, client, cfg.baseURL, cfg.readyzInterval)
		}()
	}

	started := time.Now()
	samples := runWorkers(runCtx, cfg, client, pick, limiter, true)
	elapsed := time.Since(started)

	var rz *readyzStats
	if readyzDone != nil {
		st := <-readyzDone
		rz = &st
	}

	return buildReport(cfg, mode, elapsed, samples, rz)
}

func runWorkers(ctx context.Context, cfg config, client *http.Client, pick requestPicker, limiter *rate.Limiter, record bool) []sample {
	perWorker := make([][]sample, cfg.concurrency)
	var wg sync.WaitGroup

	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(cfg.seed+uint64(workerID)*0x9e3779b97f4a7c15, uint64(workerID+1)))
			var local []sample
			if record {
				local = make([]sample, 0, 256)
			}

			for {
				if ctx.Err() != nil {
					break
				}
				if limiter != nil {
					if err := limiter.Wait(ctx); err != nil {
						break
					}
				}
				reqSpec := pick(rng)
				s, canceledByWindow := sendRequest(ctx, client, cfg.baseURL, cfg.apiKey, reqSpec)
				// Only drop a sample if our own test-window context canceled the HTTP call
				// mid-flight (never drop real server 504s or per-request HTTP timeouts).
				if canceledByWindow {
					break
				}
				if record {
					local = append(local, s)
				}
			}
			perWorker[workerID] = local
		}(w)
	}
	wg.Wait()

	if !record {
		return nil
	}
	total := 0
	for _, s := range perWorker {
		total += len(s)
	}
	out := make([]sample, 0, total)
	for _, s := range perWorker {
		out = append(out, s...)
	}
	return out
}

func sendRequest(ctx context.Context, client *http.Client, baseURL, apiKey string, spec preparedRequest) (sample, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+spec.path, bytes.NewReader(spec.body))
	if err != nil {
		return sample{scenario: spec.scenario, errKind: "net"}, false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}

	t0 := time.Now()
	resp, err := client.Do(req)
	lat := time.Since(t0)
	if err != nil {
		// If the run-window context itself ended before the per-request HTTP
		// client timeout fired, treat this as a clean window cutoff rather than
		// a server timeout error.
		if ctx.Err() != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) && lat < client.Timeout {
			return sample{}, true
		}
		kind := "net"
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			kind = "timeout"
		} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
			kind = "timeout"
		}
		return sample{scenario: spec.scenario, latency: lat, errKind: kind}, false
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if readErr != nil {
		if ctx.Err() != nil && (errors.Is(readErr, context.DeadlineExceeded) || errors.Is(readErr, context.Canceled)) && time.Since(t0) < client.Timeout {
			return sample{}, true
		}
		return sample{scenario: spec.scenario, latency: lat, statusCode: resp.StatusCode, errKind: "net"}, false
	}

	s := sample{
		scenario:   spec.scenario,
		latency:    lat,
		statusCode: resp.StatusCode,
	}

	switch {
	case resp.StatusCode == http.StatusGatewayTimeout:
		s.errKind = "timeout"
		return s, false
	case resp.StatusCode == http.StatusTooManyRequests:
		s.errKind = "http_429"
		return s, false
	case resp.StatusCode >= 500:
		s.errKind = "http_5xx"
		return s, false
	case resp.StatusCode >= 400:
		s.errKind = "http_4xx"
		return s, false
	}

	// Parse minimal match status for match-rate visibility.
	if spec.path == "/v1/resolve/album" {
		var ar struct {
			Matched bool `json:"matched"`
		}
		if err := json.Unmarshal(body, &ar); err != nil {
			s.errKind = "decode"
			return s, false
		}
		s.matched = ar.Matched
	} else {
		var tr struct {
			Tracks []struct {
				Matched bool `json:"matched"`
			} `json:"tracks"`
		}
		if err := json.Unmarshal(body, &tr); err != nil {
			s.errKind = "decode"
			return s, false
		}
		if len(tr.Tracks) > 0 {
			matchedAny := false
			for _, t := range tr.Tracks {
				if t.Matched {
					matchedAny = true
					break
				}
			}
			s.matched = matchedAny
		}
	}
	return s, false
}

func probeReadyz(ctx context.Context, client *http.Client, baseURL string, interval time.Duration) readyzStats {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var lats []time.Duration
	failures := 0

	probeOnce := func() {
		pCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		t0 := time.Now()
		err := checkReadyz(pCtx, client, baseURL)
		lat := time.Since(t0)
		if ctx.Err() != nil {
			return
		}
		lats = append(lats, lat)
		if err != nil {
			failures++
		}
	}

	probeOnce()
	for {
		select {
		case <-ctx.Done():
			return summarizeReadyz(lats, failures)
		case <-ticker.C:
			probeOnce()
		}
	}
}

func summarizeReadyz(lats []time.Duration, failures int) readyzStats {
	st := readyzStats{
		Probes:   len(lats),
		Failures: failures,
	}
	if len(lats) == 0 {
		return st
	}
	slices.Sort(lats)
	st.P50Ms = roundMs(percentile(lats, 0.50))
	st.P95Ms = roundMs(percentile(lats, 0.95))
	st.MaxMs = roundMs(lats[len(lats)-1])
	return st
}

func buildReport(cfg config, mode string, elapsed time.Duration, samples []sample, rz *readyzStats) report {
	byName := make(map[string][]sample)
	for _, s := range samples {
		byName[s.scenario] = append(byName[s.scenario], s)
	}

	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)

	breakdown := make([]scenarioStats, 0, len(names))
	for _, name := range names {
		breakdown = append(breakdown, summarizeSamples(name, byName[name], elapsed))
	}

	return report{
		URL:         cfg.baseURL,
		Scenario:    mode,
		Concurrency: cfg.concurrency,
		DurationSec: math.Round(elapsed.Seconds()*100) / 100,
		RPSLimit:    cfg.rps,
		Overall:     summarizeSamples("OVERALL", samples, elapsed),
		ByScenario:  breakdown,
		Readyz:      rz,
	}
}

func summarizeSamples(name string, samples []sample, elapsed time.Duration) scenarioStats {
	st := scenarioStats{
		Scenario: name,
		Requests: len(samples),
	}
	if len(samples) == 0 {
		return st
	}
	if elapsed > 0 {
		st.RPS = math.Round(float64(len(samples))/elapsed.Seconds()*10) / 10
	}

	lats := make([]time.Duration, 0, len(samples))
	for _, s := range samples {
		lats = append(lats, s.latency)
		if s.errKind != "" {
			st.Errors++
			switch s.errKind {
			case "timeout":
				st.Timeouts++
			case "http_5xx":
				st.HTTP5xx++
			case "http_429":
				st.HTTP429++
			}
		} else if s.matched {
			st.Matched++
		}
	}

	slices.Sort(lats)
	st.ErrorRate = math.Round(float64(st.Errors)/float64(len(samples))*10000) / 10000
	if okCount := len(samples) - st.Errors; okCount > 0 {
		st.MatchRate = math.Round(float64(st.Matched)/float64(okCount)*1000) / 1000
	}
	st.MinMs = roundMs(lats[0])
	st.P50Ms = roundMs(percentile(lats, 0.50))
	st.P90Ms = roundMs(percentile(lats, 0.90))
	st.P95Ms = roundMs(percentile(lats, 0.95))
	st.P99Ms = roundMs(percentile(lats, 0.99))
	st.MaxMs = roundMs(lats[len(lats)-1])
	return st
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func roundMs(d time.Duration) float64 {
	return math.Round(float64(d.Microseconds())/100.0) / 10.0
}

func printReport(w io.Writer, rep report) {
	fmt.Fprintf(w, "\n=== Stress Test Report: %s (concurrency=%d, duration=%.2fs) ===\n",
		rep.Scenario, rep.Concurrency, rep.DurationSec)

	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "SCENARIO\tREQS\tRPS\tERRS\tMATCH%\tp50\tp90\tp95\tp99\tmax")
	fmt.Fprintln(tw, "--------\t----\t---\t----\t------\t---\t---\t---\t---\t---")

	rows := rep.ByScenario
	if len(rows) > 1 {
		rows = append(append([]scenarioStats(nil), rows...), rep.Overall)
	}
	for _, r := range rows {
		fmt.Fprintf(tw, "%s\t%d\t%.1f\t%d\t%.1f%%\t%.1fms\t%.1fms\t%.1fms\t%.1fms\t%.1fms\n",
			r.Scenario, r.Requests, r.RPS, r.Errors, r.MatchRate*100,
			r.P50Ms, r.P90Ms, r.P95Ms, r.P99Ms, r.MaxMs)
	}
	_ = tw.Flush()

	if rep.Overall.Errors > 0 {
		fmt.Fprintf(w, "Errors breakdown: total=%d timeouts=%d http5xx=%d http429=%d\n",
			rep.Overall.Errors, rep.Overall.Timeouts, rep.Overall.HTTP5xx, rep.Overall.HTTP429)
	}
	if rep.Readyz != nil {
		fmt.Fprintf(w, "/v1/readyz probes: n=%d failures=%d p50=%.1fms p95=%.1fms max=%.1fms\n",
			rep.Readyz.Probes, rep.Readyz.Failures, rep.Readyz.P50Ms, rep.Readyz.P95Ms, rep.Readyz.MaxMs)
	}
}

// --- Fixture Sampling from PostgreSQL ---

func loadFixtures(ctx context.Context, databaseURL string, needed []string, limit, batchSize int) (*fixtureSet, error) {
	fs := &fixtureSet{byScenario: make(map[string][]preparedRequest)}

	needDB := false
	for _, s := range needed {
		if s != "adversarial" {
			needDB = true
			break
		}
	}

	if slices.Contains(needed, "adversarial") {
		fs.byScenario["adversarial"] = buildAdversarialFixtures()
	}
	if !needDB {
		return fs, nil
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	needSet := make(map[string]bool, len(needed))
	for _, s := range needed {
		needSet[s] = true
	}

	if needSet["isrc"] {
		reqs, err := sampleISRCFixtures(ctx, pool, limit)
		if err != nil {
			return nil, fmt.Errorf("sample isrc: %w", err)
		}
		fs.byScenario["isrc"] = reqs
	}

	if needSet["metadata"] || needSet["typo"] {
		metaReqs, typoReqs, err := sampleMetadataFixtures(ctx, pool, limit)
		if err != nil {
			return nil, fmt.Errorf("sample metadata: %w", err)
		}
		if needSet["metadata"] {
			fs.byScenario["metadata"] = metaReqs
		}
		if needSet["typo"] {
			fs.byScenario["typo"] = typoReqs
		}
	}

	var fpPool []fpSample
	if needSet["fingerprint"] || needSet["fp-batch"] || needSet["album-fp"] {
		fpLimit := limit
		if needSet["fp-batch"] && fpLimit < batchSize*10 {
			fpLimit = batchSize * 10
		}
		fpPool, err = sampleFingerprintRows(ctx, pool, fpLimit)
		if err != nil {
			return nil, fmt.Errorf("sample fingerprints: %w", err)
		}
		if needSet["fingerprint"] {
			fs.byScenario["fingerprint"] = buildFingerprintFixtures(fpPool, limit)
		}
		if needSet["fp-batch"] {
			fs.byScenario["fp-batch"] = buildFPBatchFixtures(fpPool, limit, batchSize)
		}
	}

	if needSet["album-upc"] || needSet["album-meta"] || needSet["album-fp"] {
		upcReqs, metaReqs, fpAlbumReqs, err := sampleAlbumFixtures(ctx, pool, limit, fpPool)
		if err != nil {
			return nil, fmt.Errorf("sample albums: %w", err)
		}
		if needSet["album-upc"] {
			fs.byScenario["album-upc"] = upcReqs
		}
		if needSet["album-meta"] {
			fs.byScenario["album-meta"] = metaReqs
		}
		if needSet["album-fp"] {
			fs.byScenario["album-fp"] = fpAlbumReqs
		}
	}

	return fs, nil
}

func marshalReq(scenario, path string, payload any) preparedRequest {
	b, err := json.Marshal(payload)
	if err != nil {
		panic(fmt.Sprintf("marshal %s fixture: %v", scenario, err))
	}
	return preparedRequest{scenario: scenario, path: path, body: b}
}

func sampleISRCFixtures(ctx context.Context, pool *pgxpool.Pool, limit int) ([]preparedRequest, error) {
	rows, err := pool.Query(ctx, `
		SELECT isrc FROM recording_isrcs TABLESAMPLE SYSTEM (0.5) LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []preparedRequest
	for rows.Next() {
		var isrc string
		if err := rows.Scan(&isrc); err != nil {
			return nil, err
		}
		out = append(out, marshalReq("isrc", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, ISRC: isrc}},
		}))
	}
	return out, rows.Err()
}

func sampleMetadataFixtures(ctx context.Context, pool *pgxpool.Pool, limit int) (meta, typo []preparedRequest, err error) {
	rows, err := pool.Query(ctx, `
		SELECT artist_name, title, COALESCE(duration_ms, 0)
		FROM recordings TABLESAMPLE SYSTEM (0.05)
		WHERE norm_artist <> ''
		  AND norm_artist <> 'various artists'
		  AND length(title) >= 6
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var artist, title string
		var durMs int
		if err := rows.Scan(&artist, &title, &durMs); err != nil {
			return nil, nil, err
		}
		var durSec *float64
		if durMs >= 1000 {
			v := math.Round(float64(durMs)/1000.0)
			durSec = &v
		}
		meta = append(meta, marshalReq("metadata", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, Artist: artist, Title: title, DurationSec: durSec}},
		}))
		typo = append(typo, marshalReq("typo", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, Artist: artist, Title: introduceTypo(title), DurationSec: durSec}},
		}))
	}
	return meta, typo, rows.Err()
}

type fpSample struct {
	durationSec float64
	encoded     string
}

func sampleFingerprintRows(ctx context.Context, pool *pgxpool.Pool, limit int) ([]fpSample, error) {
	rows, err := pool.Query(ctx, `
		SELECT duration_sec, fingerprint
		FROM acoustid_fingerprints TABLESAMPLE SYSTEM (0.05)
		WHERE duration_sec BETWEEN 120 AND 360
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]fpSample, 0, limit)
	for rows.Next() {
		var dur int
		var raw []byte
		if err := rows.Scan(&dur, &raw); err != nil {
			return nil, err
		}
		if len(raw) == 0 {
			continue
		}
		out = append(out, fpSample{
			durationSec: float64(dur),
			encoded:     base64.RawURLEncoding.EncodeToString(raw),
		})
	}
	return out, rows.Err()
}

func buildFingerprintFixtures(fps []fpSample, limit int) []preparedRequest {
	n := len(fps)
	if n > limit {
		n = limit
	}
	out := make([]preparedRequest, 0, n)
	for i := 0; i < n; i++ {
		dur := fps[i].durationSec
		out = append(out, marshalReq("fingerprint", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, DurationSec: &dur, Fingerprint: fps[i].encoded}},
		}))
	}
	return out
}

func buildFPBatchFixtures(fps []fpSample, limit, batchSize int) []preparedRequest {
	if len(fps) == 0 {
		return nil
	}
	numBatches := limit / 2
	if numBatches < 10 {
		numBatches = 10
	}
	out := make([]preparedRequest, 0, numBatches)
	for b := 0; b < numBatches; b++ {
		tracks := make([]resolver.TrackInput, batchSize)
		for i := 0; i < batchSize; i++ {
			fp := fps[(b*batchSize+i)%len(fps)]
			dur := fp.durationSec
			tracks[i] = resolver.TrackInput{
				Index:       i,
				DurationSec: &dur,
				Fingerprint: fp.encoded,
			}
		}
		out = append(out, marshalReq("fp-batch", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: tracks,
		}))
	}
	return out
}

func sampleAlbumFixtures(ctx context.Context, pool *pgxpool.Pool, limit int, fps []fpSample) (upcReqs, metaReqs, fpReqs []preparedRequest, err error) {
	rows, err := pool.Query(ctx, `
		SELECT mbid::text, barcode, title, artist_name
		FROM releases TABLESAMPLE SYSTEM (0.5)
		WHERE barcode <> ''
		  AND length(barcode) BETWEEN 12 AND 13
		  AND track_count BETWEEN 6 AND 14
		  AND norm_artist <> 'various artists'
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, nil, nil, err
	}

	type albumRow struct {
		mbid   string
		upc    string
		title  string
		artist string
	}
	var albums []albumRow
	for rows.Next() {
		var a albumRow
		if err := rows.Scan(&a.mbid, &a.upc, &a.title, &a.artist); err != nil {
			rows.Close()
			return nil, nil, nil, err
		}
		albums = append(albums, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, nil, err
	}
	if len(albums) == 0 {
		return nil, nil, nil, nil
	}

	mbids := make([]string, len(albums))
	for i, a := range albums {
		mbids[i] = a.mbid
	}

	tRows, err := pool.Query(ctx, `
		SELECT release_mbid::text, disc_num, track_num, title, COALESCE(duration_ms, 0)
		FROM tracks
		WHERE release_mbid = ANY($1::uuid[])
		ORDER BY release_mbid, disc_num, track_num
	`, mbids)
	if err != nil {
		return nil, nil, nil, err
	}
	defer tRows.Close()

	tracksByRelease := make(map[string][]resolver.TrackInput, len(albums))
	for tRows.Next() {
		var relID, title string
		var discNum, trackNum, durMs int
		if err := tRows.Scan(&relID, &discNum, &trackNum, &title, &durMs); err != nil {
			return nil, nil, nil, err
		}
		list := tracksByRelease[relID]
		d := max(1, discNum)
		t := max(1, trackNum)
		item := resolver.TrackInput{
			Index: len(list),
			Disc:  &d,
			Track: &t,
			Title: title,
		}
		if durMs >= 1000 {
			v := math.Round(float64(durMs) / 1000.0)
			item.DurationSec = &v
		}
		tracksByRelease[relID] = append(list, item)
	}
	if err := tRows.Err(); err != nil {
		return nil, nil, nil, err
	}

	fpIdx := 0
	for _, a := range albums {
		tracks := tracksByRelease[a.mbid]
		if len(tracks) == 0 {
			continue
		}
		upcReqs = append(upcReqs, marshalReq("album-upc", "/v1/resolve/album", resolver.AlbumResolveRequest{
			UPC:    a.upc,
			Artist: a.artist,
			Album:  a.title,
			Tracks: tracks,
		}))
		metaReqs = append(metaReqs, marshalReq("album-meta", "/v1/resolve/album", resolver.AlbumResolveRequest{
			Artist: a.artist,
			Album:  a.title,
			Tracks: tracks,
		}))
		if len(fps) > 0 {
			fpTracks := make([]resolver.TrackInput, len(tracks))
			copy(fpTracks, tracks)
			for i := range fpTracks {
				if i < 4 {
					fpTracks[i].Fingerprint = fps[fpIdx%len(fps)].encoded
					fpIdx++
				}
			}
			fpReqs = append(fpReqs, marshalReq("album-fp", "/v1/resolve/album", resolver.AlbumResolveRequest{
				Artist: a.artist,
				Album:  a.title,
				Tracks: fpTracks,
			}))
		}
	}
	return upcReqs, metaReqs, fpReqs, nil
}

func buildAdversarialFixtures() []preparedRequest {
	return []preparedRequest{
		marshalReq("adversarial", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, Title: "love"}},
		}),
		marshalReq("adversarial", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, Title: "intro"}},
		}),
		marshalReq("adversarial", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, Title: "untitled"}},
		}),
		marshalReq("adversarial", "/v1/resolve/album", resolver.AlbumResolveRequest{
			Album:  "Greatest Hits",
			Tracks: []resolver.TrackInput{{Index: 0, Title: "Track 1"}},
		}),
		marshalReq("adversarial", "/v1/resolve/album", resolver.AlbumResolveRequest{
			Artist: "Various Artists",
			Tracks: []resolver.TrackInput{{Index: 0, Title: "Track 1"}},
		}),
		marshalReq("adversarial", "/v1/resolve/tracks", resolver.TrackBatchResolveRequest{
			Tracks: []resolver.TrackInput{{Index: 0, Artist: "Various Artists", Title: "love"}},
		}),
	}
}

// introduceTypo deletes one interior rune from s to exercise fuzzy trigram search.
func introduceTypo(s string) string {
	runes := []rune(s)
	if len(runes) < 4 {
		return s
	}
	drop := len(runes) / 2
	for i := drop; i < len(runes)-1; i++ {
		if runes[i] != ' ' {
			drop = i
			break
		}
	}
	return string(append(runes[:drop], runes[drop+1:]...))
}
