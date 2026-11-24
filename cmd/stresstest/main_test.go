package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestResolveScenarioPlan(t *testing.T) {
	modes, needed, err := resolveScenarioPlan("mixed")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(modes) != 1 || modes[0] != "mixed" {
		t.Fatalf("expected [mixed], got %v", modes)
	}
	if len(needed) != len(allScenarios) {
		t.Fatalf("expected %d needed fixtures, got %d", len(allScenarios), len(needed))
	}

	modes, needed, err = resolveScenarioPlan("isrc,fingerprint,isrc")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(modes) != 2 || modes[0] != "isrc" || modes[1] != "fingerprint" {
		t.Fatalf("expected deduplicated [isrc fingerprint], got %v", modes)
	}
	if len(needed) != 2 {
		t.Fatalf("expected 2 needed fixtures, got %v", needed)
	}

	if _, _, err := resolveScenarioPlan("bogus"); err == nil {
		t.Fatalf("expected error for unknown scenario")
	}
}

func TestPercentileAndIntroduceTypo(t *testing.T) {
	sorted := []time.Duration{
		1 * time.Millisecond,
		2 * time.Millisecond,
		3 * time.Millisecond,
		4 * time.Millisecond,
		10 * time.Millisecond,
	}
	if got := percentile(sorted, 0.50); got != 3*time.Millisecond {
		t.Fatalf("p50 = %v, want 3ms", got)
	}
	if got := percentile(sorted, 0.99); got != 10*time.Millisecond {
		t.Fatalf("p99 = %v, want 10ms", got)
	}

	if got := introduceTypo("Paranoid"); len([]rune(got)) != len([]rune("Paranoid"))-1 {
		t.Fatalf("expected 1 rune deleted, got %q", got)
	}
	if got := introduceTypo("Hi"); got != "Hi" {
		t.Fatalf("expected short string unchanged, got %q", got)
	}
}

func TestRunAdversarialAgainstMockServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/readyz":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		case "/v1/resolve/tracks":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"tracks":[{"index":0,"matched":true}]}`))
		case "/v1/resolve/album":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"matched":false,"tracks":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config{
		baseURL:        srv.URL,
		scenarios:      "adversarial",
		concurrency:    4,
		duration:       250 * time.Millisecond,
		warmup:         50 * time.Millisecond,
		timeout:        2 * time.Second,
		fixtures:       10,
		batchSize:      5,
		readyzInterval: 50 * time.Millisecond,
		maxErrorRate:   0.01,
		jsonOutput:     true,
		seed:           42,
	}

	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), cfg, &stdout, &stderr); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	var rep report
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, stdout.String())
	}
	if rep.Overall.Requests == 0 {
		t.Fatalf("expected >0 requests recorded")
	}
	if rep.Overall.Errors != 0 {
		t.Fatalf("expected 0 errors, got %d", rep.Overall.Errors)
	}
	if rep.Readyz == nil || rep.Readyz.Probes == 0 || rep.Readyz.Failures != 0 {
		t.Fatalf("unexpected readyz stats: %+v", rep.Readyz)
	}
}
