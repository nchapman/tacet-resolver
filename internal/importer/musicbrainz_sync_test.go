package importer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestFetchLatestDumpVersion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/LATEST":
			_, _ = w.Write([]byte("20261122-001001\n"))
		case "/bad/LATEST":
			_, _ = w.Write([]byte("../evil\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ver, err := fetchLatestDumpVersion(context.Background(), srv.Client(), srv.URL)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ver != "20261122-001001" {
		t.Fatalf("got %q, want 20261122-001001", ver)
	}

	if _, err := fetchLatestDumpVersion(context.Background(), srv.Client(), srv.URL+"/bad"); err == nil {
		t.Fatalf("expected error for path-traversal LATEST value")
	}
}

func TestDownloadFileWithRetry(t *testing.T) {
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts == 1 {
			http.Error(w, "transient", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("hello dump"))
	}))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "artist.tar.xz")
	n, err := downloadDumpWithRetry(context.Background(), srv.Client(), srv.URL+"/artist.tar.xz", dest)
	if err != nil {
		t.Fatalf("download failed: %v", err)
	}
	if n != int64(len("hello dump")) {
		t.Fatalf("got %d bytes, want %d", n, len("hello dump"))
	}
	data, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(data) != "hello dump" {
		t.Fatalf("got %q, want %q", string(data), "hello dump")
	}
}
