package fpindex

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientSearchAndBatchUpdate(t *testing.T) {
	var gotPath string
	var gotChanges int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/_health":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut && r.URL.Path == "/main":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/main/_update":
			var body struct {
				Changes []Change `json:"changes"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			gotChanges = len(body.Changes)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"version":1}`))
		case r.Method == http.MethodPost && r.URL.Path == "/main/_search":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"results":[{"id":42,"score":18},{"id":7,"score":11}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "main")
	ctx := context.Background()

	if err := client.Health(ctx); err != nil {
		t.Fatalf("Health: %v", err)
	}
	if err := client.EnsureIndex(ctx); err != nil {
		t.Fatalf("EnsureIndex: %v", err)
	}
	if err := client.BatchUpdate(ctx, []Change{
		{Insert: &InsertOp{ID: 42, Hashes: []uint32{1, 2, 3}}},
	}); err != nil {
		t.Fatalf("BatchUpdate: %v", err)
	}
	if gotChanges != 1 {
		t.Fatalf("expected 1 change, got %d", gotChanges)
	}

	hits, err := client.Search(ctx, []uint32{1, 2, 3}, 10)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if gotPath != "/main/_search" {
		t.Fatalf("unexpected search path %q", gotPath)
	}
	if len(hits) != 2 || hits[0].ID != 42 || hits[0].Score != 18 {
		t.Fatalf("unexpected hits: %+v", hits)
	}
}
