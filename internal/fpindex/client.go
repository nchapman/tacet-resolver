// Package fpindex provides an HTTP client for self-hosted acoustid-index
// (ghcr.io/acoustid/acoustid-index).
package fpindex

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// SearchHit represents a candidate fingerprint returned by acoustid-index.
type SearchHit struct {
	ID    int64 `json:"id"`
	Score int   `json:"score"`
}

// Change represents a single insert or delete operation in a batch _update call.
type Change struct {
	Insert *InsertOp `json:"insert,omitempty"`
	Delete *DeleteOp `json:"delete,omitempty"`
}

// InsertOp inserts or updates a fingerprint's hash set in acoustid-index.
type InsertOp struct {
	ID     uint32   `json:"id"`
	Hashes []uint32 `json:"hashes"`
}

// DeleteOp removes a fingerprint from acoustid-index.
type DeleteOp struct {
	ID uint32 `json:"id"`
}

// Client talks to an acoustid-index HTTP server.
type Client struct {
	baseURL    string
	indexName  string
	httpClient *http.Client
}

// NewClient creates a new acoustid-index client with a pooled HTTP transport
// sized for concurrent fingerprint lookups.
func NewClient(baseURL, indexName string) *Client {
	if indexName == "" {
		indexName = "main"
	}
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxConnsPerHost:       32,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	}
	return &Client{
		baseURL:   strings.TrimRight(baseURL, "/"),
		indexName: indexName,
		httpClient: &http.Client{
			Timeout:   10 * time.Second,
			Transport: transport,
		},
	}
}

// Health checks process liveness via GET /_health.
func (c *Client) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/_health", nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("fpindex health: status %d", resp.StatusCode)
	}
	return nil
}

// DeleteIndex deletes the configured index via DELETE /:index (used before a full re-sync).
func (c *Client) DeleteIndex(ctx context.Context) error {
	url := fmt.Sprintf("%s/%s", c.baseURL, c.indexName)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("fpindex delete index: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("fpindex delete index HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}

// EnsureIndex idempotently creates the configured index via PUT /:index.
func (c *Client) EnsureIndex(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/"+c.indexName, bytes.NewReader([]byte(`{}`)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("fpindex ensure index %q: status %d: %s", c.indexName, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// Search queries the inverted index for fingerprint IDs matching the given query hashes.
func (c *Client) Search(ctx context.Context, hashes []uint32, limit int) ([]SearchHit, error) {
	if len(hashes) == 0 {
		return nil, nil
	}
	if limit <= 0 {
		limit = 20
	}

	payload := struct {
		Query []uint32 `json:"query"`
		Limit int      `json:"limit"`
	}{
		Query: hashes,
		Limit: limit,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	searchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	url := fmt.Sprintf("%s/%s/_search", c.baseURL, c.indexName)
	req, err := http.NewRequestWithContext(searchCtx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fpindex search: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusServiceUnavailable {
		// Index not yet created or still loading: degrade gracefully to no hits.
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("fpindex search: status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var out struct {
		Results []SearchHit `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("fpindex decode search response: %w", err)
	}
	return out.Results, nil
}

// BatchUpdate submits a batch of inserts/deletes via POST /:index/_update,
// retrying transient connection resets/EOFs (e.g. during acoustid-index segment
// merges or restarts).
func (c *Client) BatchUpdate(ctx context.Context, changes []Change) error {
	if len(changes) == 0 {
		return nil
	}
	payload := struct {
		Changes []Change `json:"changes"`
	}{Changes: changes}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	url := fmt.Sprintf("%s/%s/_update", c.baseURL, c.indexName)
	var lastErr error
	for attempt := 1; attempt <= 15; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")

		resp, err := c.httpClient.Do(req)
		if err == nil {
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				_ = resp.Body.Close()
				return nil
			}
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("fpindex batch update: status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				return lastErr
			}
		} else {
			lastErr = fmt.Errorf("fpindex batch update: %w", err)
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
		delay := time.Duration(attempt*2) * time.Second
		if delay > 10*time.Second {
			delay = 10 * time.Second
		}
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return lastErr
}
