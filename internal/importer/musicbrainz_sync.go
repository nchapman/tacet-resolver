package importer

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	defaultMusicBrainzDumpURL = "https://data.metabrainz.org/pub/musicbrainz/data/json-dumps"
	musicBrainzDumpSource     = "musicbrainz_json_dump"
)

// MusicBrainzSyncOptions controls automated weekly MusicBrainz JSON dump syncing.
type MusicBrainzSyncOptions struct {
	BaseURL    string // default https://data.metabrainz.org/pub/musicbrainz/data/json-dumps
	ScratchDir string // temp directory for downloaded .tar.xz files (deleted after each file)
	Force      bool   // re-import even if LATEST matches import_state watermark
}

// MusicBrainzSyncStats summarizes a completed mb-sync run.
type MusicBrainzSyncStats struct {
	DumpVersion     string
	Skipped         bool
	Artists         int64
	ReleaseGroups   int64
	Works           int64
	Releases        int64
	Recordings      int64
	BytesDownloaded int64
	Elapsed         time.Duration
}

// SyncLatestDump fetches LATEST from data.metabrainz.org, compares against the
// saved import_state watermark, and (when newer or Force is set) sequentially
// downloads, imports, and deletes artist.tar.xz, release.tar.xz, and
// recording.tar.xz without dropping secondary indexes (online zero-downtime
// upsert), followed by VACUUM (ANALYZE) on catalog tables.
func (imp *MusicBrainzImporter) SyncLatestDump(ctx context.Context, opts MusicBrainzSyncOptions) (MusicBrainzSyncStats, error) {
	start := time.Now()
	if opts.BaseURL == "" {
		opts.BaseURL = defaultMusicBrainzDumpURL
	}
	opts.BaseURL = strings.TrimRight(opts.BaseURL, "/")
	if opts.ScratchDir == "" {
		opts.ScratchDir = "/tmp/mb-sync"
	}

	client := newDumpHTTPClient()
	latest, err := fetchLatestDumpVersion(ctx, client, opts.BaseURL)
	if err != nil {
		return MusicBrainzSyncStats{}, fmt.Errorf("fetch LATEST: %w", err)
	}

	stats := MusicBrainzSyncStats{DumpVersion: latest}

	if !opts.Force {
		current, err := imp.getWatermark(ctx, musicBrainzDumpSource)
		if err != nil {
			return stats, fmt.Errorf("read watermark: %w", err)
		}
		if current == latest {
			stats.Skipped = true
			stats.Elapsed = time.Since(start)
			imp.logger.Info("MusicBrainz dump already up to date", "version", latest)
			return stats, nil
		}
	}

	if err := os.MkdirAll(opts.ScratchDir, 0o755); err != nil {
		return stats, fmt.Errorf("create scratch dir: %w", err)
	}
	workDir, err := os.MkdirTemp(opts.ScratchDir, "mb-sync-*")
	if err != nil {
		return stats, fmt.Errorf("create work dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	imp.logger.Info("starting MusicBrainz dump sync", "version", latest, "base_url", opts.BaseURL)

	steps := []struct {
		file   string
		ingest func(ctx context.Context, path string) (int64, error)
		dest   *int64
	}{
		{"artist.tar.xz", imp.ImportArtistsFile, &stats.Artists},
		{"release-group.tar.xz", imp.ImportReleaseGroupsFile, &stats.ReleaseGroups},
		{"work.tar.xz", imp.ImportWorksFile, &stats.Works},
		{"release.tar.xz", imp.ImportReleasesFile, &stats.Releases},
		{"recording.tar.xz", imp.ImportStandaloneRecordingsFile, &stats.Recordings},
	}

	for _, step := range steps {
		fileURL := fmt.Sprintf("%s/%s/%s", opts.BaseURL, latest, step.file)
		localPath := filepath.Join(workDir, step.file)

		imp.logger.Info("downloading MusicBrainz dump file", "file", step.file, "url", fileURL)
		nBytes, err := downloadDumpWithRetry(ctx, client, fileURL, localPath)
		if err != nil {
			return stats, fmt.Errorf("download %s: %w", step.file, err)
		}
		stats.BytesDownloaded += nBytes

		count, err := step.ingest(ctx, localPath)
		_ = os.Remove(localPath)
		if err != nil {
			return stats, fmt.Errorf("import %s: %w", step.file, err)
		}
		*step.dest = count
	}

	imp.logger.Info("running VACUUM (ANALYZE) on catalog tables")
	for _, tbl := range []string{
		"artists", "releases", "recordings", "tracks", "recording_isrcs",
		"release_groups", "works", "artist_details", "release_details",
		"entity_artists", "credits", "artist_relations", "release_labels",
		"recording_works", "recording_relations", "entity_places", "recording_tags",
	} {
		if _, err := imp.pool.Exec(ctx, "VACUUM (ANALYZE) "+tbl); err != nil {
			return stats, fmt.Errorf("vacuum analyze %s: %w", tbl, err)
		}
	}

	if err := imp.setWatermark(ctx, musicBrainzDumpSource, latest); err != nil {
		return stats, fmt.Errorf("save watermark: %w", err)
	}

	stats.Elapsed = time.Since(start)
	return stats, nil
}

func (imp *MusicBrainzImporter) getWatermark(ctx context.Context, source string) (string, error) {
	var wm string
	err := imp.pool.QueryRow(ctx, `SELECT watermark FROM import_state WHERE source = $1`, source).Scan(&wm)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		}
		return "", err
	}
	return wm, nil
}

func (imp *MusicBrainzImporter) setWatermark(ctx context.Context, source, watermark string) error {
	_, err := imp.pool.Exec(ctx, `
		INSERT INTO import_state (source, watermark, updated_at)
		VALUES ($1, $2, now())
		ON CONFLICT (source) DO UPDATE SET
			watermark  = EXCLUDED.watermark,
			updated_at = now()
	`, source, watermark)
	return err
}

func newDumpHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   15 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     false,
			TLSNextProto:          make(map[string]func(string, *tls.Conn) http.RoundTripper),
			ResponseHeaderTimeout: 30 * time.Second,
			IdleConnTimeout:       60 * time.Second,
		},
	}
}

func fetchLatestDumpVersion(ctx context.Context, client *http.Client, baseURL string) (string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, baseURL+"/LATEST", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", acoustIDUserAgent)

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d from %s/LATEST", resp.StatusCode, baseURL)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256))
	if err != nil {
		return "", err
	}
	ver := strings.TrimSpace(string(body))
	if ver == "" || strings.ContainsAny(ver, "/\\ \t\r\n") {
		return "", fmt.Errorf("invalid LATEST dump version %q", ver)
	}
	return ver, nil
}

func downloadDumpWithRetry(ctx context.Context, client *http.Client, url, destPath string) (int64, error) {
	const maxAttempts = 8
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		n, err := downloadDumpOnce(ctx, client, url, destPath)
		if err == nil {
			return n, nil
		}
		lastErr = err
		if tr, ok := client.Transport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
		if attempt < maxAttempts {
			backoff := min(time.Duration(attempt*attempt)*2*time.Second, 30*time.Second)
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(backoff):
			}
		}
	}
	_ = os.Remove(destPath + ".part")
	return 0, fmt.Errorf("after %d attempts: %w", maxAttempts, lastErr)
}

func downloadDumpOnce(ctx context.Context, client *http.Client, url, destPath string) (int64, error) {
	dlCtx, cancel := context.WithTimeout(ctx, 2*time.Hour)
	defer cancel()

	tmpPath := destPath + ".part"
	var existingBytes int64
	if st, err := os.Stat(tmpPath); err == nil && st.Size() > 0 {
		existingBytes = st.Size()
	}

	req, err := http.NewRequestWithContext(dlCtx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", acoustIDUserAgent)
	if existingBytes > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", existingBytes))
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	var (
		f        *os.File
		expected int64
	)
	switch {
	case resp.StatusCode == http.StatusPartialContent && existingBytes > 0:
		f, err = os.OpenFile(tmpPath, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return 0, err
		}
		if resp.ContentLength > 0 {
			expected = existingBytes + resp.ContentLength
		}
	case resp.StatusCode == http.StatusOK:
		existingBytes = 0
		f, err = os.Create(tmpPath)
		if err != nil {
			return 0, err
		}
		if resp.ContentLength > 0 {
			expected = resp.ContentLength
		}
	case resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && existingBytes > 0:
		// Server rejected our Range offset (stale or already complete); reset and retry cleanly.
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("HTTP 416 range mismatch for %s at offset %d", url, existingBytes)
	default:
		return 0, fmt.Errorf("HTTP %d downloading %s", resp.StatusCode, url)
	}

	n, copyErr := io.Copy(f, resp.Body)
	closeErr := f.Close()
	totalBytes := existingBytes + n
	if copyErr != nil {
		// Keep .part on disk so the next attempt can resume via HTTP Range.
		return 0, copyErr
	}
	if closeErr != nil {
		return 0, closeErr
	}
	if expected > 0 && totalBytes != expected {
		return 0, fmt.Errorf("truncated download: got %d bytes, expected %d", totalBytes, expected)
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return 0, err
	}
	return totalBytes, nil
}
