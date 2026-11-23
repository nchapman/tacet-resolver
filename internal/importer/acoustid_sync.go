package importer

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nchapman/tacet-resolver/internal/chromaprint"
)

const acoustIDUserAgent = "tacet-resolver/1.0"

// AcoustIDSyncOptions controls two-phase rolling-window syncing directly from
// https://data.acoustid.org/.
type AcoustIDSyncOptions struct {
	BaseURL             string
	FromDate            string // optional YYYY-MM-DD (inclusive)
	ToDate              string // optional YYYY-MM-DD (inclusive)
	MaxPerTrack         int    // top fingerprints to keep per AcoustID track_id (default 1)
	MaxPerRecording     int    // top AcoustID track_ids to keep per MB recording (default 3)
	DownloadConcurrency int    // rolling prefetch window (default 4)
	ScratchDir          string // temp directory for downloaded files (deleted after each file)
	SyncFPIndex         bool   // push newly imported fingerprints to acoustid-index
	IgnoreWatermarks    bool   // process [FromDate, ToDate] even if watermarks are ahead
}

// AcoustIDSyncStats summarizes a completed acoustid-sync run.
type AcoustIDSyncStats struct {
	MBIDFiles       int
	TrackFPFiles    int
	FPFiles         int
	BytesDownloaded int64
	KeepSetSize     int64
	RawFPSeen       int64
	KeptFPWritten   int64
	Elapsed         time.Duration
}

type acoustIDIndexEntry struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

type remoteDumpFile struct {
	Date string // YYYY-MM-DD
	Name string // e.g. 2026-10-01-fingerprint-update.jsonl.gz
	URL  string
	Size int64
}

// SyncFromRemote runs the two-phase AcoustID sync directly against data.acoustid.org:
//  1. Download & ingest track_mbid-update files (deleting each file immediately).
//  2. Download & ingest track_fingerprint-update files (deleting each file immediately).
//  3. Materialize the pruned keep-set (top MaxPerTrack per track_id, top MaxPerRecording per recording_mbid).
//  4. Download & stream-filter fingerprint-update files against the keep-set (deleting each file immediately).
//  5. Optionally sync newly imported fingerprints to acoustid-index.
func (imp *AcoustIDImporter) SyncFromRemote(ctx context.Context, opts AcoustIDSyncOptions) (AcoustIDSyncStats, error) {
	started := time.Now()
	if opts.BaseURL == "" {
		opts.BaseURL = "https://data.acoustid.org"
	}
	opts.BaseURL = strings.TrimRight(opts.BaseURL, "/")
	if opts.MaxPerTrack <= 0 {
		opts.MaxPerTrack = 1
	}
	if opts.MaxPerRecording <= 0 {
		opts.MaxPerRecording = 3
	}
	if opts.DownloadConcurrency <= 0 {
		opts.DownloadConcurrency = 4
	}
	if opts.ScratchDir == "" {
		opts.ScratchDir = filepath.Join(os.TempDir(), "acoustid-sync")
	}
	if err := os.MkdirAll(opts.ScratchDir, 0o755); err != nil {
		return AcoustIDSyncStats{}, fmt.Errorf("create scratch dir %s: %w", opts.ScratchDir, err)
	}

	// Use HTTP/1.1 with short ResponseHeaderTimeout so a single stalled
	// Cloudflare/origin socket cannot wedge all concurrent prefetch workers
	// via shared HTTP/2 multiplexing.
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		IdleConnTimeout:       60 * time.Second,
		MaxIdleConnsPerHost:   opts.DownloadConcurrency * 2,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          make(map[string]func(string, *tls.Conn) http.RoundTripper),
	}
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Minute,
	}

	mbidFiles, tfpFiles, fpFiles, err := discoverAcoustIDFiles(ctx, httpClient, opts.BaseURL, opts.FromDate, opts.ToDate)
	if err != nil {
		return AcoustIDSyncStats{}, err
	}

	var stats AcoustIDSyncStats
	imp.logger.Info("discovered remote acoustid dump files",
		"from", opts.FromDate,
		"to", opts.ToDate,
		"track_mbid_files", len(mbidFiles),
		"track_fingerprint_files", len(tfpFiles),
		"fingerprint_files", len(fpFiles),
	)

	// Phase 1: track_mbid-update
	mbidWM := ""
	if !opts.IgnoreWatermarks {
		mbidWM, _ = imp.getWatermark(ctx, "acoustid_track_mbid")
	}
	mbidQueue := filterAfterWatermark(mbidFiles, mbidWM)
	if len(mbidQueue) > 0 {
		dlBytes, err := processRollingFiles(ctx, httpClient, opts.ScratchDir, opts.DownloadConcurrency, mbidQueue, func(f remoteDumpFile, localPath string) error {
			n, err := imp.importTrackMBIDFile(ctx, localPath)
			if err != nil {
				return err
			}
			if !opts.IgnoreWatermarks {
				if err := imp.setWatermark(ctx, "acoustid_track_mbid", f.Name); err != nil {
					return err
				}
			}
			stats.MBIDFiles++
			if stats.MBIDFiles%25 == 0 || stats.MBIDFiles == len(mbidQueue) {
				imp.logger.Info("phase 1: track_mbid progress", "done", stats.MBIDFiles, "total", len(mbidQueue), "last_file", f.Name, "last_rows", n)
			}
			return nil
		})
		stats.BytesDownloaded += dlBytes
		if err != nil {
			return stats, fmt.Errorf("phase 1 track_mbid: %w", err)
		}
	}

	// Phase 2: track_fingerprint-update
	tfpWM := ""
	if !opts.IgnoreWatermarks {
		tfpWM, _ = imp.getWatermark(ctx, "acoustid_track_fingerprint")
	}
	tfpQueue := filterAfterWatermark(tfpFiles, tfpWM)
	if len(tfpQueue) > 0 {
		dlBytes, err := processRollingFiles(ctx, httpClient, opts.ScratchDir, opts.DownloadConcurrency, tfpQueue, func(f remoteDumpFile, localPath string) error {
			n, err := imp.importTrackFingerprintFile(ctx, localPath)
			if err != nil {
				return err
			}
			if !opts.IgnoreWatermarks {
				if err := imp.setWatermark(ctx, "acoustid_track_fingerprint", f.Name); err != nil {
					return err
				}
			}
			stats.TrackFPFiles++
			if stats.TrackFPFiles%25 == 0 || stats.TrackFPFiles == len(tfpQueue) {
				imp.logger.Info("phase 2: track_fingerprint progress", "done", stats.TrackFPFiles, "total", len(tfpQueue), "last_file", f.Name, "last_rows", n)
			}
			return nil
		})
		stats.BytesDownloaded += dlBytes
		if err != nil {
			return stats, fmt.Errorf("phase 2 track_fingerprint: %w", err)
		}
	}

	// Phase 3: Compute keep-set in Postgres before touching fingerprint-update files.
	// When resuming Phase 4 with no new track_mbid/track_fingerprint files, reuse
	// the existing keep-set table if already populated.
	var keepSize int64
	if stats.MBIDFiles == 0 && stats.TrackFPFiles == 0 {
		_ = imp.pool.QueryRow(ctx, `SELECT count(*) FROM acoustid_keep_fingerprints`).Scan(&keepSize)
	}
	if keepSize == 0 {
		keepSize, err = imp.buildKeepSetTable(ctx, opts.MaxPerTrack, opts.MaxPerRecording)
		if err != nil {
			return stats, fmt.Errorf("build keep-set: %w", err)
		}
		imp.logger.Info("phase 3: computed pruned fingerprint keep-set",
			"keep_set_size", keepSize,
			"max_per_track", opts.MaxPerTrack,
			"max_per_recording", opts.MaxPerRecording,
		)
	} else {
		imp.logger.Info("phase 3: reusing existing fingerprint keep-set", "keep_set_size", keepSize)
	}
	stats.KeepSetSize = keepSize

	// Phase 4: Rolling download + keep-set-filtered ingestion of fingerprint-update files.
	fpWM := ""
	if !opts.IgnoreWatermarks {
		fpWM, _ = imp.getWatermark(ctx, "acoustid_fingerprint")
	}
	fpQueue := filterAfterWatermark(fpFiles, fpWM)
	if len(fpQueue) > 0 {
		dlBytes, err := processRollingFiles(ctx, httpClient, opts.ScratchDir, opts.DownloadConcurrency, fpQueue, func(f remoteDumpFile, localPath string) error {
			seen, kept, err := imp.importFingerprintFileKeepSet(ctx, localPath)
			if err != nil {
				return err
			}
			if !opts.IgnoreWatermarks {
				if err := imp.setWatermark(ctx, "acoustid_fingerprint", f.Name); err != nil {
					return err
				}
			}
			stats.FPFiles++
			stats.RawFPSeen += seen
			stats.KeptFPWritten += kept
			if stats.FPFiles%10 == 0 || stats.FPFiles == len(fpQueue) {
				pct := 0.0
				if stats.RawFPSeen > 0 {
					pct = 100.0 * float64(stats.KeptFPWritten) / float64(stats.RawFPSeen)
				}
				imp.logger.Info("phase 4: fingerprint progress",
					"done", stats.FPFiles,
					"total", len(fpQueue),
					"last_file", f.Name,
					"raw_seen", stats.RawFPSeen,
					"kept", stats.KeptFPWritten,
					"keep_pct", fmt.Sprintf("%.1f%%", pct),
				)
			}
			return nil
		})
		stats.BytesDownloaded += dlBytes
		if err != nil {
			return stats, fmt.Errorf("phase 4 fingerprint: %w", err)
		}
	}

	if opts.MBIDFilesUpdated(stats) {
		if err := imp.refreshFingerprintMBIDs(ctx); err != nil {
			return stats, fmt.Errorf("refresh fingerprint mbids: %w", err)
		}
	}

	if opts.SyncFPIndex && imp.fpClient != nil {
		if err := imp.SyncIndex(ctx, false); err != nil {
			return stats, fmt.Errorf("sync fpindex: %w", err)
		}
	}

	stats.Elapsed = time.Since(started)
	return stats, nil
}

func (o AcoustIDSyncOptions) MBIDFilesUpdated(s AcoustIDSyncStats) bool {
	return s.MBIDFiles > 0
}

// buildKeepSetTable materializes the exact winning fingerprint_ids from
// acoustid_track_mbids + acoustid_track_fingerprints into an unlogged staging
// table so Phase 4 can discard ~85-90% of incoming fingerprints on the fly.
func (imp *AcoustIDImporter) buildKeepSetTable(ctx context.Context, maxPerTrack, maxPerRecording int) (int64, error) {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `
		CREATE UNLOGGED TABLE IF NOT EXISTS acoustid_keep_fingerprints (
			fingerprint_id  BIGINT PRIMARY KEY,
			track_id        BIGINT NOT NULL,
			recording_mbids UUID[] NOT NULL
		)
	`); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `TRUNCATE TABLE acoustid_keep_fingerprints`); err != nil {
		return 0, err
	}

	tag, err := tx.Exec(ctx, `
		WITH ranked_tracks AS (
			SELECT
				tm.track_id,
				tm.recording_mbid,
				ROW_NUMBER() OVER (
					PARTITION BY tm.recording_mbid
					ORDER BY tm.submission_count DESC, tm.track_id ASC
				) AS track_rank
			FROM acoustid_track_mbids tm
		),
		kept_tracks AS (
			SELECT DISTINCT track_id
			FROM ranked_tracks
			WHERE track_rank <= $2
		),
		ranked_fps AS (
			SELECT
				tf.fingerprint_id,
				tf.track_id,
				ROW_NUMBER() OVER (
					PARTITION BY tf.track_id
					ORDER BY tf.submission_count DESC, tf.fingerprint_id ASC
				) AS fp_rank
			FROM acoustid_track_fingerprints tf
			JOIN kept_tracks kt ON kt.track_id = tf.track_id
		),
		chosen_fps AS (
			SELECT fingerprint_id, MIN(track_id) AS track_id
			FROM ranked_fps
			WHERE fp_rank <= $1
			GROUP BY fingerprint_id
		)
		INSERT INTO acoustid_keep_fingerprints (fingerprint_id, track_id, recording_mbids)
		SELECT
			cf.fingerprint_id,
			cf.track_id,
			array_agg(DISTINCT rt.recording_mbid ORDER BY rt.recording_mbid)
		FROM chosen_fps cf
		JOIN ranked_tracks rt ON rt.track_id = cf.track_id AND rt.track_rank <= $2
		GROUP BY cf.fingerprint_id, cf.track_id
	`, maxPerTrack, maxPerRecording)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// importFingerprintFileKeepSet streams a fingerprint-update.jsonl.gz file,
// keeping only IDs present in acoustid_keep_fingerprints and compressing them
// to Chromaprint BYTEA. Returns (rawSeen, keptWritten, err).
func (imp *AcoustIDImporter) importFingerprintFileKeepSet(ctx context.Context, path string) (int64, int64, error) {
	rc, err := OpenJSONLStream(path, "")
	if err != nil {
		return 0, 0, err
	}
	defer rc.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	rawCh := make(chan [][]byte, imp.workers*2)
	parsedCh := make(chan []acoustidFingerprintDoc, imp.workers*2)

	var parseWG sync.WaitGroup
	for i := 0; i < imp.workers; i++ {
		parseWG.Add(1)
		go func() {
			defer parseWG.Done()
			for chunk := range rawCh {
				out := make([]acoustidFingerprintDoc, 0, len(chunk))
				for _, line := range chunk {
					var doc acoustidFingerprintDoc
					if err := json.Unmarshal(line, &doc); err != nil {
						continue
					}
					if doc.ID <= 0 || len(doc.Fingerprint) == 0 {
						continue
					}
					out = append(out, doc)
				}
				if len(out) > 0 {
					select {
					case parsedCh <- out:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}

	go func() {
		parseWG.Wait()
		close(parsedCh)
	}()

	var (
		rawSeen  int64
		keptRows int64
		writeErr error
		writeWG  sync.WaitGroup
	)
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		batch := make(map[int64]acoustidFingerprintDoc, imp.batchSize*2)

		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			fpIDs := make([]int64, 0, len(batch))
			for id := range batch {
				fpIDs = append(fpIDs, id)
			}

			type keepInfo struct {
				trackID int64
				mbids   []string
			}
			kept := make(map[int64]keepInfo)
			rows, err := imp.pool.Query(ctx, `
				SELECT fingerprint_id, track_id, recording_mbids::text[]
				FROM acoustid_keep_fingerprints
				WHERE fingerprint_id = ANY($1)
			`, fpIDs)
			if err != nil {
				return err
			}
			for rows.Next() {
				var fpID, trackID int64
				var mbids []string
				if err := rows.Scan(&fpID, &trackID, &mbids); err != nil {
					rows.Close()
					return err
				}
				kept[fpID] = keepInfo{trackID: trackID, mbids: mbids}
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}

			filtered := make([][]any, 0, len(kept))
			for fpID, info := range kept {
				doc := batch[fpID]
				if len(info.mbids) == 0 || len(doc.Fingerprint) == 0 {
					continue
				}
				compressed := chromaprint.EncodeRaw(1, chromaprint.Truncate(doc.Fingerprint, chromaprint.MaxStoredSubfingerprints))
				filtered = append(filtered, []any{doc.ID, info.trackID, doc.Length, compressed, info.mbids})
			}

			clear(batch)
			if len(filtered) == 0 {
				return nil
			}

			tx, err := imp.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_afp (LIKE acoustid_fingerprints INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
				return err
			}
			if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_afp"}, []string{
				"id", "track_id", "duration_sec", "fingerprint", "recording_mbids",
			}, pgx.CopyFromRows(filtered)); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO acoustid_fingerprints SELECT * FROM tmp_afp
				ON CONFLICT (id) DO UPDATE SET
					track_id        = EXCLUDED.track_id,
					duration_sec    = EXCLUDED.duration_sec,
					fingerprint     = EXCLUDED.fingerprint,
					recording_mbids = EXCLUDED.recording_mbids
			`); err != nil {
				return err
			}
			keptRows += int64(len(filtered))
			return tx.Commit(ctx)
		}

		for docs := range parsedCh {
			for _, d := range docs {
				rawSeen++
				batch[d.ID] = d
			}
			if len(batch) >= imp.batchSize*2 {
				if err := flush(); err != nil {
					writeErr = err
					cancel()
					return
				}
			}
		}
		if err := flush(); err != nil {
			writeErr = err
			cancel()
		}
	}()

	const chunkLines = 128
	chunk := make([][]byte, 0, chunkLines)
	scanErr := ScanJSONL(rc, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		cp := make([]byte, len(line))
		copy(cp, line)
		chunk = append(chunk, cp)
		if len(chunk) >= chunkLines {
			select {
			case rawCh <- chunk:
				chunk = make([][]byte, 0, chunkLines)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	if len(chunk) > 0 && ctx.Err() == nil {
		select {
		case rawCh <- chunk:
		case <-ctx.Done():
		}
	}
	close(rawCh)
	writeWG.Wait()

	if writeErr != nil {
		return rawSeen, keptRows, writeErr
	}
	return rawSeen, keptRows, scanErr
}

func discoverAcoustIDFiles(ctx context.Context, client *http.Client, baseURL, fromDate, toDate string) (mbid, tfp, fp []remoteDumpFile, err error) {
	years, err := fetchIndexJSON(ctx, client, baseURL+"/index.json")
	if err != nil {
		return nil, nil, nil, fmt.Errorf("fetch root index.json: %w", err)
	}

	fromYear := ""
	toYear := ""
	fromMonth := ""
	toMonth := ""
	if len(fromDate) >= 4 {
		fromYear = fromDate[:4]
	}
	if len(toDate) >= 4 {
		toYear = toDate[:4]
	}
	if len(fromDate) >= 7 {
		fromMonth = fromDate[:7]
	}
	if len(toDate) >= 7 {
		toMonth = toDate[:7]
	}

	for _, y := range years {
		if !strings.HasSuffix(y.Name, "/") {
			continue
		}
		yr := strings.TrimSuffix(y.Name, "/")
		if len(yr) != 4 {
			continue
		}
		if fromYear != "" && yr < fromYear {
			continue
		}
		if toYear != "" && yr > toYear {
			continue
		}

		months, err := fetchIndexJSON(ctx, client, baseURL+"/"+yr+"/index.json")
		if err != nil {
			return nil, nil, nil, fmt.Errorf("fetch %s/index.json: %w", yr, err)
		}
		for _, m := range months {
			if !strings.HasSuffix(m.Name, "/") {
				continue
			}
			ym := strings.TrimSuffix(m.Name, "/")
			if fromMonth != "" && ym < fromMonth {
				continue
			}
			if toMonth != "" && ym > toMonth {
				continue
			}

			files, err := fetchIndexJSON(ctx, client, baseURL+"/"+yr+"/"+ym+"/index.json")
			if err != nil {
				return nil, nil, nil, fmt.Errorf("fetch %s/%s/index.json: %w", yr, ym, err)
			}
			for _, f := range files {
				if len(f.Name) < 10 {
					continue
				}
				date := f.Name[:10]
				if fromDate != "" && date < fromDate {
					continue
				}
				if toDate != "" && date > toDate {
					continue
				}
				rf := remoteDumpFile{
					Date: date,
					Name: f.Name,
					URL:  baseURL + "/" + yr + "/" + ym + "/" + f.Name,
					Size: f.Size,
				}
				switch {
				case strings.Contains(f.Name, "-track_mbid-update.jsonl"):
					mbid = append(mbid, rf)
				case strings.Contains(f.Name, "-track_fingerprint-update.jsonl"):
					tfp = append(tfp, rf)
				case strings.Contains(f.Name, "-fingerprint-update.jsonl"):
					fp = append(fp, rf)
				}
			}
		}
	}

	sort.Slice(mbid, func(i, j int) bool { return mbid[i].Name < mbid[j].Name })
	sort.Slice(tfp, func(i, j int) bool { return tfp[i].Name < tfp[j].Name })
	sort.Slice(fp, func(i, j int) bool { return fp[i].Name < fp[j].Name })
	return mbid, tfp, fp, nil
}

func fetchIndexJSON(ctx context.Context, client *http.Client, url string) ([]acoustIDIndexEntry, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", acoustIDUserAgent)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}
	var entries []acoustIDIndexEntry
	if err := json.NewDecoder(resp.Body).Decode(&entries); err != nil {
		return nil, fmt.Errorf("decode %s: %w", url, err)
	}
	return entries, nil
}

func filterAfterWatermark(files []remoteDumpFile, watermark string) []remoteDumpFile {
	if watermark == "" {
		return files
	}
	out := make([]remoteDumpFile, 0, len(files))
	for _, f := range files {
		if f.Name > watermark {
			out = append(out, f)
		}
	}
	return out
}

// processRollingFiles downloads up to `concurrency` files ahead into scratchDir,
// calls handleFile strictly in chronological file order, and removes each file
// immediately after handleFile returns so scratch disk stays bounded.
func processRollingFiles(
	ctx context.Context,
	client *http.Client,
	scratchDir string,
	concurrency int,
	files []remoteDumpFile,
	handleFile func(f remoteDumpFile, localPath string) error,
) (int64, error) {
	if len(files) == 0 {
		return 0, nil
	}
	if concurrency <= 0 {
		concurrency = 1
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type dlResult struct {
		path  string
		bytes int64
		err   error
	}

	// Pre-create one promise channel per file so the consumer processes strictly
	// in chronological order while up to `concurrency` downloads run ahead.
	promises := make([]chan dlResult, len(files))
	for i := range promises {
		promises[i] = make(chan dlResult, 1)
	}

	sem := make(chan struct{}, concurrency)
	go func() {
		for i, f := range files {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				promises[i] <- dlResult{err: ctx.Err()}
				return
			}
			go func(idx int, file remoteDumpFile) {
				localPath := filepath.Join(scratchDir, file.Name)
				n, err := downloadFileWithRetry(ctx, client, file.URL, localPath)
				promises[idx] <- dlResult{path: localPath, bytes: n, err: err}
			}(i, f)
		}
	}()

	var totalBytes int64
	for i, f := range files {
		res := <-promises[i]
		// Release the prefetch slot only after this file is consumed & deleted.
		release := func() {
			if res.path != "" {
				_ = os.Remove(res.path)
			}
			select {
			case <-sem:
			default:
			}
		}

		if res.err != nil {
			release()
			cancel()
			return totalBytes, fmt.Errorf("download %s: %w", f.Name, res.err)
		}
		totalBytes += res.bytes

		err := handleFile(f, res.path)
		release()
		if err != nil {
			cancel()
			return totalBytes, fmt.Errorf("ingest %s: %w", f.Name, err)
		}
	}

	return totalBytes, nil
}

func downloadFileWithRetry(ctx context.Context, client *http.Client, url, destPath string) (int64, error) {
	var lastErr error
	for attempt := 1; attempt <= 5; attempt++ {
		n, err := downloadFileOnce(ctx, client, url, destPath)
		if err == nil {
			return n, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		client.CloseIdleConnections()
		slog.Warn("acoustid download failed; retrying", "url", url, "attempt", attempt, "error", err)
		select {
		case <-time.After(time.Duration(attempt*attempt) * 2 * time.Second):
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return 0, lastErr
}

func downloadFileOnce(ctx context.Context, client *http.Client, url, destPath string) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", acoustIDUserAgent)

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	tmpPath := destPath + ".part"
	f, err := os.Create(tmpPath)
	if err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(f, resp.Body)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		return 0, copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return 0, closeErr
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		_ = os.Remove(tmpPath)
		return 0, err
	}
	return n, nil
}
