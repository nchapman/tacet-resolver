package importer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nchapman/tacet-resolver/internal/chromaprint"
	"github.com/nchapman/tacet-resolver/internal/fpindex"
)

type acoustidTrackMBIDDoc struct {
	TrackID         int64  `json:"track_id"`
	MBID            string `json:"mbid"`
	SubmissionCount int    `json:"submission_count"`
	Disabled        bool   `json:"disabled"`
}

type acoustidTrackFingerprintDoc struct {
	TrackID         int64 `json:"track_id"`
	FingerprintID   int64 `json:"fingerprint_id"`
	SubmissionCount int   `json:"submission_count"`
}

type acoustidFingerprintDoc struct {
	ID          int64   `json:"id"`
	Length      int     `json:"length"`
	Fingerprint []int32 `json:"fingerprint"`
}

type trackMBIDKey struct {
	trackID int64
	mbid    string
}

type trackFPKey struct {
	fingerprintID int64
	trackID       int64
}

// AcoustIDImporter ingests AcoustID daily JSONL.gz dump files (from data.acoustid.org)
// into Postgres (filtered to MBID-linked fingerprints) and syncs hashes into acoustid-index.
type AcoustIDImporter struct {
	pool      *pgxpool.Pool
	fpClient  *fpindex.Client
	batchSize int
	workers   int
	logger    *slog.Logger
}

// NewAcoustIDImporter constructs an AcoustID dump importer. fpClient may be nil
// if only loading Postgres.
func NewAcoustIDImporter(pool *pgxpool.Pool, fpClient *fpindex.Client, batchSize int, logger *slog.Logger) *AcoustIDImporter {
	if batchSize <= 0 {
		batchSize = 2000
	}
	if logger == nil {
		logger = slog.Default()
	}
	workers := min(runtime.GOMAXPROCS(0), 12)
	if workers < 2 {
		workers = 2
	}
	return &AcoustIDImporter{
		pool:      pool,
		fpClient:  fpClient,
		batchSize: batchSize,
		workers:   workers,
		logger:    logger,
	}
}

// ImportDir walks dir in chronological order, importing:
//  1. `*-track_mbid-update.jsonl.gz` -> acoustid_track_mbids
//  2. `*-track_fingerprint-update.jsonl.gz` -> acoustid_track_fingerprints (MBID-linked only)
//  3. `*-fingerprint-update.jsonl.gz` -> acoustid_fingerprints (MBID-linked only)
//
// Files already at or before the stored watermark are skipped.
func (imp *AcoustIDImporter) ImportDir(ctx context.Context, dir string) error {
	var mbidFiles, tfpFiles, fpFiles []string

	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		name := d.Name()
		switch {
		case strings.Contains(name, "-track_mbid-update.jsonl"):
			mbidFiles = append(mbidFiles, path)
		case strings.Contains(name, "-track_fingerprint-update.jsonl"):
			tfpFiles = append(tfpFiles, path)
		case strings.Contains(name, "-fingerprint-update.jsonl"):
			fpFiles = append(fpFiles, path)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("walk acoustid dir %s: %w", dir, err)
	}

	sort.Strings(mbidFiles)
	sort.Strings(tfpFiles)
	sort.Strings(fpFiles)

	mbidWatermark, _ := imp.getWatermark(ctx, "acoustid_track_mbid")
	mbidUpdated := false
	for _, path := range mbidFiles {
		base := filepath.Base(path)
		if mbidWatermark != "" && base <= mbidWatermark {
			continue
		}
		n, err := imp.importTrackMBIDFile(ctx, path)
		if err != nil {
			return fmt.Errorf("import %s: %w", path, err)
		}
		if err := imp.setWatermark(ctx, "acoustid_track_mbid", base); err != nil {
			return err
		}
		mbidUpdated = true
		imp.logger.Info("imported acoustid track_mbid file", "file", base, "rows", n)
	}
	if mbidUpdated {
		if err := imp.refreshFingerprintMBIDs(ctx); err != nil {
			return fmt.Errorf("refresh fingerprint mbids: %w", err)
		}
	}

	tfpWatermark, _ := imp.getWatermark(ctx, "acoustid_track_fingerprint")
	for _, path := range tfpFiles {
		base := filepath.Base(path)
		if tfpWatermark != "" && base <= tfpWatermark {
			continue
		}
		n, err := imp.importTrackFingerprintFile(ctx, path)
		if err != nil {
			return fmt.Errorf("import %s: %w", path, err)
		}
		if err := imp.setWatermark(ctx, "acoustid_track_fingerprint", base); err != nil {
			return err
		}
		imp.logger.Info("imported acoustid track_fingerprint file", "file", base, "rows", n)
	}

	fpWatermark, _ := imp.getWatermark(ctx, "acoustid_fingerprint")
	for _, path := range fpFiles {
		base := filepath.Base(path)
		if fpWatermark != "" && base <= fpWatermark {
			continue
		}
		n, err := imp.importFingerprintFile(ctx, path)
		if err != nil {
			return fmt.Errorf("import %s: %w", path, err)
		}
		if err := imp.setWatermark(ctx, "acoustid_fingerprint", base); err != nil {
			return err
		}
		imp.logger.Info("imported acoustid fingerprint file", "file", base, "linked_rows", n)
	}

	if imp.fpClient != nil {
		return imp.SyncIndex(ctx, false)
	}
	return nil
}

func (imp *AcoustIDImporter) importTrackMBIDFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "")
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	type trackMBIDState struct {
		disabled bool
		count    int
	}
	pending := make(map[trackMBIDKey]trackMBIDState, imp.batchSize*4)
	var total int64

	flush := func() error {
		if len(pending) == 0 {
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

		var insertRows [][]any
		var deleteKeys []trackMBIDKey
		for k, st := range pending {
			if st.disabled {
				deleteKeys = append(deleteKeys, k)
			} else {
				insertRows = append(insertRows, []any{k.trackID, k.mbid, st.count})
			}
		}

		if len(insertRows) > 0 {
			if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_atm (track_id BIGINT, recording_mbid UUID, submission_count INT) ON COMMIT DROP`); err != nil {
				return err
			}
			if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_atm"}, []string{"track_id", "recording_mbid", "submission_count"}, pgx.CopyFromRows(insertRows)); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO acoustid_track_mbids (track_id, recording_mbid, submission_count)
				SELECT track_id, recording_mbid, submission_count FROM tmp_atm
				ON CONFLICT (track_id, recording_mbid) DO UPDATE SET
					submission_count = GREATEST(acoustid_track_mbids.submission_count, EXCLUDED.submission_count)
			`); err != nil {
				return err
			}
		}

		for _, k := range deleteKeys {
			if _, err := tx.Exec(ctx, `DELETE FROM acoustid_track_mbids WHERE track_id = $1 AND recording_mbid = $2::uuid`, k.trackID, k.mbid); err != nil {
				return err
			}
		}

		if err := tx.Commit(ctx); err != nil {
			return err
		}
		clear(pending)
		return nil
	}

	err = ScanJSONL(rc, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var doc acoustidTrackMBIDDoc
		if err := json.Unmarshal(line, &doc); err != nil {
			return nil
		}
		if doc.TrackID <= 0 || !isValidUUID(doc.MBID) {
			return nil
		}
		count := doc.SubmissionCount
		if count <= 0 {
			count = 1
		}
		pending[trackMBIDKey{trackID: doc.TrackID, mbid: doc.MBID}] = trackMBIDState{
			disabled: doc.Disabled,
			count:    count,
		}
		total++
		if len(pending) >= imp.batchSize*4 {
			return flush()
		}
		return nil
	})
	if err != nil {
		return total, err
	}
	return total, flush()
}

func (imp *AcoustIDImporter) importTrackFingerprintFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "")
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	pending := make(map[trackFPKey]int, imp.batchSize*4)
	var total int64

	flush := func() error {
		if len(pending) == 0 {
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
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_atf (fingerprint_id BIGINT, track_id BIGINT, submission_count INT) ON COMMIT DROP`); err != nil {
			return err
		}
		rows := make([][]any, 0, len(pending))
		for k, count := range pending {
			rows = append(rows, []any{k.fingerprintID, k.trackID, count})
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_atf"}, []string{"fingerprint_id", "track_id", "submission_count"}, pgx.CopyFromRows(rows)); err != nil {
			return err
		}
		// Keep only mappings whose track_id has an associated MusicBrainz recording MBID.
		tag, err := tx.Exec(ctx, `
			INSERT INTO acoustid_track_fingerprints (fingerprint_id, track_id, submission_count)
			SELECT t.fingerprint_id, t.track_id, t.submission_count
			FROM tmp_atf t
			WHERE EXISTS (SELECT 1 FROM acoustid_track_mbids m WHERE m.track_id = t.track_id)
			ON CONFLICT (fingerprint_id, track_id) DO UPDATE SET
				submission_count = GREATEST(acoustid_track_fingerprints.submission_count, EXCLUDED.submission_count)
		`)
		if err != nil {
			return err
		}
		total += tag.RowsAffected()
		clear(pending)
		return tx.Commit(ctx)
	}

	err = ScanJSONL(rc, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var doc acoustidTrackFingerprintDoc
		if err := json.Unmarshal(line, &doc); err != nil {
			return nil
		}
		if doc.FingerprintID <= 0 || doc.TrackID <= 0 {
			return nil
		}
		count := doc.SubmissionCount
		if count <= 0 {
			count = 1
		}
		k := trackFPKey{fingerprintID: doc.FingerprintID, trackID: doc.TrackID}
		if count > pending[k] {
			pending[k] = count
		}
		if len(pending) >= imp.batchSize*4 {
			return flush()
		}
		return nil
	})
	if err != nil {
		return total, err
	}
	return total, flush()
}

func (imp *AcoustIDImporter) importFingerprintFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "")
	if err != nil {
		return 0, err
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
		total    int64
		writeErr error
		writeWG  sync.WaitGroup
	)
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		batch := make(map[int64]acoustidFingerprintDoc, imp.batchSize)

		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			fpIDs := make([]int64, 0, len(batch))
			for id := range batch {
				fpIDs = append(fpIDs, id)
			}

			// Join fingerprint_id -> track_id -> recording_mbids so we only store MBID-linked fingerprints.
			type linkInfo struct {
				trackID int64
				mbids   []string
			}
			links := make(map[int64]linkInfo)
			rows, err := imp.pool.Query(ctx, `
				SELECT tf.fingerprint_id, MIN(tf.track_id), array_agg(DISTINCT tm.recording_mbid::text ORDER BY tm.recording_mbid::text)
				FROM acoustid_track_fingerprints tf
				JOIN acoustid_track_mbids tm ON tm.track_id = tf.track_id
				WHERE tf.fingerprint_id = ANY($1)
				GROUP BY tf.fingerprint_id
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
				links[fpID] = linkInfo{trackID: trackID, mbids: mbids}
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}

			filtered := make([][]any, 0, len(links))
			for fpID, link := range links {
				doc := batch[fpID]
				if len(link.mbids) == 0 || len(doc.Fingerprint) == 0 {
					continue
				}
				compressed := chromaprint.EncodeRaw(1, chromaprint.Truncate(doc.Fingerprint, chromaprint.MaxStoredSubfingerprints))
				filtered = append(filtered, []any{doc.ID, link.trackID, doc.Length, compressed, link.mbids})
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
			total += int64(len(filtered))
			return tx.Commit(ctx)
		}

		for docs := range parsedCh {
			for _, d := range docs {
				batch[d.ID] = d
			}
			if len(batch) >= imp.batchSize {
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
		return total, writeErr
	}
	return total, scanErr
}

// SyncIndex pushes MBID-linked fingerprints from Postgres into acoustid-index.
// When full is false, it resumes from the last synced fingerprint ID stored in import_state.
func (imp *AcoustIDImporter) SyncIndex(ctx context.Context, full bool) error {
	if imp.fpClient == nil {
		return fmt.Errorf("fpindex client is not configured")
	}
	if full {
		if err := imp.fpClient.DeleteIndex(ctx); err != nil {
			return err
		}
	}
	if err := imp.fpClient.EnsureIndex(ctx); err != nil {
		return err
	}

	var lastID int64
	if !full {
		wm, err := imp.getWatermark(ctx, "acoustid_fpindex_last_id")
		if err != nil {
			return fmt.Errorf("read fpindex watermark: %w", err)
		}
		if wm != "" {
			parsed, err := strconv.ParseInt(strings.TrimSpace(wm), 10, 64)
			if err != nil {
				return fmt.Errorf("invalid acoustid_fpindex_last_id watermark %q: %w", wm, err)
			}
			lastID = parsed
		}
	}

	var synced int64
	for {
		rows, err := imp.pool.Query(ctx, `
			SELECT id, fingerprint
			FROM acoustid_fingerprints
			WHERE id > $1 AND array_length(recording_mbids, 1) > 0
			ORDER BY id ASC
			LIMIT $2
		`, lastID, imp.batchSize)
		if err != nil {
			return fmt.Errorf("query fingerprints for sync: %w", err)
		}

		changes := make([]fpindex.Change, 0, imp.batchSize)
		count := 0
		for rows.Next() {
			var id int64
			var rawFP []byte
			if err := rows.Scan(&id, &rawFP); err != nil {
				rows.Close()
				return err
			}
			lastID = id
			count++
			if id <= 0 || id > math.MaxUint32 {
				continue
			}
			_, fp, err := chromaprint.DecodeRaw(rawFP)
			if err != nil || len(fp) == 0 {
				continue
			}
			hashes := chromaprint.ExtractIndexHashes(fp)
			if len(hashes) == 0 {
				continue
			}
			changes = append(changes, fpindex.Change{
				Insert: &fpindex.InsertOp{
					ID:     uint32(id),
					Hashes: hashes,
				},
			})
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if count == 0 {
			break
		}

		if err := imp.fpClient.BatchUpdate(ctx, changes); err != nil {
			return err
		}
		synced += int64(len(changes))
		if err := imp.setWatermark(ctx, "acoustid_fpindex_last_id", fmt.Sprintf("%d", lastID)); err != nil {
			return err
		}
		if synced%50000 == 0 {
			imp.logger.Info("synced fingerprints to acoustid-index", "count", synced)
		}
	}

	imp.logger.Info("completed acoustid-index sync", "total_synced", synced, "last_id", lastID)
	return nil
}

// PruneFingerprints reduces storage by keeping only the top maxPerTrack
// fingerprints per AcoustID track_id (ranked by submission_count, duration
// match against MusicBrainz recordings.duration_ms, and non-truncated length)
// and at most maxPerRecording track_ids per recording_mbid (ranked by
// track_mbid submission_count).
func (imp *AcoustIDImporter) PruneFingerprints(ctx context.Context, maxPerTrack, maxPerRecording int) (int64, error) {
	if maxPerTrack <= 0 {
		maxPerTrack = 1
	}
	if maxPerRecording <= 0 {
		maxPerRecording = 3
	}

	tag, err := imp.pool.Exec(ctx, `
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
				af.id,
				ROW_NUMBER() OVER (
					PARTITION BY af.track_id
					ORDER BY
						COALESCE(tf.submission_count, 1) DESC,
						CASE
							WHEN r.duration_ms IS NOT NULL AND af.duration_sec > 0
								THEN ABS(af.duration_sec - ROUND(r.duration_ms / 1000.0))
							ELSE 999999
						END ASC,
						af.duration_sec DESC,
						af.id ASC
				) AS fp_rank
			FROM acoustid_fingerprints af
			JOIN kept_tracks kt ON kt.track_id = af.track_id
			LEFT JOIN acoustid_track_fingerprints tf
				ON tf.fingerprint_id = af.id AND tf.track_id = af.track_id
			LEFT JOIN recordings r ON r.mbid = af.recording_mbids[1]
		)
		DELETE FROM acoustid_fingerprints af
		WHERE NOT EXISTS (
			SELECT 1 FROM ranked_fps rf
			WHERE rf.id = af.id AND rf.fp_rank <= $1
		)
	`, maxPerTrack, maxPerRecording)
	if err != nil {
		return 0, fmt.Errorf("prune fingerprints: %w", err)
	}
	deleted := tag.RowsAffected()
	imp.logger.Info("pruned redundant fingerprints", "deleted", deleted, "max_per_track", maxPerTrack, "max_per_recording", maxPerRecording)
	return deleted, nil
}

// CompactFingerprints rewrites acoustid_fingerprints into a fresh table with
// every fingerprint truncated to at most maxFrames subfingerprints (default
// chromaprint.MaxStoredSubfingerprints = 480, ~60s), eliminating Postgres TOAST
// storage and dead-tuple bloat, then atomically swaps the tables.
func (imp *AcoustIDImporter) CompactFingerprints(ctx context.Context, maxFrames int) (int64, error) {
	if maxFrames <= 0 {
		maxFrames = chromaprint.MaxStoredSubfingerprints
	}

	if _, err := imp.pool.Exec(ctx, `DROP TABLE IF EXISTS acoustid_fingerprints_compact`); err != nil {
		return 0, fmt.Errorf("drop staging table: %w", err)
	}
	if _, err := imp.pool.Exec(ctx, `
		CREATE TABLE acoustid_fingerprints_compact (
			id              BIGINT NOT NULL,
			track_id        BIGINT NOT NULL,
			duration_sec    INTEGER NOT NULL,
			fingerprint     BYTEA NOT NULL,
			recording_mbids UUID[] NOT NULL DEFAULT '{}'
		)
	`); err != nil {
		return 0, fmt.Errorf("create staging table: %w", err)
	}

	const pageSize = 10000
	var lastID int64
	var total int64

	type rawRow struct {
		id      int64
		trackID int64
		dur     int
		fp      []byte
		mbids   []string
	}

	for {
		rows, err := imp.pool.Query(ctx, `
			SELECT id, track_id, duration_sec, fingerprint, recording_mbids::text[]
			FROM acoustid_fingerprints
			WHERE id > $1
			ORDER BY id ASC
			LIMIT $2
		`, lastID, pageSize)
		if err != nil {
			return total, fmt.Errorf("read batch after id %d: %w", lastID, err)
		}

		batch := make([]rawRow, 0, pageSize)
		for rows.Next() {
			var r rawRow
			if err := rows.Scan(&r.id, &r.trackID, &r.dur, &r.fp, &r.mbids); err != nil {
				rows.Close()
				return total, err
			}
			lastID = r.id
			batch = append(batch, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return total, err
		}
		if len(batch) == 0 {
			break
		}

		// Decode, truncate, and re-encode in parallel across workers.
		out := make([][]any, len(batch))
		var wg sync.WaitGroup
		workers := imp.workers
		if workers > len(batch) {
			workers = len(batch)
		}
		chunkSize := (len(batch) + workers - 1) / workers
		for w := 0; w < workers; w++ {
			lo := w * chunkSize
			if lo >= len(batch) {
				break
			}
			hi := lo + chunkSize
			if hi > len(batch) {
				hi = len(batch)
			}
			wg.Add(1)
			go func(start, end int) {
				defer wg.Done()
				for i := start; i < end; i++ {
					r := batch[i]
					fpBytes := r.fp
					if alg, dec, err := chromaprint.DecodeRaw(r.fp); err == nil && len(dec) > maxFrames {
						fpBytes = chromaprint.EncodeRaw(alg, dec[:maxFrames])
					}
					out[i] = []any{r.id, r.trackID, r.dur, fpBytes, r.mbids}
				}
			}(lo, hi)
		}
		wg.Wait()

		tx, err := imp.pool.Begin(ctx)
		if err != nil {
			return total, err
		}
		if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
			_ = tx.Rollback(ctx)
			return total, err
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"acoustid_fingerprints_compact"}, []string{
			"id", "track_id", "duration_sec", "fingerprint", "recording_mbids",
		}, pgx.CopyFromRows(out)); err != nil {
			_ = tx.Rollback(ctx)
			return total, fmt.Errorf("copy compacted batch: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return total, err
		}

		total += int64(len(batch))
		if total%500000 == 0 {
			imp.logger.Info("compacted acoustid fingerprints", "rows", total, "last_id", lastID)
		}
	}

	imp.logger.Info("building primary key on compacted acoustid_fingerprints", "rows", total)
	if _, err := imp.pool.Exec(ctx, `ALTER TABLE acoustid_fingerprints_compact ADD PRIMARY KEY (id)`); err != nil {
		return total, fmt.Errorf("add pk: %w", err)
	}

	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return total, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `DROP TABLE acoustid_fingerprints`); err != nil {
		return total, fmt.Errorf("drop old table: %w", err)
	}
	if _, err := tx.Exec(ctx, `ALTER TABLE acoustid_fingerprints_compact RENAME TO acoustid_fingerprints`); err != nil {
		return total, fmt.Errorf("rename compacted table: %w", err)
	}
	if _, err := tx.Exec(ctx, `ALTER INDEX acoustid_fingerprints_compact_pkey RENAME TO acoustid_fingerprints_pkey`); err != nil {
		return total, fmt.Errorf("rename compacted pkey: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return total, err
	}
	_, _ = imp.pool.Exec(ctx, `ANALYZE acoustid_fingerprints`)

	imp.logger.Info("completed acoustid_fingerprints compaction", "rows", total, "max_frames", maxFrames)
	return total, nil
}

// refreshFingerprintMBIDs updates acoustid_fingerprints.recording_mbids from
// acoustid_track_mbids after daily track_mbid updates (propagating newly added
// or disabled MBIDs) and removes fingerprints whose MBIDs were all disabled.
func (imp *AcoustIDImporter) refreshFingerprintMBIDs(ctx context.Context) error {
	updatedTag, err := imp.pool.Exec(ctx, `
		WITH current_mbids AS (
			SELECT
				tf.fingerprint_id,
				array_agg(DISTINCT tm.recording_mbid ORDER BY tm.recording_mbid) AS mbids
			FROM acoustid_track_fingerprints tf
			JOIN acoustid_track_mbids tm ON tm.track_id = tf.track_id
			GROUP BY tf.fingerprint_id
		)
		UPDATE acoustid_fingerprints af
		SET recording_mbids = cm.mbids
		FROM current_mbids cm
		WHERE af.id = cm.fingerprint_id
		  AND af.recording_mbids IS DISTINCT FROM cm.mbids
	`)
	if err != nil {
		return err
	}
	deletedTag, err := imp.pool.Exec(ctx, `
		DELETE FROM acoustid_fingerprints af
		WHERE NOT EXISTS (
			SELECT 1
			FROM acoustid_track_fingerprints tf
			JOIN acoustid_track_mbids tm ON tm.track_id = tf.track_id
			WHERE tf.fingerprint_id = af.id
		)
	`)
	if err != nil {
		return err
	}
	if updatedTag.RowsAffected() > 0 || deletedTag.RowsAffected() > 0 {
		imp.logger.Info("refreshed acoustid fingerprint mbids",
			"updated", updatedTag.RowsAffected(),
			"deleted_orphans", deletedTag.RowsAffected(),
		)
	}
	return nil
}

func (imp *AcoustIDImporter) getWatermark(ctx context.Context, source string) (string, error) {
	var wm string
	err := imp.pool.QueryRow(ctx, `SELECT watermark FROM import_state WHERE source = $1`, source).Scan(&wm)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return wm, err
}

func (imp *AcoustIDImporter) setWatermark(ctx context.Context, source, watermark string) error {
	_, err := imp.pool.Exec(ctx, `
		INSERT INTO import_state (source, watermark, updated_at)
		VALUES ($1, $2, NOW())
		ON CONFLICT (source) DO UPDATE SET watermark = EXCLUDED.watermark, updated_at = NOW()
	`, source, watermark)
	return err
}
