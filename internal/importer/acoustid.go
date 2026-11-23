package importer

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nchapman/tacet-resolver/internal/chromaprint"
	"github.com/nchapman/tacet-resolver/internal/fpindex"
)

type acoustidTrackMBIDDoc struct {
	TrackID  int64  `json:"track_id"`
	MBID     string `json:"mbid"`
	Disabled bool   `json:"disabled"`
}

type acoustidFingerprintDoc struct {
	ID          int64   `json:"id"`
	TrackID     int64   `json:"track_id"`
	Length      int     `json:"length"`
	Fingerprint []int32 `json:"fingerprint"`
}

// AcoustIDImporter ingests AcoustID daily JSONL.gz dump files (from data.acoustid.org)
// into Postgres (filtered to MBID-linked fingerprints) and syncs hashes into acoustid-index.
type AcoustIDImporter struct {
	pool      *pgxpool.Pool
	fpClient  *fpindex.Client
	batchSize int
	logger    *slog.Logger
}

// NewAcoustIDImporter constructs an AcoustID dump importer. fpClient may be nil
// if only loading Postgres.
func NewAcoustIDImporter(pool *pgxpool.Pool, fpClient *fpindex.Client, batchSize int, logger *slog.Logger) *AcoustIDImporter {
	if batchSize <= 0 {
		batchSize = 1000
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &AcoustIDImporter{
		pool:      pool,
		fpClient:  fpClient,
		batchSize: batchSize,
		logger:    logger,
	}
}

// ImportDir walks dir in chronological order, importing `*-track_mbid-update.jsonl.gz`
// first (so MBID mappings are known) and then `*-fingerprint-update.jsonl.gz`,
// skipping files already past the stored watermark.
func (imp *AcoustIDImporter) ImportDir(ctx context.Context, dir string) error {
	var mbidFiles []string
	var fpFiles []string

	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		name := d.Name()
		switch {
		case strings.Contains(name, "-track_mbid-update.jsonl"):
			mbidFiles = append(mbidFiles, path)
		case strings.Contains(name, "-fingerprint-update.jsonl"):
			fpFiles = append(fpFiles, path)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("walk acoustid dir %s: %w", dir, err)
	}

	sort.Strings(mbidFiles)
	sort.Strings(fpFiles)

	mbidWatermark, _ := imp.getWatermark(ctx, "acoustid_track_mbid")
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
		imp.logger.Info("imported acoustid track_mbid file", "file", base, "rows", n)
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
		imp.logger.Info("imported acoustid fingerprint file", "file", base, "rows", n)
	}

	if imp.fpClient != nil {
		return imp.SyncIndex(ctx)
	}
	return nil
}

type trackMBIDKey struct {
	trackID int64
	mbid    string
}

func (imp *AcoustIDImporter) importTrackMBIDFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "")
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	// Last-write-wins per (track_id, mbid) within a batch preserves disabled/re-enabled order.
	pending := make(map[trackMBIDKey]bool, imp.batchSize*4)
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

		var insertRows [][]any
		var deleteKeys []trackMBIDKey
		for k, disabled := range pending {
			if disabled {
				deleteKeys = append(deleteKeys, k)
			} else {
				insertRows = append(insertRows, []any{k.trackID, k.mbid})
			}
		}

		if len(insertRows) > 0 {
			if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_atm (track_id BIGINT, recording_mbid UUID) ON COMMIT DROP`); err != nil {
				return err
			}
			if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_atm"}, []string{"track_id", "recording_mbid"}, pgx.CopyFromRows(insertRows)); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO acoustid_track_mbids (track_id, recording_mbid)
				SELECT track_id, recording_mbid FROM tmp_atm
				ON CONFLICT (track_id, recording_mbid) DO NOTHING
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
		pending[trackMBIDKey{trackID: doc.TrackID, mbid: doc.MBID}] = doc.Disabled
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

func (imp *AcoustIDImporter) importFingerprintFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "")
	if err != nil {
		return 0, err
	}
	defer rc.Close()

	// Deduplicate by fingerprint ID (last-write-wins) so COPY + ON CONFLICT DO UPDATE never collides.
	batch := make(map[int64]acoustidFingerprintDoc, imp.batchSize)
	var total int64

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		// Only keep fingerprints whose track_id has at least one MusicBrainz recording MBID!
		// This filters out ~75% of AcoustID bloat (~70M unidentified tracks).
		trackIDs := make([]int64, 0, len(batch))
		seenTrack := make(map[int64]bool, len(batch))
		for _, d := range batch {
			if !seenTrack[d.TrackID] {
				seenTrack[d.TrackID] = true
				trackIDs = append(trackIDs, d.TrackID)
			}
		}

		mbidMap := make(map[int64][]string)
		rows, err := imp.pool.Query(ctx, `
			SELECT track_id, array_agg(recording_mbid::text ORDER BY recording_mbid)
			FROM acoustid_track_mbids
			WHERE track_id = ANY($1)
			GROUP BY track_id
		`, trackIDs)
		if err != nil {
			return err
		}
		for rows.Next() {
			var tid int64
			var mbids []string
			if err := rows.Scan(&tid, &mbids); err != nil {
				rows.Close()
				return err
			}
			mbidMap[tid] = mbids
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}

		filtered := make([][]any, 0, len(batch))
		for _, d := range batch {
			mbids := mbidMap[d.TrackID]
			if len(mbids) == 0 || len(d.Fingerprint) == 0 {
				continue
			}
			filtered = append(filtered, []any{d.ID, d.TrackID, d.Length, d.Fingerprint, mbids})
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

	err = ScanJSONL(rc, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var doc acoustidFingerprintDoc
		if err := json.Unmarshal(line, &doc); err != nil {
			return nil
		}
		if doc.ID <= 0 || doc.TrackID <= 0 || len(doc.Fingerprint) == 0 {
			return nil
		}
		batch[doc.ID] = doc
		if len(batch) >= imp.batchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return total, err
	}
	return total, flush()
}

// SyncIndex pushes all MBID-linked fingerprints from Postgres into acoustid-index.
func (imp *AcoustIDImporter) SyncIndex(ctx context.Context) error {
	if imp.fpClient == nil {
		return fmt.Errorf("fpindex client is not configured")
	}
	if err := imp.fpClient.EnsureIndex(ctx); err != nil {
		return err
	}

	var lastID int64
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
			var fp []int32
			if err := rows.Scan(&id, &fp); err != nil {
				rows.Close()
				return err
			}
			lastID = id
			count++
			if id <= 0 || id > math.MaxUint32 {
				continue
			}
			hashes := chromaprint.ExtractQuery(fp)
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
		if synced%50000 == 0 {
			imp.logger.Info("synced fingerprints to acoustid-index", "count", synced)
		}
	}

	imp.logger.Info("completed acoustid-index sync", "total_synced", synced)
	return nil
}

func (imp *AcoustIDImporter) getWatermark(ctx context.Context, source string) (string, error) {
	var wm string
	err := imp.pool.QueryRow(ctx, `SELECT watermark FROM import_state WHERE source = $1`, source).Scan(&wm)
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
