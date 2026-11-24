package resolver

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nchapman/tacet-resolver/internal/chromaprint"
	"github.com/nchapman/tacet-resolver/internal/fpindex"
)

func isGenericArtist(normArtist string) bool {
	switch normArtist {
	case "various artists", "unknown", "unknown artist", "no artist", "soundtrack", "anonymous":
		return true
	default:
		return false
	}
}

func isQueryCanceled(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "57014"
}

// Store defines the persistence queries required by the resolution engine.
type Store interface {
	FindReleaseMBIDsByBarcodes(ctx context.Context, barcodes []string, limit int) ([]string, error)
	FindRecordingMBIDsByISRCs(ctx context.Context, isrcs []string) (map[string][]string, error)
	FindReleaseMBIDsByRecordings(ctx context.Context, recordingMBIDs []string, trackCount, limit int) ([]string, error)
	SearchReleaseMBIDsByMetadata(ctx context.Context, normArtist, normAlbum string, trackCount, limit int) ([]string, error)
	GetReleasesWithTracks(ctx context.Context, releaseMBIDs []string) ([]ReleaseRecord, error)

	GetRecordingsByMBIDs(ctx context.Context, recordingMBIDs []string) ([]RecordingRecord, error)
	SearchRecordingsByMetadata(ctx context.Context, normArtist, normTitle string, durationMs, limit int) ([]RecordingRecord, error)
	GetArtistGenres(ctx context.Context, artistMBIDs []string) (map[string][]string, error)

	GetFingerprintsByIDs(ctx context.Context, ids []int64) ([]FingerprintRecord, error)
}

// FingerprintIndex is the narrow interface used from internal/fpindex.
type FingerprintIndex interface {
	Search(ctx context.Context, hashes []uint32, limit int) ([]fpindex.SearchHit, error)
}

// PostgresStore implements Store against PostgreSQL using pgxpool.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore creates a Postgres-backed Store.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

// Ping checks database connectivity for readiness probes.
func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func (s *PostgresStore) FindReleaseMBIDsByBarcodes(ctx context.Context, barcodes []string, limit int) ([]string, error) {
	if len(barcodes) == 0 {
		return nil, nil
	}
	// Include `barcode <> ''` explicitly so Postgres always uses the partial
	// index `idx_releases_barcode` even with prepared/generic plans.
	rows, err := s.pool.Query(ctx, `
		SELECT mbid::text
		FROM releases
		WHERE barcode = ANY($1) AND barcode <> ''
		LIMIT $2
	`, barcodes, limit)
	if err != nil {
		return nil, fmt.Errorf("find releases by barcode: %w", err)
	}
	defer rows.Close()
	return scanStrings(rows)
}

func (s *PostgresStore) FindRecordingMBIDsByISRCs(ctx context.Context, isrcs []string) (map[string][]string, error) {
	out := make(map[string][]string)
	if len(isrcs) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT isrc, recording_mbid::text
		FROM recording_isrcs
		WHERE isrc = ANY($1)
	`, isrcs)
	if err != nil {
		return nil, fmt.Errorf("find recordings by isrc: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var isrc, mbid string
		if err := rows.Scan(&isrc, &mbid); err != nil {
			return nil, err
		}
		out[isrc] = append(out[isrc], mbid)
	}
	return out, rows.Err()
}

func (s *PostgresStore) FindReleaseMBIDsByRecordings(ctx context.Context, recordingMBIDs []string, trackCount, limit int) ([]string, error) {
	if len(recordingMBIDs) == 0 {
		return nil, nil
	}
	if limit <= 0 {
		limit = 25
	}
	// Aggregate via the covering index idx_tracks_recording_mbid_cov first,
	// then rank by distinct matched recordings + track-count proximity so
	// studio albums are not crowded out by huge box sets/compilations.
	rows, err := s.pool.Query(ctx, `
		WITH hits AS (
			SELECT release_mbid, COUNT(DISTINCT recording_mbid) AS matched_recs
			FROM tracks
			WHERE recording_mbid = ANY($1::uuid[])
			GROUP BY release_mbid
			ORDER BY matched_recs DESC
			LIMIT 500
		)
		SELECT h.release_mbid::text
		FROM hits h
		JOIN releases r ON r.mbid = h.release_mbid
		ORDER BY
			h.matched_recs DESC,
			CASE WHEN $2 > 0 THEN ABS(r.track_count - $2) ELSE 0 END ASC,
			(r.status = 'Official') DESC,
			(r.primary_type = 'Album') DESC
		LIMIT $3
	`, recordingMBIDs, trackCount, limit)
	if err != nil {
		return nil, fmt.Errorf("find releases by recordings: %w", err)
	}
	defer rows.Close()
	return scanStrings(rows)
}

func (s *PostgresStore) SearchReleaseMBIDsByMetadata(ctx context.Context, normArtist, normAlbum string, trackCount, limit int) ([]string, error) {
	if normArtist == "" && normAlbum == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 25
	}

	// Fast path 1: composite B-tree lookup on exact normalized (artist, title).
	if normArtist != "" && normAlbum != "" {
		rows, err := s.pool.Query(ctx, `
			SELECT mbid::text
			FROM releases
			WHERE norm_artist = $1 AND norm_title = $2
			ORDER BY
				CASE WHEN $3 > 0 THEN ABS(track_count - $3) ELSE 0 END ASC,
				(status = 'Official') DESC,
				(primary_type = 'Album') DESC,
				(barcode <> '') DESC
			LIMIT $4
		`, normArtist, normAlbum, trackCount, limit)
		if err != nil {
			return nil, fmt.Errorf("exact search releases: %w", err)
		}
		exact, scanErr := scanStrings(rows)
		rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
		if len(exact) > 0 {
			return exact, nil
		}

		// Fast path 2: artist-scoped B-tree scan bounded to 5,000 releases so
		// prolific artists (e.g. classical composers) cannot cause unbounded scans.
		if !isGenericArtist(normArtist) && utf8.RuneCountInString(normAlbum) >= 3 {
			scoped, err := s.searchReleasesByArtists(ctx, []string{normArtist}, normAlbum, trackCount, limit, false)
			if err != nil {
				return nil, fmt.Errorf("artist-scoped search releases: %w", err)
			}
			if len(scoped) > 0 {
				return scoped, nil
			}
		}

		// Fast path 3: artist typo fallback via compact KNN GiST on artists (3M rows),
		// then bounded B-tree scan over the top matching artists.
		if !isGenericArtist(normArtist) && utf8.RuneCountInString(normArtist) >= 3 && utf8.RuneCountInString(normAlbum) >= 3 {
			artists, err := s.findSimilarArtists(ctx, normArtist, 5)
			if err != nil {
				return nil, fmt.Errorf("fuzzy artist lookup for releases: %w", err)
			}
			if len(artists) > 0 {
				scoped, err := s.searchReleasesByArtists(ctx, artists, normAlbum, trackCount, limit, true)
				if err != nil {
					return nil, fmt.Errorf("fuzzy-artist search releases: %w", err)
				}
				if len(scoped) > 0 {
					return scoped, nil
				}
			}
		}
		return nil, nil
	}

	// Artist-only lookup: exact B-tree only (never scan generic artists like Various Artists).
	if normAlbum == "" {
		if normArtist == "" || isGenericArtist(normArtist) {
			return nil, nil
		}
		rows, err := s.pool.Query(ctx, `
			WITH cand AS (
				SELECT mbid, track_count, status, primary_type
				FROM releases
				WHERE norm_artist = $1
				LIMIT 500
			)
			SELECT mbid::text
			FROM cand
			ORDER BY
				CASE WHEN $2 > 0 THEN ABS(track_count - $2) ELSE 0 END ASC,
				(status = 'Official') DESC,
				(primary_type = 'Album') DESC
			LIMIT $3
		`, normArtist, trackCount, limit)
		if err != nil {
			return nil, fmt.Errorf("exact artist search releases: %w", err)
		}
		defer rows.Close()
		return scanStrings(rows)
	}

	// Title-only lookup (no artist): deterministic exact B-tree on idx_releases_norm_title.
	rows, err := s.pool.Query(ctx, `
		WITH cand AS (
			SELECT mbid, track_count, status, primary_type
			FROM releases
			WHERE norm_title = $1
			LIMIT 200
		)
		SELECT mbid::text
		FROM cand
		ORDER BY
			CASE WHEN $2 > 0 THEN ABS(track_count - $2) ELSE 0 END ASC,
			(status = 'Official') DESC,
			(primary_type = 'Album') DESC
		LIMIT $3
	`, normAlbum, trackCount, limit)
	if err != nil {
		return nil, fmt.Errorf("exact title search releases: %w", err)
	}
	defer rows.Close()
	return scanStrings(rows)
}

func (s *PostgresStore) searchReleasesByArtists(ctx context.Context, normArtists []string, normAlbum string, trackCount, limit int, tryExact bool) ([]string, error) {
	if tryExact {
		rows, err := s.pool.Query(ctx, `
			SELECT mbid::text
			FROM releases
			WHERE norm_artist = ANY($1::text[]) AND norm_title = $2
			ORDER BY
				CASE WHEN $3 > 0 THEN ABS(track_count - $3) ELSE 0 END ASC,
				(status = 'Official') DESC,
				(primary_type = 'Album') DESC
			LIMIT $4
		`, normArtists, normAlbum, trackCount, limit)
		if err != nil {
			return nil, err
		}
		exact, scanErr := scanStrings(rows)
		rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
		if len(exact) > 0 {
			return exact, nil
		}
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '500ms'`); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
		SELECT mbid::text
		FROM releases
		WHERE norm_artist = ANY($1::text[]) AND similarity(norm_title, $2) >= 0.3
		ORDER BY
			similarity(norm_title, $2) DESC,
			CASE WHEN $3 > 0 THEN ABS(track_count - $3) ELSE 0 END ASC,
			(status = 'Official') DESC
		LIMIT $4
	`, normArtists, normAlbum, trackCount, limit)
	if err != nil {
		if isQueryCanceled(err) {
			return nil, nil
		}
		return nil, err
	}
	res, scanErr := scanStrings(rows)
	rows.Close()
	if scanErr != nil {
		if isQueryCanceled(scanErr) {
			return nil, nil
		}
		return nil, scanErr
	}
	return res, nil
}

func (s *PostgresStore) GetReleasesWithTracks(ctx context.Context, releaseMBIDs []string) ([]ReleaseRecord, error) {
	if len(releaseMBIDs) == 0 {
		return nil, nil
	}

	rows, err := s.pool.Query(ctx, `
		SELECT
			mbid::text,
			COALESCE(release_group_mbid::text, ''),
			COALESCE(artist_mbid::text, ''),
			title,
			artist_name,
			year,
			first_release_year,
			barcode,
			status,
			primary_type,
			secondary_types,
			disc_count,
			track_count,
			genres
		FROM releases
		WHERE mbid = ANY($1::uuid[])
	`, releaseMBIDs)
	if err != nil {
		return nil, fmt.Errorf("get releases: %w", err)
	}
	defer rows.Close()

	byID := make(map[string]*ReleaseRecord, len(releaseMBIDs))
	order := make([]string, 0, len(releaseMBIDs))
	for rows.Next() {
		var r ReleaseRecord
		var year, firstYear pgtype.Int4
		if err := rows.Scan(
			&r.MBID,
			&r.ReleaseGroupMBID,
			&r.ArtistMBID,
			&r.Title,
			&r.ArtistName,
			&year,
			&firstYear,
			&r.Barcode,
			&r.Status,
			&r.PrimaryType,
			&r.SecondaryTypes,
			&r.DiscCount,
			&r.TrackCount,
			&r.Genres,
		); err != nil {
			return nil, err
		}
		if year.Valid {
			v := int(year.Int32)
			r.Year = &v
		}
		if firstYear.Valid {
			v := int(firstYear.Int32)
			r.FirstReleaseYear = &v
		}
		byID[r.MBID] = &r
		order = append(order, r.MBID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Avoid joining all candidate tracks against the 41M-row recordings table;
	// engine.go enriches the single winning release's matched tracks via GetRecordingsByMBIDs.
	trackRows, err := s.pool.Query(ctx, `
		SELECT
			t.release_mbid::text,
			t.disc_num,
			t.track_num,
			t.recording_mbid::text,
			COALESCE(t.artist_mbid::text, ''),
			t.title,
			t.artist_name,
			t.duration_ms
		FROM tracks t
		WHERE t.release_mbid = ANY($1::uuid[])
		ORDER BY t.release_mbid, t.disc_num, t.track_num
	`, releaseMBIDs)
	if err != nil {
		return nil, fmt.Errorf("get release tracks: %w", err)
	}
	defer trackRows.Close()

	for trackRows.Next() {
		var tr ReleaseTrackRecord
		var dur pgtype.Int4
		if err := trackRows.Scan(
			&tr.ReleaseMBID,
			&tr.DiscNum,
			&tr.TrackNum,
			&tr.RecordingMBID,
			&tr.ArtistMBID,
			&tr.Title,
			&tr.ArtistName,
			&dur,
		); err != nil {
			return nil, err
		}
		if dur.Valid {
			v := int(dur.Int32)
			tr.DurationMs = &v
		}
		if rel, ok := byID[tr.ReleaseMBID]; ok {
			rel.Tracks = append(rel.Tracks, tr)
		}
	}
	if err := trackRows.Err(); err != nil {
		return nil, err
	}

	out := make([]ReleaseRecord, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out, nil
}

func (s *PostgresStore) GetRecordingsByMBIDs(ctx context.Context, recordingMBIDs []string) ([]RecordingRecord, error) {
	if len(recordingMBIDs) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT
			mbid::text,
			COALESCE(artist_mbid::text, ''),
			title,
			artist_name,
			duration_ms,
			COALESCE(primary_release_mbid::text, ''),
			COALESCE(primary_release_group_mbid::text, ''),
			primary_release_title,
			primary_release_year,
			primary_type,
			isrcs,
			genres
		FROM recordings
		WHERE mbid = ANY($1::uuid[])
	`, recordingMBIDs)
	if err != nil {
		return nil, fmt.Errorf("get recordings: %w", err)
	}
	defer rows.Close()
	return scanRecordings(rows)
}

func (s *PostgresStore) SearchRecordingsByMetadata(ctx context.Context, normArtist, normTitle string, durationMs, limit int) ([]RecordingRecord, error) {
	if normArtist == "" && normTitle == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 25
	}

	// Fast path: composite B-tree lookup on exact normalized (artist, title).
	if normArtist != "" && normTitle != "" {
		rows, err := s.pool.Query(ctx, `
			SELECT
				mbid::text,
				COALESCE(artist_mbid::text, ''),
				title,
				artist_name,
				duration_ms,
				COALESCE(primary_release_mbid::text, ''),
				COALESCE(primary_release_group_mbid::text, ''),
				primary_release_title,
				primary_release_year,
				primary_type,
				isrcs,
				genres
			FROM recordings
			WHERE norm_artist = $1 AND norm_title = $2
			ORDER BY
				CASE
					WHEN $3 > 0 AND duration_ms IS NOT NULL THEN ABS(duration_ms - $3)
					WHEN $3 > 0 THEN 60000
					ELSE 0
				END ASC,
				(COALESCE(array_length(isrcs, 1), 0) > 0) DESC,
				(primary_type = 'Album') DESC,
				(duration_ms IS NOT NULL) DESC
			LIMIT $4
		`, normArtist, normTitle, durationMs, limit)
		if err != nil {
			return nil, fmt.Errorf("exact search recordings: %w", err)
		}
		exact, scanErr := scanRecordings(rows)
		rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
		if len(exact) > 0 {
			return exact, nil
		}

		// Fast path 2: artist-scoped B-tree scan bounded to 5,000 recordings so
		// prolific artists cannot trigger unbounded scans.
		if !isGenericArtist(normArtist) && utf8.RuneCountInString(normTitle) >= 3 {
			scoped, err := s.searchRecordingsByArtists(ctx, []string{normArtist}, normTitle, durationMs, limit, false)
			if err != nil {
				return nil, fmt.Errorf("artist-scoped search recordings: %w", err)
			}
			if len(scoped) > 0 {
				return scoped, nil
			}
		}

		// Fast path 3: artist typo fallback via compact KNN GiST on artists (3M rows),
		// then bounded B-tree scan over the top matching artists.
		if !isGenericArtist(normArtist) && utf8.RuneCountInString(normArtist) >= 3 && utf8.RuneCountInString(normTitle) >= 3 {
			artists, err := s.findSimilarArtists(ctx, normArtist, 5)
			if err != nil {
				return nil, fmt.Errorf("fuzzy artist lookup for recordings: %w", err)
			}
			if len(artists) > 0 {
				scoped, err := s.searchRecordingsByArtists(ctx, artists, normTitle, durationMs, limit, true)
				if err != nil {
					return nil, fmt.Errorf("fuzzy-artist search recordings: %w", err)
				}
				if len(scoped) > 0 {
					return scoped, nil
				}
			}
		}
	}

	// Title-only track lookups without artist, ISRC, MBID, or fingerprint are
	// ambiguous across a 41M-row catalog and intentionally do not scan recordings.
	return nil, nil
}

func (s *PostgresStore) searchRecordingsByArtists(ctx context.Context, normArtists []string, normTitle string, durationMs, limit int, tryExact bool) ([]RecordingRecord, error) {
	if tryExact {
		rows, err := s.pool.Query(ctx, `
			SELECT
				mbid::text,
				COALESCE(artist_mbid::text, ''),
				title,
				artist_name,
				duration_ms,
				COALESCE(primary_release_mbid::text, ''),
				COALESCE(primary_release_group_mbid::text, ''),
				primary_release_title,
				primary_release_year,
				primary_type,
				isrcs,
				genres
			FROM recordings
			WHERE norm_artist = ANY($1::text[]) AND norm_title = $2
			ORDER BY
				CASE
					WHEN $3 > 0 AND duration_ms IS NOT NULL THEN ABS(duration_ms - $3)
					WHEN $3 > 0 THEN 60000
					ELSE 0
				END ASC,
				(COALESCE(array_length(isrcs, 1), 0) > 0) DESC,
				(primary_type = 'Album') DESC,
				(duration_ms IS NOT NULL) DESC
			LIMIT $4
		`, normArtists, normTitle, durationMs, limit)
		if err != nil {
			return nil, err
		}
		exact, scanErr := scanRecordings(rows)
		rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
		if len(exact) > 0 {
			return exact, nil
		}
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '500ms'`); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
		SELECT
			mbid::text,
			COALESCE(artist_mbid::text, ''),
			title,
			artist_name,
			duration_ms,
			COALESCE(primary_release_mbid::text, ''),
			COALESCE(primary_release_group_mbid::text, ''),
			primary_release_title,
			primary_release_year,
			primary_type,
			isrcs,
			genres
		FROM recordings
		WHERE norm_artist = ANY($1::text[]) AND similarity(norm_title, $2) >= 0.3
		ORDER BY
			similarity(norm_title, $2) DESC,
			CASE
				WHEN $3 > 0 AND duration_ms IS NOT NULL THEN ABS(duration_ms - $3)
				WHEN $3 > 0 THEN 60000
				ELSE 0
			END ASC,
			(COALESCE(array_length(isrcs, 1), 0) > 0) DESC
		LIMIT $4
	`, normArtists, normTitle, durationMs, limit)
	if err != nil {
		if isQueryCanceled(err) {
			return nil, nil
		}
		return nil, err
	}
	res, scanErr := scanRecordings(rows)
	rows.Close()
	if scanErr != nil {
		if isQueryCanceled(scanErr) {
			return nil, nil
		}
		return nil, scanErr
	}
	return res, nil
}

// findSimilarArtists performs a bounded GIN trigram lookup on the compact
// artists table (3M rows) with high similarity threshold (0.45),
// gin_fuzzy_search_limit=500, and a 300ms statement_timeout cap.
func (s *PostgresStore) findSimilarArtists(ctx context.Context, normArtist string, limit int) ([]string, error) {
	if normArtist == "" || isGenericArtist(normArtist) || utf8.RuneCountInString(normArtist) < 3 {
		return nil, nil
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL pg_trgm.similarity_threshold = 0.45`); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `SET LOCAL gin_fuzzy_search_limit = 500`); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '300ms'`); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `
		SELECT norm_name
		FROM (
			SELECT DISTINCT norm_name, similarity(norm_name, $1) AS sim
			FROM artists
			WHERE norm_name <> '' AND norm_name % $1
		) s
		ORDER BY sim DESC
		LIMIT $2
	`, normArtist, limit)
	if err != nil {
		if isQueryCanceled(err) {
			return nil, nil
		}
		return nil, err
	}
	res, scanErr := scanStrings(rows)
	rows.Close()
	if scanErr != nil {
		if isQueryCanceled(scanErr) {
			return nil, nil
		}
		return nil, scanErr
	}
	return res, nil
}

func (s *PostgresStore) GetArtistGenres(ctx context.Context, artistMBIDs []string) (map[string][]string, error) {
	out := make(map[string][]string)
	if len(artistMBIDs) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT mbid::text, genres
		FROM artists
		WHERE mbid = ANY($1::uuid[]) AND array_length(genres, 1) > 0
	`, artistMBIDs)
	if err != nil {
		return nil, fmt.Errorf("get artist genres: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var mbid string
		var genres []string
		if err := rows.Scan(&mbid, &genres); err != nil {
			return nil, err
		}
		out[mbid] = genres
	}
	return out, rows.Err()
}

func (s *PostgresStore) GetFingerprintsByIDs(ctx context.Context, ids []int64) ([]FingerprintRecord, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, duration_sec, fingerprint, recording_mbids::text[]
		FROM acoustid_fingerprints
		WHERE id = ANY($1)
	`, ids)
	if err != nil {
		return nil, fmt.Errorf("get fingerprints: %w", err)
	}
	defer rows.Close()

	var out []FingerprintRecord
	for rows.Next() {
		var rec FingerprintRecord
		var rawFP []byte
		if err := rows.Scan(&rec.ID, &rec.DurationSec, &rawFP, &rec.RecordingMBIDs); err != nil {
			return nil, err
		}
		_, fp, err := chromaprint.DecodeRaw(rawFP)
		if err != nil {
			return nil, fmt.Errorf("decode stored fingerprint %d: %w", rec.ID, err)
		}
		rec.Fingerprint = fp
		out = append(out, rec)
	}
	return out, rows.Err()
}

type rowScanner interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
}

func scanStrings(rows rowScanner) ([]string, error) {
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func scanRecordings(rows rowScanner) ([]RecordingRecord, error) {
	var out []RecordingRecord
	for rows.Next() {
		var r RecordingRecord
		var dur, year pgtype.Int4
		if err := rows.Scan(
			&r.MBID,
			&r.ArtistMBID,
			&r.Title,
			&r.ArtistName,
			&dur,
			&r.PrimaryReleaseMBID,
			&r.PrimaryReleaseGroupMBID,
			&r.PrimaryReleaseTitle,
			&year,
			&r.PrimaryType,
			&r.ISRCs,
			&r.Genres,
		); err != nil {
			return nil, err
		}
		if dur.Valid {
			v := int(dur.Int32)
			r.DurationMs = &v
		}
		if year.Valid {
			v := int(year.Int32)
			r.PrimaryReleaseYear = &v
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
