package importer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nchapman/tacet-resolver/internal/normalize"
)

// --- Minimal projections of MusicBrainz JSON Data Dump documents ---

type mbGenre struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

type mbArtistCredit struct {
	Name       string `json:"name"`
	JoinPhrase string `json:"joinphrase"`
	Artist     struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"artist"`
}

type mbAlias struct {
	Name string `json:"name"`
}

type mbArtistDoc struct {
	ID      string    `json:"id"`
	Name    string    `json:"name"`
	Aliases []mbAlias `json:"aliases"`
	Genres  []mbGenre `json:"genres"`
}

type mbReleaseGroup struct {
	ID               string    `json:"id"`
	PrimaryType      string    `json:"primary-type"`
	SecondaryTypes   []string  `json:"secondary-types"`
	FirstReleaseDate string    `json:"first-release-date"`
	Genres           []mbGenre `json:"genres"`
}

type mbRecordingDoc struct {
	ID           string           `json:"id"`
	Title        string           `json:"title"`
	Length       *int             `json:"length"`
	ArtistCredit []mbArtistCredit `json:"artist-credit"`
	ISRCs        []string         `json:"isrcs"`
	Genres       []mbGenre        `json:"genres"`
}

type mbTrack struct {
	Position     *int             `json:"position"`
	Title        string           `json:"title"`
	Length       *int             `json:"length"`
	ArtistCredit []mbArtistCredit `json:"artist-credit"`
	Recording    *mbRecordingDoc  `json:"recording"`
}

type mbMedium struct {
	Position int       `json:"position"`
	Tracks   []mbTrack `json:"tracks"`
}

type mbReleaseDoc struct {
	ID           string           `json:"id"`
	Title        string           `json:"title"`
	Date         string           `json:"date"`
	Barcode      string           `json:"barcode"`
	Status       string           `json:"status"`
	ArtistCredit []mbArtistCredit `json:"artist-credit"`
	ReleaseGroup *mbReleaseGroup  `json:"release-group"`
	Genres       []mbGenre        `json:"genres"`
	Media        []mbMedium       `json:"media"`
}

// --- Projected rows for bulk COPY ---

type releaseRow struct {
	mbid             string
	releaseGroupMBID *string
	artistMBID       *string
	title            string
	normTitle        string
	artistName       string
	normArtist       string
	year             *int
	firstReleaseYear *int
	barcode          string
	status           string
	primaryType      string
	secondaryTypes   []string
	discCount        int
	trackCount       int
	genres           []string
}

type recordingRow struct {
	mbid                    string
	artistMBID              *string
	title                   string
	normTitle               string
	artistName              string
	normArtist              string
	durationMs              *int
	primaryReleaseMBID      *string
	primaryReleaseGroupMBID *string
	primaryReleaseTitle     string
	primaryReleaseNormTitle string
	primaryReleaseYear      *int
	primaryType             string
	isrcs                   []string
	genres                  []string
}

type trackRow struct {
	releaseMBID   string
	discNum       int
	trackNum      int
	recordingMBID string
	artistMBID    *string
	title         string
	normTitle     string
	artistName    string
	normArtist    string
	durationMs    *int
}

type isrcRow struct {
	isrc          string
	recordingMBID string
}

type artistRow struct {
	mbid     string
	name     string
	normName string
	aliases  []string
	genres   []string
}

// MusicBrainzImporter streams MusicBrainz JSONL dumps into our compact Postgres schema.
type MusicBrainzImporter struct {
	pool      *pgxpool.Pool
	batchSize int
	logger    *slog.Logger
}

// NewMusicBrainzImporter creates a new MusicBrainz JSONL importer.
func NewMusicBrainzImporter(pool *pgxpool.Pool, batchSize int, logger *slog.Logger) *MusicBrainzImporter {
	if batchSize <= 0 {
		batchSize = 1000
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &MusicBrainzImporter{
		pool:      pool,
		batchSize: batchSize,
		logger:    logger,
	}
}

// ImportReleasesFile streams `release.tar.xz` (or plain `.jsonl`) and upserts
// releases, recordings, tracks, and recording_isrcs.
func (imp *MusicBrainzImporter) ImportReleasesFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "mbdump/release")
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return imp.ImportReleases(ctx, rc)
}

type trackKey struct {
	releaseMBID string
	discNum     int
	trackNum    int
}

// ImportReleases parses JSONL release documents from r and bulk-upserts them.
func (imp *MusicBrainzImporter) ImportReleases(ctx context.Context, r io.Reader) (int64, error) {
	var (
		releases   = make(map[string]releaseRow, imp.batchSize)
		recordings = make(map[string]recordingRow, imp.batchSize*8)
		tracks     = make(map[trackKey]trackRow, imp.batchSize*10)
		isrcs      = make(map[isrcRow]struct{}, imp.batchSize*8)
		total      int64
	)

	flush := func() error {
		if len(releases) == 0 {
			return nil
		}
		if err := imp.flushReleaseBatch(ctx, releases, recordings, tracks, isrcs); err != nil {
			return err
		}
		clear(releases)
		clear(recordings)
		clear(tracks)
		clear(isrcs)
		return nil
	}

	err := ScanJSONL(r, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rel, recs, trs, isrcList, err := parseReleaseLine(line)
		if err != nil {
			imp.logger.Warn("skipping malformed release JSON line", "error", err)
			return nil
		}
		if rel == nil {
			return nil
		}

		releases[rel.mbid] = *rel
		for _, rec := range recs {
			if existing, ok := recordings[rec.mbid]; !ok || preferRecording(rec, existing) {
				recordings[rec.mbid] = rec
			}
		}
		for _, tr := range trs {
			tracks[trackKey{tr.releaseMBID, tr.discNum, tr.trackNum}] = tr
		}
		for _, ir := range isrcList {
			isrcs[ir] = struct{}{}
		}
		total++

		if len(releases) >= imp.batchSize {
			if err := flush(); err != nil {
				return err
			}
			if total%10000 == 0 {
				imp.logger.Info("imported musicbrainz releases", "count", total)
			}
		}
		return nil
	})
	if err != nil {
		return total, err
	}
	if err := flush(); err != nil {
		return total, err
	}
	imp.logger.Info("completed musicbrainz release import", "total_releases", total)
	return total, nil
}

// ImportArtistsFile streams `artist.tar.xz` (or plain `.jsonl`) and upserts artists.
func (imp *MusicBrainzImporter) ImportArtistsFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "mbdump/artist")
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return imp.ImportArtists(ctx, rc)
}

// ImportArtists parses JSONL artist documents from r and bulk-upserts them.
func (imp *MusicBrainzImporter) ImportArtists(ctx context.Context, r io.Reader) (int64, error) {
	var (
		batch = make(map[string]artistRow, imp.batchSize*4)
		total int64
	)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := imp.flushArtistBatch(ctx, batch); err != nil {
			return err
		}
		clear(batch)
		return nil
	}

	err := ScanJSONL(r, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var doc mbArtistDoc
		if err := json.Unmarshal(line, &doc); err != nil {
			imp.logger.Warn("skipping malformed artist JSON line", "error", err)
			return nil
		}
		if !isValidUUID(doc.ID) || doc.Name == "" {
			return nil
		}
		aliases := make([]string, 0, len(doc.Aliases))
		seenAlias := make(map[string]bool, len(doc.Aliases))
		for _, a := range doc.Aliases {
			if a.Name != "" && !seenAlias[a.Name] {
				seenAlias[a.Name] = true
				aliases = append(aliases, a.Name)
			}
		}
		batch[doc.ID] = artistRow{
			mbid:     doc.ID,
			name:     doc.Name,
			normName: normalize.Text(doc.Name),
			aliases:  aliases,
			genres:   extractTopGenres(doc.Genres, 8),
		}
		total++
		if len(batch) >= imp.batchSize*4 {
			if err := flush(); err != nil {
				return err
			}
			if total%50000 == 0 {
				imp.logger.Info("imported musicbrainz artists", "count", total)
			}
		}
		return nil
	})
	if err != nil {
		return total, err
	}
	if err := flush(); err != nil {
		return total, err
	}
	imp.logger.Info("completed musicbrainz artist import", "total_artists", total)
	return total, nil
}

// ImportStandaloneRecordingsFile streams `recording.tar.xz` (or plain `.jsonl`)
// for standalone recordings not attached to any release.
func (imp *MusicBrainzImporter) ImportStandaloneRecordingsFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "mbdump/recording")
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return imp.ImportStandaloneRecordings(ctx, rc)
}

// ImportStandaloneRecordings parses standalone recording JSONL lines and upserts them.
func (imp *MusicBrainzImporter) ImportStandaloneRecordings(ctx context.Context, r io.Reader) (int64, error) {
	recordings := make(map[string]recordingRow, imp.batchSize*2)
	isrcs := make(map[isrcRow]struct{}, imp.batchSize*2)
	var total int64

	flush := func() error {
		if len(recordings) == 0 {
			return nil
		}
		if err := imp.flushReleaseBatch(ctx, nil, recordings, nil, isrcs); err != nil {
			return err
		}
		clear(recordings)
		clear(isrcs)
		return nil
	}

	err := ScanJSONL(r, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var doc mbRecordingDoc
		if err := json.Unmarshal(line, &doc); err != nil {
			return nil
		}
		if !isValidUUID(doc.ID) || doc.Title == "" {
			return nil
		}
		artistName, artistMBID := formatArtistCredit(doc.ArtistCredit)
		cleanISRCs := normalizeISRCs(doc.ISRCs)
		recordings[doc.ID] = recordingRow{
			mbid:       doc.ID,
			artistMBID: artistMBID,
			title:      doc.Title,
			normTitle:  normalize.Text(doc.Title),
			artistName: artistName,
			normArtist: normalize.Text(artistName),
			durationMs: doc.Length,
			isrcs:      cleanISRCs,
			genres:     extractTopGenres(doc.Genres, 5),
		}
		for _, isrc := range cleanISRCs {
			isrcs[isrcRow{isrc: isrc, recordingMBID: doc.ID}] = struct{}{}
		}
		total++
		if len(recordings) >= imp.batchSize*2 {
			return flush()
		}
		return nil
	})
	if err != nil {
		return total, err
	}
	if err := flush(); err != nil {
		return total, err
	}
	imp.logger.Info("completed standalone recording import", "total_recordings", total)
	return total, nil
}

func parseReleaseLine(line []byte) (*releaseRow, []recordingRow, []trackRow, []isrcRow, error) {
	var doc mbReleaseDoc
	if err := json.Unmarshal(line, &doc); err != nil {
		return nil, nil, nil, nil, err
	}
	if !isValidUUID(doc.ID) || doc.Title == "" {
		return nil, nil, nil, nil, nil
	}

	artistName, artistMBID := formatArtistCredit(doc.ArtistCredit)
	var rgMBID *string
	var primaryType string
	var secondaryTypes []string
	var firstYear *int
	var rgGenres []mbGenre
	if doc.ReleaseGroup != nil {
		if isValidUUID(doc.ReleaseGroup.ID) {
			id := doc.ReleaseGroup.ID
			rgMBID = &id
		}
		primaryType = doc.ReleaseGroup.PrimaryType
		secondaryTypes = doc.ReleaseGroup.SecondaryTypes
		firstYear = parseYear(doc.ReleaseGroup.FirstReleaseDate)
		rgGenres = doc.ReleaseGroup.Genres
	}

	relYear := parseYear(doc.Date)
	relGenres := extractTopGenres(append(slices.Clone(doc.Genres), rgGenres...), 5)

	discCount := len(doc.Media)
	if discCount == 0 {
		discCount = 1
	}

	var tracks []trackRow
	var recs []recordingRow
	var isrcList []isrcRow

	for mIdx, med := range doc.Media {
		discNum := med.Position
		if discNum <= 0 {
			discNum = mIdx + 1
		}
		for tIdx, tr := range med.Tracks {
			if tr.Recording == nil || !isValidUUID(tr.Recording.ID) {
				continue
			}
			trackNum := tIdx + 1
			if tr.Position != nil && *tr.Position >= 0 {
				// Preserve position 0 for MusicBrainz pregap tracks so they don't collide with track 1.
				trackNum = *tr.Position
			}

			trTitle := tr.Title
			if trTitle == "" {
				trTitle = tr.Recording.Title
			}
			trArtist, trArtistMBID := formatArtistCredit(tr.ArtistCredit)
			if trArtist == "" {
				trArtist, trArtistMBID = formatArtistCredit(tr.Recording.ArtistCredit)
			}
			if trArtist == "" {
				trArtist, trArtistMBID = artistName, artistMBID
			}
			dur := tr.Length
			if dur == nil {
				dur = tr.Recording.Length
			}

			tracks = append(tracks, trackRow{
				releaseMBID:   doc.ID,
				discNum:       discNum,
				trackNum:      trackNum,
				recordingMBID: tr.Recording.ID,
				artistMBID:    trArtistMBID,
				title:         trTitle,
				normTitle:     normalize.Text(trTitle),
				artistName:    trArtist,
				normArtist:    normalize.Text(trArtist),
				durationMs:    dur,
			})

			recTitle := tr.Recording.Title
			if recTitle == "" {
				recTitle = trTitle
			}
			recArtist, recArtistMBID := formatArtistCredit(tr.Recording.ArtistCredit)
			if recArtist == "" {
				recArtist, recArtistMBID = trArtist, trArtistMBID
			}
			recISRCs := normalizeISRCs(tr.Recording.ISRCs)
			recGenres := extractTopGenres(tr.Recording.Genres, 5)
			if len(recGenres) == 0 {
				recGenres = relGenres
			}
			relID := doc.ID
			recs = append(recs, recordingRow{
				mbid:                    tr.Recording.ID,
				artistMBID:              recArtistMBID,
				title:                   recTitle,
				normTitle:               normalize.Text(recTitle),
				artistName:              recArtist,
				normArtist:              normalize.Text(recArtist),
				durationMs:              tr.Recording.Length,
				primaryReleaseMBID:      &relID,
				primaryReleaseGroupMBID: rgMBID,
				primaryReleaseTitle:     doc.Title,
				primaryReleaseNormTitle: normalize.Text(doc.Title),
				primaryReleaseYear:      firstNonNil(relYear, firstYear),
				primaryType:             primaryType,
				isrcs:                   recISRCs,
				genres:                  recGenres,
			})
			for _, isrc := range recISRCs {
				isrcList = append(isrcList, isrcRow{isrc: isrc, recordingMBID: tr.Recording.ID})
			}
		}
	}

	rel := &releaseRow{
		mbid:             doc.ID,
		releaseGroupMBID: rgMBID,
		artistMBID:       artistMBID,
		title:            doc.Title,
		normTitle:        normalize.Text(doc.Title),
		artistName:       artistName,
		normArtist:       normalize.Text(artistName),
		year:             relYear,
		firstReleaseYear: firstYear,
		barcode:          normalize.Barcode(doc.Barcode),
		status:           doc.Status,
		primaryType:      primaryType,
		secondaryTypes:   nonNilSlice(secondaryTypes),
		discCount:        discCount,
		trackCount:       len(tracks),
		genres:           nonNilSlice(relGenres),
	}
	return rel, recs, tracks, isrcList, nil
}

func (imp *MusicBrainzImporter) flushReleaseBatch(
	ctx context.Context,
	releases map[string]releaseRow,
	recordings map[string]recordingRow,
	tracks map[trackKey]trackRow,
	isrcs map[isrcRow]struct{},
) error {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if len(releases) > 0 {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_releases (LIKE releases INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
			return err
		}
		rows := make([][]any, 0, len(releases))
		for _, r := range releases {
			rows = append(rows, []any{
				r.mbid, r.releaseGroupMBID, r.artistMBID, r.title, r.normTitle,
				r.artistName, r.normArtist, r.year, r.firstReleaseYear, r.barcode,
				r.status, r.primaryType, r.secondaryTypes, r.discCount, r.trackCount, r.genres,
			})
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_releases"}, []string{
			"mbid", "release_group_mbid", "artist_mbid", "title", "norm_title",
			"artist_name", "norm_artist", "year", "first_release_year", "barcode",
			"status", "primary_type", "secondary_types", "disc_count", "track_count", "genres",
		}, pgx.CopyFromRows(rows)); err != nil {
			return fmt.Errorf("copy tmp_releases: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO releases SELECT * FROM tmp_releases
			ON CONFLICT (mbid) DO UPDATE SET
				release_group_mbid = EXCLUDED.release_group_mbid,
				artist_mbid        = EXCLUDED.artist_mbid,
				title              = EXCLUDED.title,
				norm_title         = EXCLUDED.norm_title,
				artist_name        = EXCLUDED.artist_name,
				norm_artist        = EXCLUDED.norm_artist,
				year               = EXCLUDED.year,
				first_release_year = EXCLUDED.first_release_year,
				barcode            = EXCLUDED.barcode,
				status             = EXCLUDED.status,
				primary_type       = EXCLUDED.primary_type,
				secondary_types    = EXCLUDED.secondary_types,
				disc_count         = EXCLUDED.disc_count,
				track_count        = EXCLUDED.track_count,
				genres             = EXCLUDED.genres
		`); err != nil {
			return fmt.Errorf("upsert releases: %w", err)
		}
	}

	if len(recordings) > 0 {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_recordings (LIKE recordings INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
			return err
		}
		rows := make([][]any, 0, len(recordings))
		for _, r := range recordings {
			rows = append(rows, []any{
				r.mbid, r.artistMBID, r.title, r.normTitle, r.artistName, r.normArtist,
				r.durationMs, r.primaryReleaseMBID, r.primaryReleaseGroupMBID,
				r.primaryReleaseTitle, r.primaryReleaseNormTitle, r.primaryReleaseYear,
				r.primaryType, nonNilSlice(r.isrcs), nonNilSlice(r.genres),
			})
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_recordings"}, []string{
			"mbid", "artist_mbid", "title", "norm_title", "artist_name", "norm_artist",
			"duration_ms", "primary_release_mbid", "primary_release_group_mbid",
			"primary_release_title", "primary_release_norm_title", "primary_release_year",
			"primary_type", "isrcs", "genres",
		}, pgx.CopyFromRows(rows)); err != nil {
			return fmt.Errorf("copy tmp_recordings: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO recordings SELECT * FROM tmp_recordings
			ON CONFLICT (mbid) DO UPDATE SET
				artist_mbid                = COALESCE(EXCLUDED.artist_mbid, recordings.artist_mbid),
				title                      = EXCLUDED.title,
				norm_title                 = EXCLUDED.norm_title,
				artist_name                = EXCLUDED.artist_name,
				norm_artist                = EXCLUDED.norm_artist,
				duration_ms                = COALESCE(EXCLUDED.duration_ms, recordings.duration_ms),
				primary_release_mbid       = CASE WHEN recordings.primary_type = 'Album' THEN recordings.primary_release_mbid ELSE COALESCE(EXCLUDED.primary_release_mbid, recordings.primary_release_mbid) END,
				primary_release_group_mbid = CASE WHEN recordings.primary_type = 'Album' THEN recordings.primary_release_group_mbid ELSE COALESCE(EXCLUDED.primary_release_group_mbid, recordings.primary_release_group_mbid) END,
				primary_release_title      = CASE WHEN recordings.primary_type = 'Album' THEN recordings.primary_release_title ELSE COALESCE(NULLIF(EXCLUDED.primary_release_title, ''), recordings.primary_release_title) END,
				primary_release_norm_title = CASE WHEN recordings.primary_type = 'Album' THEN recordings.primary_release_norm_title ELSE COALESCE(NULLIF(EXCLUDED.primary_release_norm_title, ''), recordings.primary_release_norm_title) END,
				primary_release_year       = CASE WHEN recordings.primary_type = 'Album' THEN recordings.primary_release_year ELSE COALESCE(EXCLUDED.primary_release_year, recordings.primary_release_year) END,
				primary_type               = CASE WHEN recordings.primary_type = 'Album' THEN recordings.primary_type ELSE COALESCE(NULLIF(EXCLUDED.primary_type, ''), recordings.primary_type) END,
				isrcs                      = CASE WHEN array_length(EXCLUDED.isrcs, 1) > 0 THEN EXCLUDED.isrcs ELSE recordings.isrcs END,
				genres                     = CASE WHEN array_length(EXCLUDED.genres, 1) > 0 THEN EXCLUDED.genres ELSE recordings.genres END
		`); err != nil {
			return fmt.Errorf("upsert recordings: %w", err)
		}
	}

	if len(tracks) > 0 {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_tracks (LIKE tracks INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
			return err
		}
		rows := make([][]any, 0, len(tracks))
		for _, t := range tracks {
			rows = append(rows, []any{
				t.releaseMBID, t.discNum, t.trackNum, t.recordingMBID, t.artistMBID,
				t.title, t.normTitle, t.artistName, t.normArtist, t.durationMs,
			})
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_tracks"}, []string{
			"release_mbid", "disc_num", "track_num", "recording_mbid", "artist_mbid",
			"title", "norm_title", "artist_name", "norm_artist", "duration_ms",
		}, pgx.CopyFromRows(rows)); err != nil {
			return fmt.Errorf("copy tmp_tracks: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO tracks SELECT * FROM tmp_tracks
			ON CONFLICT (release_mbid, disc_num, track_num) DO UPDATE SET
				recording_mbid = EXCLUDED.recording_mbid,
				artist_mbid    = EXCLUDED.artist_mbid,
				title          = EXCLUDED.title,
				norm_title     = EXCLUDED.norm_title,
				artist_name    = EXCLUDED.artist_name,
				norm_artist    = EXCLUDED.norm_artist,
				duration_ms    = EXCLUDED.duration_ms
		`); err != nil {
			return fmt.Errorf("upsert tracks: %w", err)
		}
	}

	if len(isrcs) > 0 {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_isrcs (LIKE recording_isrcs INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
			return err
		}
		rows := make([][]any, 0, len(isrcs))
		for ir := range isrcs {
			rows = append(rows, []any{ir.isrc, ir.recordingMBID})
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_isrcs"}, []string{"isrc", "recording_mbid"}, pgx.CopyFromRows(rows)); err != nil {
			return fmt.Errorf("copy tmp_isrcs: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO recording_isrcs SELECT * FROM tmp_isrcs
			ON CONFLICT (isrc, recording_mbid) DO NOTHING
		`); err != nil {
			return fmt.Errorf("upsert recording_isrcs: %w", err)
		}
	}

	return tx.Commit(ctx)
}

func (imp *MusicBrainzImporter) flushArtistBatch(ctx context.Context, artists map[string]artistRow) error {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_artists (LIKE artists INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(artists))
	for _, a := range artists {
		rows = append(rows, []any{a.mbid, a.name, a.normName, nonNilSlice(a.aliases), nonNilSlice(a.genres)})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_artists"}, []string{
		"mbid", "name", "norm_name", "aliases", "genres",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_artists: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO artists SELECT * FROM tmp_artists
		ON CONFLICT (mbid) DO UPDATE SET
			name      = EXCLUDED.name,
			norm_name = EXCLUDED.norm_name,
			aliases   = EXCLUDED.aliases,
			genres    = EXCLUDED.genres
	`); err != nil {
		return fmt.Errorf("upsert artists: %w", err)
	}
	return tx.Commit(ctx)
}

func formatArtistCredit(credits []mbArtistCredit) (string, *string) {
	if len(credits) == 0 {
		return "", nil
	}
	var b strings.Builder
	var firstMBID *string
	for _, c := range credits {
		name := c.Name
		if name == "" {
			name = c.Artist.Name
		}
		b.WriteString(name)
		b.WriteString(c.JoinPhrase)
		if firstMBID == nil && isValidUUID(c.Artist.ID) {
			id := c.Artist.ID
			firstMBID = &id
		}
	}
	return strings.TrimSpace(b.String()), firstMBID
}

func extractTopGenres(genres []mbGenre, limit int) []string {
	if len(genres) == 0 {
		return nil
	}
	counts := make(map[string]int, len(genres))
	for _, g := range genres {
		name := strings.ToLower(strings.TrimSpace(g.Name))
		if name == "" {
			continue
		}
		counts[name] += max(g.Count, 1)
	}
	type pair struct {
		name  string
		count int
	}
	pairs := make([]pair, 0, len(counts))
	for k, v := range counts {
		pairs = append(pairs, pair{k, v})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].count != pairs[j].count {
			return pairs[i].count > pairs[j].count
		}
		return pairs[i].name < pairs[j].name
	})
	if len(pairs) > limit {
		pairs = pairs[:limit]
	}
	out := make([]string, len(pairs))
	for i, p := range pairs {
		out[i] = p.name
	}
	return out
}

func normalizeISRCs(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(raw))
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		n := normalize.ISRC(s)
		if n != "" && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out
}

func parseYear(dateStr string) *int {
	dateStr = strings.TrimSpace(dateStr)
	if len(dateStr) < 4 {
		return nil
	}
	y, err := strconv.Atoi(dateStr[:4])
	if err != nil || y < 1800 || y > 2100 {
		return nil
	}
	return &y
}

func preferRecording(cand, existing recordingRow) bool {
	if strings.EqualFold(cand.primaryType, "Album") && !strings.EqualFold(existing.primaryType, "Album") {
		return true
	}
	if len(cand.isrcs) > len(existing.isrcs) {
		return true
	}
	return false
}

func firstNonNil(a, b *int) *int {
	if a != nil {
		return a
	}
	return b
}

func nonNilSlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
