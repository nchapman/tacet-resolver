package importer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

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
		ID     string    `json:"id"`
		Name   string    `json:"name"`
		Genres []mbGenre `json:"genres"`
	} `json:"artist"`
}

type mbAlias struct {
	Name string `json:"name"`
}

type mbArtistDoc struct {
	ID             string       `json:"id"`
	Name           string       `json:"name"`
	Type           string       `json:"type"`
	Gender         string       `json:"gender"`
	Country        string       `json:"country"`
	Area           *mbArea      `json:"area"`
	BeginArea      *mbArea      `json:"begin-area"`
	LifeSpan       *mbLifeSpan  `json:"life-span"`
	Disambiguation string       `json:"disambiguation"`
	Aliases        []mbAlias    `json:"aliases"`
	Genres         []mbGenre    `json:"genres"`
	Tags           []mbGenre    `json:"tags"`
	Relations      []mbRelation `json:"relations"`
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
	Tags         []mbGenre        `json:"tags"`
	Relations    []mbRelation     `json:"relations"`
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
	Format   string    `json:"format"`
	Tracks   []mbTrack `json:"tracks"`
}

type mbReleaseDoc struct {
	ID             string           `json:"id"`
	Title          string           `json:"title"`
	Date           string           `json:"date"`
	Country        string           `json:"country"`
	Barcode        string           `json:"barcode"`
	Status         string           `json:"status"`
	Disambiguation string           `json:"disambiguation"`
	ArtistCredit   []mbArtistCredit `json:"artist-credit"`
	ReleaseGroup   *mbReleaseGroup  `json:"release-group"`
	LabelInfo      []mbLabelInfo    `json:"label-info"`
	Genres         []mbGenre        `json:"genres"`
	Media          []mbMedium       `json:"media"`
	Relations      []mbRelation     `json:"relations"`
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

type trackKey struct {
	releaseMBID string
	discNum     int
	trackNum    int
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

type parsedRelease struct {
	rel      releaseRow
	detail   releaseDetailRow
	labels   []releaseLabelRow
	artists  []entityArtistRow
	credits  []creditRow
	places   []entityPlaceRow
	recWorks []recordingWorkRow
	recRels  []recordingRelationRow
	recTags  []recordingTagRow
	recs     []recordingRow
	tracks   []trackRow
	isrcs    []isrcRow
}

// MusicBrainzImporter streams MusicBrainz JSONL dumps into our compact Postgres
// schema using parallel JSON parsing and batched Postgres COPY upserts.
type MusicBrainzImporter struct {
	pool      *pgxpool.Pool
	batchSize int
	workers   int
	logger    *slog.Logger
}

// NewMusicBrainzImporter creates a new high-throughput MusicBrainz JSONL importer.
func NewMusicBrainzImporter(pool *pgxpool.Pool, batchSize int, logger *slog.Logger) *MusicBrainzImporter {
	if batchSize <= 0 {
		batchSize = 2500
	}
	if logger == nil {
		logger = slog.Default()
	}
	workers := min(runtime.GOMAXPROCS(0), 16)
	if workers < 2 {
		workers = 2
	}
	return &MusicBrainzImporter{
		pool:      pool,
		batchSize: batchSize,
		workers:   workers,
		logger:    logger,
	}
}

// SetWorkers overrides the JSON parsing worker count.
func (imp *MusicBrainzImporter) SetWorkers(n int) {
	if n > 0 {
		imp.workers = n
	}
}

var secondaryIndexDrops = []string{
	`DROP INDEX IF EXISTS idx_releases_barcode`,
	`DROP INDEX IF EXISTS idx_releases_norm_artist_title`,
	`DROP INDEX IF EXISTS idx_releases_norm_title`,
	`DROP INDEX IF EXISTS idx_releases_norm_title_trgm`,
	`DROP INDEX IF EXISTS idx_releases_norm_artist_trgm`,
	`DROP INDEX IF EXISTS idx_artists_norm_name_gist`,
	`DROP INDEX IF EXISTS idx_artists_norm_name_trgm`,
	`DROP INDEX IF EXISTS idx_recordings_norm_artist_title`,
	`DROP INDEX IF EXISTS idx_recordings_norm_title_trgm`,
	`DROP INDEX IF EXISTS idx_recordings_norm_artist_trgm`,
	`DROP INDEX IF EXISTS idx_tracks_recording_mbid`,
	`DROP INDEX IF EXISTS idx_tracks_recording_mbid_cov`,
	`DROP INDEX IF EXISTS idx_recording_isrcs_recording_mbid`,
}

var secondaryIndexCreates = []struct {
	name string
	ddl  string
}{
	{"idx_releases_barcode", `CREATE INDEX IF NOT EXISTS idx_releases_barcode ON releases (barcode) WHERE barcode <> ''`},
	{"idx_releases_norm_artist_title", `CREATE INDEX IF NOT EXISTS idx_releases_norm_artist_title ON releases (norm_artist, norm_title)`},
	{"idx_releases_norm_title", `CREATE INDEX IF NOT EXISTS idx_releases_norm_title ON releases (norm_title) WHERE norm_title <> ''`},
	{"idx_recordings_norm_artist_title", `CREATE INDEX IF NOT EXISTS idx_recordings_norm_artist_title ON recordings (norm_artist, norm_title)`},
	{"idx_tracks_recording_mbid_cov", `CREATE INDEX IF NOT EXISTS idx_tracks_recording_mbid_cov ON tracks (recording_mbid) INCLUDE (release_mbid)`},
	{"idx_artists_norm_name_trgm", `CREATE INDEX IF NOT EXISTS idx_artists_norm_name_trgm ON artists USING gin (norm_name gin_trgm_ops) WITH (fastupdate = off) WHERE norm_name <> ''`},
}

// DropSecondaryIndexes removes secondary and GIN trigram indexes prior to a
// large bulk import so Postgres COPY/upsert does not thrash GIN indexes.
func (imp *MusicBrainzImporter) DropSecondaryIndexes(ctx context.Context) error {
	imp.logger.Info("dropping secondary/GIN indexes for bulk import")
	for _, stmt := range secondaryIndexDrops {
		if _, err := imp.pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("drop index (%s): %w", stmt, err)
		}
	}
	return nil
}

// RebuildSecondaryIndexes recreates all secondary and GIN trigram indexes in
// parallel and runs ANALYZE on catalog tables.
func (imp *MusicBrainzImporter) RebuildSecondaryIndexes(ctx context.Context) error {
	start := time.Now()
	imp.logger.Info("rebuilding secondary and GIN trigram indexes")

	// Build indexes concurrently across separate connections (up to 3 at a time
	// so we don't starve maintenance_work_mem).
	sem := make(chan struct{}, 3)
	errCh := make(chan error, len(secondaryIndexCreates))
	var wg sync.WaitGroup

	for _, idx := range secondaryIndexCreates {
		wg.Add(1)
		go func(name, ddl string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			t0 := time.Now()
			imp.logger.Info("building index", "index", name)
			if _, err := imp.pool.Exec(ctx, ddl); err != nil {
				errCh <- fmt.Errorf("create index %s: %w", name, err)
				return
			}
			imp.logger.Info("index built", "index", name, "elapsed", time.Since(t0).Round(time.Millisecond))
		}(idx.name, idx.ddl)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}

	imp.logger.Info("running VACUUM ANALYZE on catalog tables")
	for _, tbl := range []string{"artists", "releases", "recordings", "tracks", "recording_isrcs"} {
		if _, err := imp.pool.Exec(ctx, "VACUUM (ANALYZE) "+tbl); err != nil {
			return fmt.Errorf("vacuum analyze %s: %w", tbl, err)
		}
	}

	imp.logger.Info("indexes rebuilt and analyzed", "elapsed", time.Since(start).Round(time.Second))
	return nil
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

// ImportReleases parses JSONL release documents from r in parallel and bulk-upserts them.
func (imp *MusicBrainzImporter) ImportReleases(ctx context.Context, r io.Reader) (int64, error) {
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	rawCh := make(chan [][]byte, imp.workers*2)
	parsedCh := make(chan []parsedRelease, imp.workers*2)

	// Stage 1: Parse JSONL chunks across worker goroutines.
	var parseWG sync.WaitGroup
	for i := 0; i < imp.workers; i++ {
		parseWG.Add(1)
		go func() {
			defer parseWG.Done()
			for chunk := range rawCh {
				out := make([]parsedRelease, 0, len(chunk))
				for _, line := range chunk {
					pr, err := parseReleaseLine(line)
					if err != nil || pr == nil {
						continue
					}
					out = append(out, *pr)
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

	// Stage 2: Writer goroutine aggregates parsed releases and flushes COPY batches.
	var (
		total    int64
		writeErr error
		writeWG  sync.WaitGroup
	)
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		releases := make(map[string]releaseRow, imp.batchSize)
		releaseDetails := make(map[string]releaseDetailRow, imp.batchSize)
		releaseLabels := make(map[releaseLabelKey]releaseLabelRow, imp.batchSize*2)
		entityArtists := make(map[entityArtistKey]entityArtistRow, imp.batchSize*2)
		credits := make(map[creditKey]creditRow, imp.batchSize*4)
		places := make(map[entityPlaceKey]entityPlaceRow, imp.batchSize)
		recWorks := make(map[recordingWorkKey]recordingWorkRow, imp.batchSize*4)
		recRels := make(map[recordingRelKey]recordingRelationRow, imp.batchSize)
		recTags := make(map[string]recordingTagRow, imp.batchSize)
		recordings := make(map[string]recordingRow, imp.batchSize*8)
		tracks := make(map[trackKey]trackRow, imp.batchSize*10)
		isrcs := make(map[isrcRow]struct{}, imp.batchSize*8)

		flush := func() error {
			if len(releases) == 0 {
				return nil
			}
			if err := imp.flushReleaseBatch(
				ctx, releases, releaseDetails, releaseLabels, entityArtists, credits, places,
				recWorks, recRels, recTags,
				recordings, tracks, isrcs,
			); err != nil {
				return err
			}
			clear(releases)
			clear(releaseDetails)
			clear(releaseLabels)
			clear(entityArtists)
			clear(credits)
			clear(places)
			clear(recWorks)
			clear(recRels)
			clear(recTags)
			clear(recordings)
			clear(tracks)
			clear(isrcs)
			return nil
		}

		for batch := range parsedCh {
			for _, pr := range batch {
				releases[pr.rel.mbid] = pr.rel
				releaseDetails[pr.detail.releaseMBID] = pr.detail
				for _, l := range pr.labels {
					releaseLabels[releaseLabelKey{l.releaseMBID, l.labelMBID, l.catalogNumber}] = l
				}
				for _, a := range pr.artists {
					entityArtists[entityArtistKey{a.entityType, a.entityMBID, a.position}] = a
				}
				for _, c := range pr.credits {
					addCredit(credits, c)
				}
				for _, p := range pr.places {
					places[entityPlaceKey{p.entityType, p.entityMBID, p.placeMBID, p.relationType}] = p
				}
				for _, rw := range pr.recWorks {
					recWorks[recordingWorkKey{rw.recordingMBID, rw.workMBID}] = rw
				}
				for _, rr := range pr.recRels {
					recRels[recordingRelKey{rr.srcRecordingMBID, rr.dstRecordingMBID, rr.relationType}] = rr
				}
				for _, rt := range pr.recTags {
					recTags[rt.recordingMBID] = rt
				}
				for _, rec := range pr.recs {
					if existing, ok := recordings[rec.mbid]; !ok || preferRecording(rec, existing) {
						recordings[rec.mbid] = rec
					}
				}
				for _, tr := range pr.tracks {
					tracks[trackKey{tr.releaseMBID, tr.discNum, tr.trackNum}] = tr
				}
				for _, ir := range pr.isrcs {
					isrcs[ir] = struct{}{}
				}
				total++
			}
			if len(releases) >= imp.batchSize {
				if err := flush(); err != nil {
					writeErr = err
					cancel()
					return
				}
				if total%25000 < int64(imp.batchSize) {
					rate := float64(total) / mathMax(time.Since(start).Seconds(), 0.001)
					imp.logger.Info("imported musicbrainz releases", "count", total, "releases_per_sec", int(rate))
				}
			}
		}
		if err := flush(); err != nil {
			writeErr = err
			cancel()
		}
	}()

	// Stage 0: Stream lines into chunks of 128 and feed workers.
	const chunkLines = 128
	chunk := make([][]byte, 0, chunkLines)
	scanErr := ScanJSONL(r, func(line []byte) error {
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
	if scanErr != nil {
		return total, scanErr
	}
	elapsed := time.Since(start)
	imp.logger.Info("completed musicbrainz release import",
		"total_releases", total,
		"elapsed", elapsed.Round(time.Second),
		"releases_per_sec", int(float64(total)/mathMax(elapsed.Seconds(), 0.001)),
	)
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

// ImportArtists parses JSONL artist documents from r in parallel and bulk-upserts them.
func (imp *MusicBrainzImporter) ImportArtists(ctx context.Context, r io.Reader) (int64, error) {
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type parsedArtist struct {
		row    artistRow
		detail artistDetailRow
		rels   []artistRelationRow
	}

	rawCh := make(chan [][]byte, imp.workers*2)
	parsedCh := make(chan []parsedArtist, imp.workers*2)

	var parseWG sync.WaitGroup
	for i := 0; i < imp.workers; i++ {
		parseWG.Add(1)
		go func() {
			defer parseWG.Done()
			for chunk := range rawCh {
				out := make([]parsedArtist, 0, len(chunk))
				for _, line := range chunk {
					var doc mbArtistDoc
					if err := json.Unmarshal(line, &doc); err != nil {
						continue
					}
					if !isValidUUID(doc.ID) || doc.Name == "" {
						continue
					}
					aliases := make([]string, 0, len(doc.Aliases))
					seenAlias := make(map[string]bool, len(doc.Aliases))
					for _, a := range doc.Aliases {
						if a.Name != "" && !seenAlias[a.Name] {
							seenAlias[a.Name] = true
							aliases = append(aliases, a.Name)
						}
					}
					detail, rels := extractArtistExtended(doc)
					out = append(out, parsedArtist{
						row: artistRow{
							mbid:     doc.ID,
							name:     doc.Name,
							normName: normalize.Text(doc.Name),
							aliases:  aliases,
							genres:   extractTopGenres(doc.Genres, 8),
						},
						detail: detail,
						rels:   rels,
					})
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
	flushLimit := imp.batchSize * 4
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		batch := make(map[string]artistRow, flushLimit)
		details := make(map[string]artistDetailRow, flushLimit)
		rels := make(map[artistRelKey]artistRelationRow, flushLimit)
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if err := imp.flushArtistBatch(ctx, batch, details, rels); err != nil {
				return err
			}
			clear(batch)
			clear(details)
			clear(rels)
			return nil
		}
		for rows := range parsedCh {
			for _, a := range rows {
				batch[a.row.mbid] = a.row
				details[a.detail.artistMBID] = a.detail
				for _, r := range a.rels {
					rels[artistRelKey{r.srcArtistMBID, r.dstArtistMBID, r.relationType}] = r
				}
				total++
			}
			if len(batch) >= flushLimit {
				if err := flush(); err != nil {
					writeErr = err
					cancel()
					return
				}
				if total%100000 < int64(flushLimit) {
					rate := float64(total) / mathMax(time.Since(start).Seconds(), 0.001)
					imp.logger.Info("imported musicbrainz artists", "count", total, "artists_per_sec", int(rate))
				}
			}
		}
		if err := flush(); err != nil {
			writeErr = err
			cancel()
		}
	}()

	const chunkLines = 512
	chunk := make([][]byte, 0, chunkLines)
	scanErr := ScanJSONL(r, func(line []byte) error {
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
	if scanErr != nil {
		return total, scanErr
	}
	elapsed := time.Since(start)
	imp.logger.Info("completed musicbrainz artist import",
		"total_artists", total,
		"elapsed", elapsed.Round(time.Second),
		"artists_per_sec", int(float64(total)/mathMax(elapsed.Seconds(), 0.001)),
	)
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

// ImportStandaloneRecordings parses recording JSONL lines in parallel and
// upserts recordings, ISRCs, and extended recording credits/works/relations/places/tags.
func (imp *MusicBrainzImporter) ImportStandaloneRecordings(ctx context.Context, r io.Reader) (int64, error) {
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type parsedRec struct {
		rec     recordingRow
		isrcs   []isrcRow
		artists []entityArtistRow
		credits []creditRow
		works   []recordingWorkRow
		recRels []recordingRelationRow
		places  []entityPlaceRow
		tags    *recordingTagRow
	}

	rawCh := make(chan [][]byte, imp.workers*2)
	parsedCh := make(chan []parsedRec, imp.workers*2)

	var parseWG sync.WaitGroup
	for i := 0; i < imp.workers; i++ {
		parseWG.Add(1)
		go func() {
			defer parseWG.Done()
			for chunk := range rawCh {
				out := make([]parsedRec, 0, len(chunk))
				for _, line := range chunk {
					var doc mbRecordingDoc
					if err := json.Unmarshal(line, &doc); err != nil {
						continue
					}
					if !isValidUUID(doc.ID) || doc.Title == "" {
						continue
					}
					artistName, artistMBID, artistGenres := formatArtistCredit(doc.ArtistCredit)
					cleanISRCs := normalizeISRCs(doc.ISRCs)
					genres := extractTopGenres(doc.Genres, 5)
					if len(genres) == 0 {
						genres = artistGenres
					}
					isrcList := make([]isrcRow, 0, len(cleanISRCs))
					for _, isrc := range cleanISRCs {
						isrcList = append(isrcList, isrcRow{isrc: isrc, recordingMBID: doc.ID})
					}
					ea, creds, works, recRels, places, recTag := extractRecordingExtended(doc)
					out = append(out, parsedRec{
						rec: recordingRow{
							mbid:       doc.ID,
							artistMBID: artistMBID,
							title:      doc.Title,
							normTitle:  normalize.Text(doc.Title),
							artistName: artistName,
							normArtist: normalize.Text(artistName),
							durationMs: doc.Length,
							isrcs:      cleanISRCs,
							genres:     genres,
						},
						isrcs:   isrcList,
						artists: ea,
						credits: creds,
						works:   works,
						recRels: recRels,
						places:  places,
						tags:    recTag,
					})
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
	flushLimit := imp.batchSize * 2
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		recordings := make(map[string]recordingRow, flushLimit)
		isrcs := make(map[isrcRow]struct{}, flushLimit)
		entityArtists := make(map[entityArtistKey]entityArtistRow, flushLimit)
		credits := make(map[creditKey]creditRow, flushLimit)
		works := make(map[recordingWorkKey]recordingWorkRow, flushLimit)
		recRels := make(map[recordingRelKey]recordingRelationRow, flushLimit/4)
		places := make(map[entityPlaceKey]entityPlaceRow, flushLimit/4)
		recTags := make(map[string]recordingTagRow, flushLimit/4)

		flush := func() error {
			if len(recordings) == 0 {
				return nil
			}
			if err := imp.flushStandaloneRecordingBatch(
				ctx, recordings, isrcs, entityArtists, credits, works, recRels, places, recTags,
			); err != nil {
				return err
			}
			clear(recordings)
			clear(isrcs)
			clear(entityArtists)
			clear(credits)
			clear(works)
			clear(recRels)
			clear(places)
			clear(recTags)
			return nil
		}

		for batch := range parsedCh {
			for _, pr := range batch {
				recordings[pr.rec.mbid] = pr.rec
				for _, ir := range pr.isrcs {
					isrcs[ir] = struct{}{}
				}
				for _, a := range pr.artists {
					entityArtists[entityArtistKey{a.entityType, a.entityMBID, a.position}] = a
				}
				for _, c := range pr.credits {
					addCredit(credits, c)
				}
				for _, w := range pr.works {
					works[recordingWorkKey{w.recordingMBID, w.workMBID}] = w
				}
				for _, rr := range pr.recRels {
					recRels[recordingRelKey{rr.srcRecordingMBID, rr.dstRecordingMBID, rr.relationType}] = rr
				}
				for _, p := range pr.places {
					places[entityPlaceKey{p.entityType, p.entityMBID, p.placeMBID, p.relationType}] = p
				}
				if pr.tags != nil {
					recTags[pr.tags.recordingMBID] = *pr.tags
				}
				total++
			}
			if len(recordings) >= flushLimit {
				if err := flush(); err != nil {
					writeErr = err
					cancel()
					return
				}
				if total%500000 < int64(flushLimit) {
					rate := float64(total) / mathMax(time.Since(start).Seconds(), 0.001)
					imp.logger.Info("imported standalone recordings", "count", total, "recordings_per_sec", int(rate))
				}
			}
		}
		if writeErr == nil {
			if err := flush(); err != nil {
				writeErr = err
			}
		}
	}()

	scanErr := scanChunks(ctx, r, 512, rawCh)
	close(rawCh)
	writeWG.Wait()

	if writeErr != nil {
		return total, writeErr
	}
	if scanErr != nil {
		return total, scanErr
	}
	imp.logger.Info("completed standalone recording import",
		"total_recordings", total,
		"elapsed", time.Since(start).Round(time.Second),
	)
	return total, nil
}

func parseReleaseLine(line []byte) (*parsedRelease, error) {
	var doc mbReleaseDoc
	if err := json.Unmarshal(line, &doc); err != nil {
		return nil, err
	}
	if !isValidUUID(doc.ID) || doc.Title == "" {
		return nil, nil
	}

	artistName, artistMBID, relArtistGenres := formatArtistCredit(doc.ArtistCredit)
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
	if len(relGenres) == 0 {
		relGenres = relArtistGenres
	}

	discCount := len(doc.Media)
	if discCount == 0 {
		discCount = 1
	}

	var tracks []trackRow
	var recs []recordingRow
	var isrcList []isrcRow
	var recEA []entityArtistRow
	var recCreds []creditRow
	var recWorks []recordingWorkRow
	var recRels []recordingRelationRow
	var recPlace []entityPlaceRow
	var recTags []recordingTagRow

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
			trArtist, trArtistMBID, trArtistGenres := formatArtistCredit(tr.ArtistCredit)
			if trArtist == "" {
				trArtist, trArtistMBID, trArtistGenres = formatArtistCredit(tr.Recording.ArtistCredit)
			}
			if trArtist == "" {
				trArtist, trArtistMBID, trArtistGenres = artistName, artistMBID, relArtistGenres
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
			recArtist, recArtistMBID, recArtistGenres := formatArtistCredit(tr.Recording.ArtistCredit)
			if recArtist == "" {
				recArtist, recArtistMBID, recArtistGenres = trArtist, trArtistMBID, trArtistGenres
			}
			recISRCs := normalizeISRCs(tr.Recording.ISRCs)
			recGenres := extractTopGenres(tr.Recording.Genres, 5)
			if len(recGenres) == 0 {
				recGenres = relGenres
			}
			if len(recGenres) == 0 {
				recGenres = recArtistGenres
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

			// Extract extended recording metadata (credits, works, sample/remix
			// lineage, studios, multi-artist credits, sparse tags) embedded in
			// release.tar.xz tracks — MusicBrainz's recording.tar.xz only holds
			// ~159k standalone recordings not attached to releases.
			tEA, tCreds, tWorks, tRels, tPlaces, tTag := extractRecordingExtended(*tr.Recording)
			recEA = append(recEA, tEA...)
			recCreds = append(recCreds, tCreds...)
			recWorks = append(recWorks, tWorks...)
			recRels = append(recRels, tRels...)
			recPlace = append(recPlace, tPlaces...)
			if tTag != nil {
				recTags = append(recTags, *tTag)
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
	detail, labels, ea, creds, places := extractReleaseExtended(doc, rgMBID)
	ea = append(ea, recEA...)
	creds = append(creds, recCreds...)
	places = append(places, recPlace...)
	return &parsedRelease{
		rel:      *rel,
		detail:   detail,
		labels:   labels,
		artists:  ea,
		credits:  creds,
		places:   places,
		recWorks: recWorks,
		recRels:  recRels,
		recTags:  recTags,
		recs:     recs,
		tracks:   tracks,
		isrcs:    isrcList,
	}, nil
}

func (imp *MusicBrainzImporter) flushReleaseBatch(
	ctx context.Context,
	releases map[string]releaseRow,
	releaseDetails map[string]releaseDetailRow,
	releaseLabels map[releaseLabelKey]releaseLabelRow,
	entityArtists map[entityArtistKey]entityArtistRow,
	credits map[creditKey]creditRow,
	places map[entityPlaceKey]entityPlaceRow,
	recWorks map[recordingWorkKey]recordingWorkRow,
	recRels map[recordingRelKey]recordingRelationRow,
	recTags map[string]recordingTagRow,
	recordings map[string]recordingRow,
	tracks map[trackKey]trackRow,
	isrcs map[isrcRow]struct{},
) error {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
		return err
	}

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
			ORDER BY release_mbid, disc_num, track_num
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

	if err := upsertReleaseDetailsTx(ctx, tx, releaseDetails); err != nil {
		return err
	}
	if err := upsertReleaseLabelsTx(ctx, tx, releaseLabels); err != nil {
		return err
	}
	if err := upsertEntityArtistsTx(ctx, tx, entityArtists); err != nil {
		return err
	}
	if err := upsertCreditsTx(ctx, tx, credits); err != nil {
		return err
	}
	if err := upsertEntityPlacesTx(ctx, tx, places); err != nil {
		return err
	}
	if err := upsertRecordingWorksTx(ctx, tx, recWorks); err != nil {
		return err
	}
	if err := upsertRecordingRelationsTx(ctx, tx, recRels); err != nil {
		return err
	}
	if err := upsertRecordingTagsTx(ctx, tx, recTags); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (imp *MusicBrainzImporter) flushStandaloneRecordingBatch(
	ctx context.Context,
	recordings map[string]recordingRow,
	isrcs map[isrcRow]struct{},
	entityArtists map[entityArtistKey]entityArtistRow,
	credits map[creditKey]creditRow,
	works map[recordingWorkKey]recordingWorkRow,
	recRels map[recordingRelKey]recordingRelationRow,
	places map[entityPlaceKey]entityPlaceRow,
	recTags map[string]recordingTagRow,
) error {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
		return err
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
				artist_mbid = COALESCE(EXCLUDED.artist_mbid, recordings.artist_mbid),
				title       = EXCLUDED.title,
				norm_title  = EXCLUDED.norm_title,
				artist_name = EXCLUDED.artist_name,
				norm_artist = EXCLUDED.norm_artist,
				duration_ms = COALESCE(EXCLUDED.duration_ms, recordings.duration_ms),
				isrcs       = CASE WHEN array_length(EXCLUDED.isrcs, 1) > 0 THEN EXCLUDED.isrcs ELSE recordings.isrcs END,
				genres      = CASE WHEN array_length(EXCLUDED.genres, 1) > 0 THEN EXCLUDED.genres ELSE recordings.genres END
			WHERE (recordings.artist_mbid, recordings.title, recordings.norm_title, recordings.artist_name,
			       recordings.norm_artist, recordings.duration_ms, recordings.isrcs, recordings.genres)
			IS DISTINCT FROM
			      (COALESCE(EXCLUDED.artist_mbid, recordings.artist_mbid), EXCLUDED.title, EXCLUDED.norm_title,
			       EXCLUDED.artist_name, EXCLUDED.norm_artist, COALESCE(EXCLUDED.duration_ms, recordings.duration_ms),
			       CASE WHEN array_length(EXCLUDED.isrcs, 1) > 0 THEN EXCLUDED.isrcs ELSE recordings.isrcs END,
			       CASE WHEN array_length(EXCLUDED.genres, 1) > 0 THEN EXCLUDED.genres ELSE recordings.genres END)
		`); err != nil {
			return fmt.Errorf("upsert standalone recordings: %w", err)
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

	if err := upsertEntityArtistsTx(ctx, tx, entityArtists); err != nil {
		return err
	}
	if err := upsertCreditsTx(ctx, tx, credits); err != nil {
		return err
	}
	if err := upsertRecordingWorksTx(ctx, tx, works); err != nil {
		return err
	}
	if err := upsertRecordingRelationsTx(ctx, tx, recRels); err != nil {
		return err
	}
	if err := upsertEntityPlacesTx(ctx, tx, places); err != nil {
		return err
	}
	if err := upsertRecordingTagsTx(ctx, tx, recTags); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (imp *MusicBrainzImporter) flushArtistBatch(
	ctx context.Context,
	artists map[string]artistRow,
	details map[string]artistDetailRow,
	rels map[artistRelKey]artistRelationRow,
) error {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
		return err
	}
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
		WHERE (artists.name, artists.norm_name, artists.aliases, artists.genres)
		IS DISTINCT FROM
		      (EXCLUDED.name, EXCLUDED.norm_name, EXCLUDED.aliases, EXCLUDED.genres)
	`); err != nil {
		return fmt.Errorf("upsert artists: %w", err)
	}
	if err := upsertArtistDetailsTx(ctx, tx, details); err != nil {
		return err
	}
	if err := upsertArtistRelationsTx(ctx, tx, rels); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func formatArtistCredit(credits []mbArtistCredit) (string, *string, []string) {
	if len(credits) == 0 {
		return "", nil, nil
	}
	var b strings.Builder
	var firstMBID *string
	var artistGenres []mbGenre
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
		if len(c.Artist.Genres) > 0 {
			artistGenres = append(artistGenres, c.Artist.Genres...)
		}
	}
	return strings.TrimSpace(b.String()), firstMBID, extractTopGenres(artistGenres, 5)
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
	candAlbum := strings.EqualFold(cand.primaryType, "Album")
	existAlbum := strings.EqualFold(existing.primaryType, "Album")
	if candAlbum != existAlbum {
		return candAlbum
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

func mathMax(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
