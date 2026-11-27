package importer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nchapman/tacet-resolver/internal/normalize"
)

// MusicBrainz special "[no label]" placeholder UUID — excluded from release_labels.
const noLabelMBID = "157afde4-4bf5-4039-8ad2-5a15acc85176"

type mbArea struct {
	Name string `json:"name"`
}

type mbLifeSpan struct {
	Begin string `json:"begin"`
	End   string `json:"end"`
	Ended *bool  `json:"ended"`
}

type mbRating struct {
	Value      *float32 `json:"value"`
	VotesCount int      `json:"votes-count"`
}

type mbLabelInfo struct {
	CatalogNumber string `json:"catalog-number"`
	Label         *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"label"`
}

type mbRelation struct {
	Type       string   `json:"type"`
	TargetType string   `json:"target-type"`
	Direction  string   `json:"direction"`
	Attributes []string `json:"attributes"`
	Begin      string   `json:"begin"`
	End        string   `json:"end"`
	Artist     *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"artist"`
	Work *struct {
		ID string `json:"id"`
	} `json:"work"`
	Recording *struct {
		ID string `json:"id"`
	} `json:"recording"`
	Place *struct {
		ID   string  `json:"id"`
		Name string  `json:"name"`
		Type string  `json:"type"`
		Area *mbArea `json:"area"`
	} `json:"place"`
	URL *struct {
		Resource string `json:"resource"`
	} `json:"url"`
}

type mbReleaseGroupDoc struct {
	ID               string           `json:"id"`
	Title            string           `json:"title"`
	ArtistCredit     []mbArtistCredit `json:"artist-credit"`
	PrimaryType      string           `json:"primary-type"`
	SecondaryTypes   []string         `json:"secondary-types"`
	FirstReleaseDate string           `json:"first-release-date"`
	Disambiguation   string           `json:"disambiguation"`
	Rating           *mbRating        `json:"rating"`
	Genres           []mbGenre        `json:"genres"`
	Tags             []mbGenre        `json:"tags"`
	Relations        []mbRelation     `json:"relations"`
}

type mbWorkDoc struct {
	ID             string       `json:"id"`
	Title          string       `json:"title"`
	Type           string       `json:"type"`
	Languages      []string     `json:"languages"`
	ISWCs          []string     `json:"iswcs"`
	Disambiguation string       `json:"disambiguation"`
	Relations      []mbRelation `json:"relations"`
}

// --- Row structs for extended side tables ---

type releaseGroupRow struct {
	mbid              string
	title             string
	artistName        string
	primaryArtistMBID *string
	primaryType       string
	secondaryTypes    []string
	firstReleaseYear  *int
	disambiguation    string
	rating            *float32
	ratingVotes       int
	genresJSON        []byte
	tagsJSON          []byte
	linksJSON         []byte
}

type workRow struct {
	mbid           string
	title          string
	workType       string
	languages      []string
	iswcs          []string
	disambiguation string
}

type artistDetailRow struct {
	artistMBID     string
	artistType     string
	gender         string
	country        string
	areaName       string
	beginAreaName  string
	beginYear      *int
	endYear        *int
	ended          bool
	disambiguation string
	genresJSON     []byte
	tagsJSON       []byte
	linksJSON      []byte
}

type artistRelationRow struct {
	srcArtistMBID string
	dstArtistMBID string
	relationType  string
	attributes    []string
	beginYear     *int
	endYear       *int
}

type releaseDetailRow struct {
	releaseMBID    string
	releaseDate    string
	country        string
	formats        []string
	disambiguation string
	linksJSON      []byte
}

type releaseLabelRow struct {
	releaseMBID      string
	releaseGroupMBID *string
	labelMBID        string
	labelName        string
	catalogNumber    string
}

type entityArtistRow struct {
	entityType string
	entityMBID string
	position   int16
	artistMBID string
	artistName string
	joinPhrase string
}

type creditRow struct {
	entityType string
	entityMBID string
	artistMBID string
	artistName string
	roleGroup  string
	role       string
	attributes []string
}

type recordingWorkRow struct {
	recordingMBID  string
	workMBID       string
	isCover        bool
	isLive         bool
	isInstrumental bool
	isMedley       bool
}

type recordingRelationRow struct {
	srcRecordingMBID string
	dstRecordingMBID string
	relationType     string
}

type entityPlaceRow struct {
	entityType   string
	entityMBID   string
	placeMBID    string
	placeName    string
	placeType    string
	areaName     string
	relationType string
	beginYear    *int
	endYear      *int
}

type recordingTagRow struct {
	recordingMBID string
	genresJSON    []byte
	tagsJSON      []byte
}

// --- Normalization, role bucketing, tag filtering & link extraction ---

// classifyCreditRole maps a raw MusicBrainz artist relation type into a
// recommender/UI role_group. Returns "" for non-credit relations to ignore.
func classifyCreditRole(relType string) string {
	switch strings.ToLower(strings.TrimSpace(relType)) {
	case "producer", "co-producer", "arranger", "remixer", "instrument arranger", "vocal arranger", "orchestrator":
		return "production"
	case "composer", "lyricist", "writer", "librettist", "translator", "revised by":
		return "composition"
	case "instrument", "vocal", "performer", "conductor", "orchestra", "chorus master", "concertmaster", "performing orchestra", "soloist":
		return "performance"
	case "mix", "engineer", "recording", "mastering", "programming", "sound", "audio", "balance", "editor", "mix-dj":
		return "engineering"
	case "art direction", "design", "photography", "liner notes", "executive producer", "graphic design", "illustration", "artwork":
		return "visual_admin"
	default:
		return ""
	}
}

var keepArtistRelations = map[string]bool{
	"member of band":      true,
	"founder":             true,
	"subgroup":            true,
	"collaboration":       true,
	"supporting musician": true,
	"is person":           true,
	"tribute":             true,
	"conductor position":  true,
}

var keepRecordingRelations = map[string]bool{
	"samples material": true,
	"remix":            true,
	"dj-mix":           true,
	"medley":           true,
	"mash-up":          true,
}

var keepPlaceRelations = map[string]bool{
	"recorded at":   true,
	"mixed at":      true,
	"mastered at":   true,
	"engineered at": true,
	"edited at":     true,
}

var noisyTags = map[string]bool{
	"fixme": true, "seen live": true, "owned": true, "favorites": true, "favourites": true,
	"favorite": true, "favourite": true, "cd": true, "vinyl": true, "flac": true, "mp3": true,
	"digital": true, "cassette": true, "lp": true, "ep": true, "single": true, "album": true,
	"check": true, "todo": true, "cleanup": true, "needs-tagging": true, "untagged": true,
	"my music": true, "collection": true, "wishlist": true, "wantlist": true, "listen": true,
}

func isNoisyTag(tag string) bool {
	if len(tag) < 2 || len(tag) > 48 {
		return true
	}
	if noisyTags[tag] {
		return true
	}
	if strings.HasPrefix(tag, "my-") || strings.HasPrefix(tag, "1001 albums") || strings.HasPrefix(tag, "fixme") {
		return true
	}
	// Purely numeric tags (e.g. "1", "2023") add no discovery signal beyond release year.
	allDigits := true
	for _, r := range tag {
		if r < '0' || r > '9' {
			allDigits = false
			break
		}
	}
	return allDigits
}

func extractGenreCounts(genres []mbGenre, maxN int) map[string]int {
	if len(genres) == 0 {
		return nil
	}
	counts := make(map[string]int, len(genres))
	for _, g := range genres {
		name := strings.ToLower(strings.TrimSpace(g.Name))
		if name == "" || g.Count <= 0 {
			continue
		}
		if g.Count > counts[name] {
			counts[name] = g.Count
		}
	}
	return topNCounts(counts, maxN)
}

func extractFilteredTags(tags []mbGenre, genres map[string]int, maxN int) map[string]int {
	if len(tags) == 0 {
		return nil
	}
	counts := make(map[string]int, len(tags))
	for _, t := range tags {
		name := strings.ToLower(strings.TrimSpace(t.Name))
		if name == "" || t.Count <= 0 {
			continue
		}
		if _, dupGenre := genres[name]; dupGenre {
			continue
		}
		if isNoisyTag(name) {
			continue
		}
		if t.Count > counts[name] {
			counts[name] = t.Count
		}
	}
	return topNCounts(counts, maxN)
}

func topNCounts(counts map[string]int, maxN int) map[string]int {
	if len(counts) == 0 {
		return nil
	}
	if maxN <= 0 || len(counts) <= maxN {
		return counts
	}
	type kv struct {
		k string
		v int
	}
	pairs := make([]kv, 0, len(counts))
	for k, v := range counts {
		pairs = append(pairs, kv{k, v})
	}
	slices.SortFunc(pairs, func(a, b kv) int {
		if a.v != b.v {
			return b.v - a.v
		}
		return strings.Compare(a.k, b.k)
	})
	out := make(map[string]int, maxN)
	for i := 0; i < maxN; i++ {
		out[pairs[i].k] = pairs[i].v
	}
	return out
}

func marshalJSONMap[V any](m map[string]V) []byte {
	if len(m) == 0 {
		return []byte("{}")
	}
	b, err := json.Marshal(m)
	if err != nil {
		return []byte("{}")
	}
	return b
}

// matchStreamingService identifies popular music streaming/store hostnames.
func matchStreamingService(host string) string {
	host = strings.ToLower(strings.TrimSpace(host))
	switch {
	case host == "bandcamp.com" || strings.HasSuffix(host, ".bandcamp.com"):
		return "bandcamp"
	case host == "qobuz.com" || strings.HasSuffix(host, ".qobuz.com"):
		return "qobuz"
	case host == "tidal.com" || strings.HasSuffix(host, ".tidal.com"):
		return "tidal"
	case host == "music.apple.com" || host == "itunes.apple.com":
		return "apple_music"
	case host == "spotify.com" || strings.HasSuffix(host, ".spotify.com"):
		return "spotify"
	case host == "deezer.com" || strings.HasSuffix(host, ".deezer.com"):
		return "deezer"
	case host == "music.youtube.com":
		return "youtube_music"
	case host == "soundcloud.com" || strings.HasSuffix(host, ".soundcloud.com"):
		return "soundcloud"
	case strings.HasPrefix(host, "music.amazon."):
		return "amazon_music"
	default:
		return ""
	}
}

// extractCuratedLinks picks high-value external links from MusicBrainz URL
// relations. When releaseOnly is true, restricts to discogs + streaming/store
// links (bandcamp, qobuz, tidal, apple_music, spotify, deezer, youtube_music,
// soundcloud, amazon_music).
func extractCuratedLinks(rels []mbRelation, releaseOnly bool) map[string]string {
	var links map[string]string
	set := func(k, v string) {
		if links == nil {
			links = make(map[string]string, 4)
		}
		if _, exists := links[k]; !exists {
			links[k] = v
		}
	}

	for _, rel := range rels {
		if rel.TargetType != "url" || rel.URL == nil || rel.URL.Resource == "" {
			continue
		}
		rawURL := strings.TrimSpace(rel.URL.Resource)
		t := strings.ToLower(strings.TrimSpace(rel.Type))
		switch t {
		case "discogs":
			set("discogs", rawURL)
		case "bandcamp":
			set("bandcamp", rawURL)
		case "soundcloud":
			set("soundcloud", rawURL)
		case "wikidata":
			if !releaseOnly {
				set("wikidata", rawURL)
			}
		case "wikipedia":
			if !releaseOnly {
				set("wikipedia", rawURL)
			}
		case "allmusic":
			if !releaseOnly {
				set("allmusic", rawURL)
			}
		case "official homepage":
			if !releaseOnly {
				set("official", rawURL)
			}
		case "purchase for download", "free streaming", "streaming", "download for free":
			if u, err := url.Parse(rawURL); err == nil {
				if svc := matchStreamingService(u.Hostname()); svc != "" {
					set(svc, rawURL)
				}
			}
		}
	}
	return links
}

func extractEntityArtists(entityType, entityMBID string, credits []mbArtistCredit) []entityArtistRow {
	if len(credits) == 0 {
		return nil
	}
	out := make([]entityArtistRow, 0, len(credits))
	var pos int16
	for _, ac := range credits {
		if int(pos) >= 32767 {
			break
		}
		if !isValidUUID(ac.Artist.ID) {
			continue
		}
		name := ac.Name
		if name == "" {
			name = ac.Artist.Name
		}
		if name == "" {
			continue
		}
		out = append(out, entityArtistRow{
			entityType: entityType,
			entityMBID: entityMBID,
			position:   pos,
			artistMBID: ac.Artist.ID,
			artistName: name,
			joinPhrase: ac.JoinPhrase,
		})
		pos++
	}
	return out
}

func extractCreditsAndPlaces(entityType, entityMBID string, rels []mbRelation) ([]creditRow, []entityPlaceRow) {
	var creds []creditRow
	var places []entityPlaceRow
	for _, rel := range rels {
		switch rel.TargetType {
		case "artist":
			if rel.Artist == nil || !isValidUUID(rel.Artist.ID) || rel.Artist.Name == "" {
				continue
			}
			role := strings.ToLower(strings.TrimSpace(rel.Type))
			rg := classifyCreditRole(role)
			if rg == "" {
				continue
			}
			creds = append(creds, creditRow{
				entityType: entityType,
				entityMBID: entityMBID,
				artistMBID: rel.Artist.ID,
				artistName: rel.Artist.Name,
				roleGroup:  rg,
				role:       role,
				attributes: cleanStringSlice(rel.Attributes),
			})
		case "place":
			if rel.Place == nil || !isValidUUID(rel.Place.ID) || rel.Place.Name == "" {
				continue
			}
			rt := strings.ToLower(strings.TrimSpace(rel.Type))
			if !keepPlaceRelations[rt] {
				continue
			}
			areaName := ""
			if rel.Place.Area != nil {
				areaName = rel.Place.Area.Name
			}
			places = append(places, entityPlaceRow{
				entityType:   entityType,
				entityMBID:   entityMBID,
				placeMBID:    rel.Place.ID,
				placeName:    rel.Place.Name,
				placeType:    rel.Place.Type,
				areaName:     areaName,
				relationType: rt,
				beginYear:    parseYear(rel.Begin),
				endYear:      parseYear(rel.End),
			})
		}
	}
	return creds, places
}

func cleanStringSlice(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func mergeAttrs(a, b []string) []string {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return b
	}
	seen := make(map[string]bool, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range b {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// --- Release Group Importer (release-group.tar.xz) ---

func (imp *MusicBrainzImporter) ImportReleaseGroupsFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "mbdump/release-group")
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return imp.ImportReleaseGroups(ctx, rc)
}

func (imp *MusicBrainzImporter) ImportReleaseGroups(ctx context.Context, r io.Reader) (int64, error) {
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type parsedRG struct {
		rg      releaseGroupRow
		artists []entityArtistRow
	}

	rawCh := make(chan [][]byte, imp.workers*2)
	parsedCh := make(chan []parsedRG, imp.workers*2)

	var parseWG sync.WaitGroup
	for i := 0; i < imp.workers; i++ {
		parseWG.Add(1)
		go func() {
			defer parseWG.Done()
			for chunk := range rawCh {
				out := make([]parsedRG, 0, len(chunk))
				for _, line := range chunk {
					var doc mbReleaseGroupDoc
					if err := json.Unmarshal(line, &doc); err != nil {
						continue
					}
					if !isValidUUID(doc.ID) || doc.Title == "" {
						continue
					}
					artistName, primaryArtistMBID, _ := formatArtistCredit(doc.ArtistCredit)
					genres := extractGenreCounts(doc.Genres, 12)
					tags := extractFilteredTags(doc.Tags, genres, 15)
					links := extractCuratedLinks(doc.Relations, false)

					var ratingVal *float32
					ratingVotes := 0
					if doc.Rating != nil && doc.Rating.VotesCount > 0 && doc.Rating.Value != nil {
						v := *doc.Rating.Value
						ratingVal = &v
						ratingVotes = doc.Rating.VotesCount
					}

					out = append(out, parsedRG{
						rg: releaseGroupRow{
							mbid:              doc.ID,
							title:             doc.Title,
							artistName:        artistName,
							primaryArtistMBID: primaryArtistMBID,
							primaryType:       doc.PrimaryType,
							secondaryTypes:    cleanStringSlice(doc.SecondaryTypes),
							firstReleaseYear:  parseYear(doc.FirstReleaseDate),
							disambiguation:    doc.Disambiguation,
							rating:            ratingVal,
							ratingVotes:       ratingVotes,
							genresJSON:        marshalJSONMap(genres),
							tagsJSON:          marshalJSONMap(tags),
							linksJSON:         marshalJSONMap(links),
						},
						artists: extractEntityArtists("release_group", doc.ID, doc.ArtistCredit),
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
		rgs := make(map[string]releaseGroupRow, flushLimit)
		ea := make(map[entityArtistKey]entityArtistRow, flushLimit*2)
		flush := func() error {
			if len(rgs) == 0 {
				return nil
			}
			if err := imp.flushReleaseGroupBatch(ctx, rgs, ea); err != nil {
				return err
			}
			clear(rgs)
			clear(ea)
			return nil
		}
		for rows := range parsedCh {
			for _, item := range rows {
				rgs[item.rg.mbid] = item.rg
				for _, a := range item.artists {
					ea[entityArtistKey{a.entityType, a.entityMBID, a.position}] = a
				}
				total++
			}
			if len(rgs) >= flushLimit {
				if err := flush(); err != nil {
					writeErr = err
					cancel()
					return
				}
				if total%200000 < int64(flushLimit) {
					rate := float64(total) / mathMax(time.Since(start).Seconds(), 0.001)
					imp.logger.Info("imported musicbrainz release groups", "count", total, "rg_per_sec", int(rate))
				}
			}
		}
		if writeErr == nil {
			if err := flush(); err != nil {
				writeErr = err
			}
		}
	}()

	scanErr := scanChunks(ctx, r, 500, rawCh)
	close(rawCh)
	writeWG.Wait()

	if writeErr != nil {
		return total, writeErr
	}
	if scanErr != nil {
		return total, scanErr
	}
	imp.logger.Info("completed release group import", "total_release_groups", total, "elapsed", time.Since(start).Round(time.Millisecond))
	return total, nil
}

// --- Work Importer (work.tar.xz) ---

func (imp *MusicBrainzImporter) ImportWorksFile(ctx context.Context, path string) (int64, error) {
	rc, err := OpenJSONLStream(path, "mbdump/work")
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return imp.ImportWorks(ctx, rc)
}

func (imp *MusicBrainzImporter) ImportWorks(ctx context.Context, r io.Reader) (int64, error) {
	start := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type parsedWork struct {
		work    workRow
		credits []creditRow
	}

	rawCh := make(chan [][]byte, imp.workers*2)
	parsedCh := make(chan []parsedWork, imp.workers*2)

	var parseWG sync.WaitGroup
	for i := 0; i < imp.workers; i++ {
		parseWG.Add(1)
		go func() {
			defer parseWG.Done()
			for chunk := range rawCh {
				out := make([]parsedWork, 0, len(chunk))
				for _, line := range chunk {
					var doc mbWorkDoc
					if err := json.Unmarshal(line, &doc); err != nil {
						continue
					}
					if !isValidUUID(doc.ID) || doc.Title == "" {
						continue
					}
					creds, _ := extractCreditsAndPlaces("work", doc.ID, doc.Relations)
					out = append(out, parsedWork{
						work: workRow{
							mbid:           doc.ID,
							title:          doc.Title,
							workType:       doc.Type,
							languages:      cleanStringSlice(doc.Languages),
							iswcs:          cleanStringSlice(doc.ISWCs),
							disambiguation: doc.Disambiguation,
						},
						credits: creds,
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
		works := make(map[string]workRow, flushLimit)
		creds := make(map[creditKey]creditRow, flushLimit*2)
		flush := func() error {
			if len(works) == 0 {
				return nil
			}
			if err := imp.flushWorkBatch(ctx, works, creds); err != nil {
				return err
			}
			clear(works)
			clear(creds)
			return nil
		}
		for rows := range parsedCh {
			for _, item := range rows {
				works[item.work.mbid] = item.work
				for _, c := range item.credits {
					addCredit(creds, c)
				}
				total++
			}
			if len(works) >= flushLimit {
				if err := flush(); err != nil {
					writeErr = err
					cancel()
					return
				}
				if total%200000 < int64(flushLimit) {
					rate := float64(total) / mathMax(time.Since(start).Seconds(), 0.001)
					imp.logger.Info("imported musicbrainz works", "count", total, "works_per_sec", int(rate))
				}
			}
		}
		if writeErr == nil {
			if err := flush(); err != nil {
				writeErr = err
			}
		}
	}()

	scanErr := scanChunks(ctx, r, 500, rawCh)
	close(rawCh)
	writeWG.Wait()

	if writeErr != nil {
		return total, writeErr
	}
	if scanErr != nil {
		return total, scanErr
	}
	imp.logger.Info("completed work import", "total_works", total, "elapsed", time.Since(start).Round(time.Millisecond))
	return total, nil
}

// --- Map keys & deduplication helpers ---

type entityArtistKey struct {
	entityType string
	entityMBID string
	position   int16
}

type creditKey struct {
	entityType string
	entityMBID string
	artistMBID string
	role       string
}

type artistRelKey struct {
	src string
	dst string
	typ string
}

type releaseLabelKey struct {
	releaseMBID string
	labelMBID   string
	catNo       string
}

type recordingWorkKey struct {
	recMBID  string
	workMBID string
}

type recordingRelKey struct {
	src string
	dst string
	typ string
}

type entityPlaceKey struct {
	entityType string
	entityMBID string
	placeMBID  string
	relType    string
}

func addCredit(m map[creditKey]creditRow, c creditRow) {
	k := creditKey{c.entityType, c.entityMBID, c.artistMBID, c.role}
	if prev, ok := m[k]; ok {
		prev.attributes = mergeAttrs(prev.attributes, c.attributes)
		m[k] = prev
		return
	}
	m[k] = c
}

// --- Batch flushers using COPY -> temp table -> ON CONFLICT DO UPDATE WHERE IS DISTINCT FROM ---

func (imp *MusicBrainzImporter) flushReleaseGroupBatch(
	ctx context.Context,
	rgs map[string]releaseGroupRow,
	entityArtists map[entityArtistKey]entityArtistRow,
) error {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_release_groups (LIKE release_groups INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(rgs))
	for _, rg := range rgs {
		rows = append(rows, []any{
			rg.mbid, rg.title, rg.artistName, rg.primaryArtistMBID, rg.primaryType,
			rg.secondaryTypes, rg.firstReleaseYear, rg.disambiguation, rg.rating, rg.ratingVotes,
			rg.genresJSON, rg.tagsJSON, rg.linksJSON,
		})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_release_groups"}, []string{
		"mbid", "title", "artist_name", "primary_artist_mbid", "primary_type",
		"secondary_types", "first_release_year", "disambiguation", "rating", "rating_votes",
		"genres", "tags", "links",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_release_groups: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO release_groups SELECT * FROM tmp_release_groups
		ON CONFLICT (mbid) DO UPDATE SET
			title               = EXCLUDED.title,
			artist_name         = EXCLUDED.artist_name,
			primary_artist_mbid = EXCLUDED.primary_artist_mbid,
			primary_type        = EXCLUDED.primary_type,
			secondary_types     = EXCLUDED.secondary_types,
			first_release_year  = EXCLUDED.first_release_year,
			disambiguation      = EXCLUDED.disambiguation,
			rating              = EXCLUDED.rating,
			rating_votes        = EXCLUDED.rating_votes,
			genres              = EXCLUDED.genres,
			tags                = EXCLUDED.tags,
			links               = EXCLUDED.links
		WHERE (release_groups.title, release_groups.artist_name, release_groups.primary_artist_mbid,
		       release_groups.primary_type, release_groups.secondary_types, release_groups.first_release_year,
		       release_groups.disambiguation, release_groups.rating, release_groups.rating_votes,
		       release_groups.genres, release_groups.tags, release_groups.links)
		IS DISTINCT FROM
		      (EXCLUDED.title, EXCLUDED.artist_name, EXCLUDED.primary_artist_mbid,
		       EXCLUDED.primary_type, EXCLUDED.secondary_types, EXCLUDED.first_release_year,
		       EXCLUDED.disambiguation, EXCLUDED.rating, EXCLUDED.rating_votes,
		       EXCLUDED.genres, EXCLUDED.tags, EXCLUDED.links)
	`); err != nil {
		return fmt.Errorf("upsert release_groups: %w", err)
	}

	if err := upsertEntityArtistsTx(ctx, tx, entityArtists); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (imp *MusicBrainzImporter) flushWorkBatch(
	ctx context.Context,
	works map[string]workRow,
	creds map[creditKey]creditRow,
) error {
	tx, err := imp.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_works (LIKE works INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(works))
	for _, w := range works {
		rows = append(rows, []any{w.mbid, w.title, w.workType, w.languages, w.iswcs, w.disambiguation})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_works"}, []string{
		"mbid", "title", "type", "languages", "iswcs", "disambiguation",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_works: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO works SELECT * FROM tmp_works
		ON CONFLICT (mbid) DO UPDATE SET
			title          = EXCLUDED.title,
			type           = EXCLUDED.type,
			languages      = EXCLUDED.languages,
			iswcs          = EXCLUDED.iswcs,
			disambiguation = EXCLUDED.disambiguation
		WHERE (works.title, works.type, works.languages, works.iswcs, works.disambiguation)
		IS DISTINCT FROM
		      (EXCLUDED.title, EXCLUDED.type, EXCLUDED.languages, EXCLUDED.iswcs, EXCLUDED.disambiguation)
	`); err != nil {
		return fmt.Errorf("upsert works: %w", err)
	}

	if err := upsertCreditsTx(ctx, tx, creds); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func upsertArtistDetailsTx(ctx context.Context, tx pgx.Tx, details map[string]artistDetailRow) error {
	if len(details) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_artist_details (LIKE artist_details INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(details))
	for _, d := range details {
		rows = append(rows, []any{
			d.artistMBID, d.artistType, d.gender, d.country, d.areaName, d.beginAreaName,
			d.beginYear, d.endYear, d.ended, d.disambiguation, d.genresJSON, d.tagsJSON, d.linksJSON,
		})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_artist_details"}, []string{
		"artist_mbid", "type", "gender", "country", "area_name", "begin_area_name",
		"begin_year", "end_year", "ended", "disambiguation", "genres", "tags", "links",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_artist_details: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO artist_details SELECT * FROM tmp_artist_details
		ON CONFLICT (artist_mbid) DO UPDATE SET
			type            = EXCLUDED.type,
			gender          = EXCLUDED.gender,
			country         = EXCLUDED.country,
			area_name       = EXCLUDED.area_name,
			begin_area_name = EXCLUDED.begin_area_name,
			begin_year      = EXCLUDED.begin_year,
			end_year        = EXCLUDED.end_year,
			ended           = EXCLUDED.ended,
			disambiguation  = EXCLUDED.disambiguation,
			genres          = EXCLUDED.genres,
			tags            = EXCLUDED.tags,
			links           = EXCLUDED.links
		WHERE (artist_details.type, artist_details.gender, artist_details.country, artist_details.area_name,
		       artist_details.begin_area_name, artist_details.begin_year, artist_details.end_year,
		       artist_details.ended, artist_details.disambiguation, artist_details.genres,
		       artist_details.tags, artist_details.links)
		IS DISTINCT FROM
		      (EXCLUDED.type, EXCLUDED.gender, EXCLUDED.country, EXCLUDED.area_name,
		       EXCLUDED.begin_area_name, EXCLUDED.begin_year, EXCLUDED.end_year,
		       EXCLUDED.ended, EXCLUDED.disambiguation, EXCLUDED.genres,
		       EXCLUDED.tags, EXCLUDED.links)
	`)
	return err
}

func upsertArtistRelationsTx(ctx context.Context, tx pgx.Tx, rels map[artistRelKey]artistRelationRow) error {
	if len(rels) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_artist_relations (LIKE artist_relations INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(rels))
	for _, r := range rels {
		rows = append(rows, []any{r.srcArtistMBID, r.dstArtistMBID, r.relationType, r.attributes, r.beginYear, r.endYear})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_artist_relations"}, []string{
		"src_artist_mbid", "dst_artist_mbid", "relation_type", "attributes", "begin_year", "end_year",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_artist_relations: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO artist_relations SELECT * FROM tmp_artist_relations
		ON CONFLICT (src_artist_mbid, dst_artist_mbid, relation_type) DO UPDATE SET
			attributes = EXCLUDED.attributes,
			begin_year = EXCLUDED.begin_year,
			end_year   = EXCLUDED.end_year
		WHERE (artist_relations.attributes, artist_relations.begin_year, artist_relations.end_year)
		IS DISTINCT FROM
		      (EXCLUDED.attributes, EXCLUDED.begin_year, EXCLUDED.end_year)
	`)
	return err
}

func upsertReleaseDetailsTx(ctx context.Context, tx pgx.Tx, details map[string]releaseDetailRow) error {
	if len(details) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_release_details (LIKE release_details INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(details))
	for _, d := range details {
		rows = append(rows, []any{d.releaseMBID, d.releaseDate, d.country, d.formats, d.disambiguation, d.linksJSON})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_release_details"}, []string{
		"release_mbid", "release_date", "country", "formats", "disambiguation", "links",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_release_details: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO release_details SELECT * FROM tmp_release_details
		ON CONFLICT (release_mbid) DO UPDATE SET
			release_date   = EXCLUDED.release_date,
			country        = EXCLUDED.country,
			formats        = EXCLUDED.formats,
			disambiguation = EXCLUDED.disambiguation,
			links          = EXCLUDED.links
		WHERE (release_details.release_date, release_details.country, release_details.formats,
		       release_details.disambiguation, release_details.links)
		IS DISTINCT FROM
		      (EXCLUDED.release_date, EXCLUDED.country, EXCLUDED.formats,
		       EXCLUDED.disambiguation, EXCLUDED.links)
	`)
	return err
}

func upsertReleaseLabelsTx(ctx context.Context, tx pgx.Tx, labels map[releaseLabelKey]releaseLabelRow) error {
	if len(labels) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_release_labels (LIKE release_labels INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(labels))
	for _, l := range labels {
		rows = append(rows, []any{l.releaseMBID, l.releaseGroupMBID, l.labelMBID, l.labelName, l.catalogNumber})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_release_labels"}, []string{
		"release_mbid", "release_group_mbid", "label_mbid", "label_name", "catalog_number",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_release_labels: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO release_labels SELECT * FROM tmp_release_labels
		ON CONFLICT (release_mbid, label_mbid, catalog_number) DO UPDATE SET
			release_group_mbid = EXCLUDED.release_group_mbid,
			label_name         = EXCLUDED.label_name
		WHERE (release_labels.release_group_mbid, release_labels.label_name)
		IS DISTINCT FROM
		      (EXCLUDED.release_group_mbid, EXCLUDED.label_name)
	`)
	return err
}

func upsertEntityArtistsTx(ctx context.Context, tx pgx.Tx, items map[entityArtistKey]entityArtistRow) error {
	if len(items) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_entity_artists (LIKE entity_artists INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(items))
	for _, a := range items {
		rows = append(rows, []any{a.entityType, a.entityMBID, a.position, a.artistMBID, a.artistName, a.joinPhrase})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_entity_artists"}, []string{
		"entity_type", "entity_mbid", "position", "artist_mbid", "artist_name", "join_phrase",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_entity_artists: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO entity_artists SELECT * FROM tmp_entity_artists
		ON CONFLICT (entity_type, entity_mbid, position) DO UPDATE SET
			artist_mbid = EXCLUDED.artist_mbid,
			artist_name = EXCLUDED.artist_name,
			join_phrase = EXCLUDED.join_phrase
		WHERE (entity_artists.artist_mbid, entity_artists.artist_name, entity_artists.join_phrase)
		IS DISTINCT FROM
		      (EXCLUDED.artist_mbid, EXCLUDED.artist_name, EXCLUDED.join_phrase)
	`)
	return err
}

func upsertCreditsTx(ctx context.Context, tx pgx.Tx, creds map[creditKey]creditRow) error {
	if len(creds) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_credits (LIKE credits INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(creds))
	for _, c := range creds {
		rows = append(rows, []any{c.entityType, c.entityMBID, c.artistMBID, c.artistName, c.roleGroup, c.role, c.attributes})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_credits"}, []string{
		"entity_type", "entity_mbid", "artist_mbid", "artist_name", "role_group", "role", "attributes",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_credits: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO credits SELECT * FROM tmp_credits
		ON CONFLICT (entity_type, entity_mbid, artist_mbid, role) DO UPDATE SET
			artist_name = EXCLUDED.artist_name,
			role_group  = EXCLUDED.role_group,
			attributes  = EXCLUDED.attributes
		WHERE (credits.artist_name, credits.role_group, credits.attributes)
		IS DISTINCT FROM
		      (EXCLUDED.artist_name, EXCLUDED.role_group, EXCLUDED.attributes)
	`)
	return err
}

func upsertRecordingWorksTx(ctx context.Context, tx pgx.Tx, items map[recordingWorkKey]recordingWorkRow) error {
	if len(items) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_recording_works (LIKE recording_works INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(items))
	for _, rw := range items {
		rows = append(rows, []any{rw.recordingMBID, rw.workMBID, rw.isCover, rw.isLive, rw.isInstrumental, rw.isMedley})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_recording_works"}, []string{
		"recording_mbid", "work_mbid", "is_cover", "is_live", "is_instrumental", "is_medley",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_recording_works: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO recording_works SELECT * FROM tmp_recording_works
		ON CONFLICT (recording_mbid, work_mbid) DO UPDATE SET
			is_cover        = EXCLUDED.is_cover,
			is_live         = EXCLUDED.is_live,
			is_instrumental = EXCLUDED.is_instrumental,
			is_medley       = EXCLUDED.is_medley
		WHERE (recording_works.is_cover, recording_works.is_live, recording_works.is_instrumental, recording_works.is_medley)
		IS DISTINCT FROM
		      (EXCLUDED.is_cover, EXCLUDED.is_live, EXCLUDED.is_instrumental, EXCLUDED.is_medley)
	`)
	return err
}

func upsertRecordingRelationsTx(ctx context.Context, tx pgx.Tx, items map[recordingRelKey]recordingRelationRow) error {
	if len(items) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_recording_relations (LIKE recording_relations INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(items))
	for _, rr := range items {
		rows = append(rows, []any{rr.srcRecordingMBID, rr.dstRecordingMBID, rr.relationType})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_recording_relations"}, []string{
		"src_recording_mbid", "dst_recording_mbid", "relation_type",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_recording_relations: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO recording_relations SELECT * FROM tmp_recording_relations
		ON CONFLICT (src_recording_mbid, dst_recording_mbid, relation_type) DO NOTHING
	`)
	return err
}

func upsertEntityPlacesTx(ctx context.Context, tx pgx.Tx, items map[entityPlaceKey]entityPlaceRow) error {
	if len(items) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_entity_places (LIKE entity_places INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(items))
	for _, p := range items {
		rows = append(rows, []any{
			p.entityType, p.entityMBID, p.placeMBID, p.placeName, p.placeType,
			p.areaName, p.relationType, p.beginYear, p.endYear,
		})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_entity_places"}, []string{
		"entity_type", "entity_mbid", "place_mbid", "place_name", "place_type",
		"area_name", "relation_type", "begin_year", "end_year",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_entity_places: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO entity_places SELECT * FROM tmp_entity_places
		ON CONFLICT (entity_type, entity_mbid, place_mbid, relation_type) DO UPDATE SET
			place_name = EXCLUDED.place_name,
			place_type = EXCLUDED.place_type,
			area_name  = EXCLUDED.area_name,
			begin_year = EXCLUDED.begin_year,
			end_year   = EXCLUDED.end_year
		WHERE (entity_places.place_name, entity_places.place_type, entity_places.area_name,
		       entity_places.begin_year, entity_places.end_year)
		IS DISTINCT FROM
		      (EXCLUDED.place_name, EXCLUDED.place_type, EXCLUDED.area_name,
		       EXCLUDED.begin_year, EXCLUDED.end_year)
	`)
	return err
}

func upsertRecordingTagsTx(ctx context.Context, tx pgx.Tx, items map[string]recordingTagRow) error {
	if len(items) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_recording_tags (LIKE recording_tags INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return err
	}
	rows := make([][]any, 0, len(items))
	for _, rt := range items {
		rows = append(rows, []any{rt.recordingMBID, rt.genresJSON, rt.tagsJSON})
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"tmp_recording_tags"}, []string{
		"recording_mbid", "genres", "tags",
	}, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy tmp_recording_tags: %w", err)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO recording_tags SELECT * FROM tmp_recording_tags
		ON CONFLICT (recording_mbid) DO UPDATE SET
			genres = EXCLUDED.genres,
			tags   = EXCLUDED.tags
		WHERE (recording_tags.genres, recording_tags.tags)
		IS DISTINCT FROM
		      (EXCLUDED.genres, EXCLUDED.tags)
	`)
	return err
}

// scanChunks reads JSONL lines into fixed-size chunks and pushes them to rawCh.
func scanChunks(ctx context.Context, r io.Reader, chunkSize int, rawCh chan<- [][]byte) error {
	chunk := make([][]byte, 0, chunkSize)
	err := ScanJSONL(r, func(line []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		cp := make([]byte, len(line))
		copy(cp, line)
		chunk = append(chunk, cp)
		if len(chunk) >= chunkSize {
			select {
			case rawCh <- chunk:
				chunk = make([][]byte, 0, chunkSize)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	if err == nil && len(chunk) > 0 {
		select {
		case rawCh <- chunk:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

// extractArtistExtended parses artist_details and forward-only artist_relations from an artist JSON doc.
func extractArtistExtended(doc mbArtistDoc) (artistDetailRow, []artistRelationRow) {
	genres := extractGenreCounts(doc.Genres, 12)
	tags := extractFilteredTags(doc.Tags, genres, 15)
	links := extractCuratedLinks(doc.Relations, false)

	areaName := ""
	if doc.Area != nil {
		areaName = doc.Area.Name
	}
	beginAreaName := ""
	if doc.BeginArea != nil {
		beginAreaName = doc.BeginArea.Name
	}
	var beginYear, endYear *int
	ended := false
	if doc.LifeSpan != nil {
		beginYear = parseYear(doc.LifeSpan.Begin)
		endYear = parseYear(doc.LifeSpan.End)
		if doc.LifeSpan.Ended != nil {
			ended = *doc.LifeSpan.Ended
		}
	}

	detail := artistDetailRow{
		artistMBID:     doc.ID,
		artistType:     doc.Type,
		gender:         doc.Gender,
		country:        doc.Country,
		areaName:       areaName,
		beginAreaName:  beginAreaName,
		beginYear:      beginYear,
		endYear:        endYear,
		ended:          ended,
		disambiguation: doc.Disambiguation,
		genresJSON:     marshalJSONMap(genres),
		tagsJSON:       marshalJSONMap(tags),
		linksJSON:      marshalJSONMap(links),
	}

	var rels []artistRelationRow
	for _, rel := range doc.Relations {
		// Forward-only canonicalization prevents duplicating & reversing symmetric artist-artist edges.
		if rel.TargetType != "artist" || rel.Direction != "forward" || rel.Artist == nil || !isValidUUID(rel.Artist.ID) {
			continue
		}
		rt := strings.ToLower(strings.TrimSpace(rel.Type))
		if !keepArtistRelations[rt] {
			continue
		}
		rels = append(rels, artistRelationRow{
			srcArtistMBID: doc.ID,
			dstArtistMBID: rel.Artist.ID,
			relationType:  rt,
			attributes:    cleanStringSlice(rel.Attributes),
			beginYear:     parseYear(rel.Begin),
			endYear:       parseYear(rel.End),
		})
	}
	return detail, rels
}

// extractReleaseExtended parses release_details, release_labels, multi-artist
// entity_artists, release-level credits, and release-level places.
func extractReleaseExtended(doc mbReleaseDoc, rgMBID *string) (
	releaseDetailRow,
	[]releaseLabelRow,
	[]entityArtistRow,
	[]creditRow,
	[]entityPlaceRow,
) {
	formats := make([]string, 0, len(doc.Media))
	seenFmt := make(map[string]bool, len(doc.Media))
	for _, m := range doc.Media {
		f := strings.TrimSpace(m.Format)
		if f != "" && !seenFmt[f] {
			seenFmt[f] = true
			formats = append(formats, f)
		}
	}

	detail := releaseDetailRow{
		releaseMBID:    doc.ID,
		releaseDate:    strings.TrimSpace(doc.Date),
		country:        strings.TrimSpace(doc.Country),
		formats:        formats,
		disambiguation: doc.Disambiguation,
		linksJSON:      marshalJSONMap(extractCuratedLinks(doc.Relations, true)),
	}

	var labels []releaseLabelRow
	for _, li := range doc.LabelInfo {
		if li.Label == nil || !isValidUUID(li.Label.ID) || li.Label.Name == "" {
			continue
		}
		if strings.EqualFold(li.Label.ID, noLabelMBID) {
			continue
		}
		labels = append(labels, releaseLabelRow{
			releaseMBID:      doc.ID,
			releaseGroupMBID: rgMBID,
			labelMBID:        li.Label.ID,
			labelName:        li.Label.Name,
			catalogNumber:    strings.TrimSpace(li.CatalogNumber),
		})
	}

	var ea []entityArtistRow
	if len(doc.ArtistCredit) > 1 {
		ea = extractEntityArtists("release", doc.ID, doc.ArtistCredit)
	}
	creds, places := extractCreditsAndPlaces("release", doc.ID, doc.Relations)
	return detail, labels, ea, creds, places
}

// extractRecordingExtended parses multi-artist entity_artists, recording credits,
// recording_works (with cover/live/instrumental/medley flags), forward-only
// recording_relations (samples/remixes/medleys), places, and sparse recording_tags.
func extractRecordingExtended(doc mbRecordingDoc) (
	[]entityArtistRow,
	[]creditRow,
	[]recordingWorkRow,
	[]recordingRelationRow,
	[]entityPlaceRow,
	*recordingTagRow,
) {
	var ea []entityArtistRow
	if len(doc.ArtistCredit) > 1 {
		ea = extractEntityArtists("recording", doc.ID, doc.ArtistCredit)
	}

	creds, places := extractCreditsAndPlaces("recording", doc.ID, doc.Relations)

	var works []recordingWorkRow
	var recRels []recordingRelationRow
	for _, rel := range doc.Relations {
		switch rel.TargetType {
		case "work":
			if rel.Work == nil || !isValidUUID(rel.Work.ID) {
				continue
			}
			rt := strings.ToLower(strings.TrimSpace(rel.Type))
			if rt != "performance" && rt != "medley" {
				continue
			}
			rw := recordingWorkRow{
				recordingMBID: doc.ID,
				workMBID:      rel.Work.ID,
				isMedley:      rt == "medley",
			}
			for _, attr := range rel.Attributes {
				switch strings.ToLower(strings.TrimSpace(attr)) {
				case "cover":
					rw.isCover = true
				case "live":
					rw.isLive = true
				case "instrumental":
					rw.isInstrumental = true
				case "medley":
					rw.isMedley = true
				}
			}
			works = append(works, rw)

		case "recording":
			if rel.Direction != "forward" || rel.Recording == nil || !isValidUUID(rel.Recording.ID) {
				continue
			}
			rt := strings.ToLower(strings.TrimSpace(rel.Type))
			if !keepRecordingRelations[rt] {
				continue
			}
			recRels = append(recRels, recordingRelationRow{
				srcRecordingMBID: doc.ID,
				dstRecordingMBID: rel.Recording.ID,
				relationType:     rt,
			})
		}
	}

	var recTag *recordingTagRow
	genres := extractGenreCounts(doc.Genres, 10)
	tags := extractFilteredTags(doc.Tags, genres, 12)
	if len(genres) > 0 || len(tags) > 0 {
		recTag = &recordingTagRow{
			recordingMBID: doc.ID,
			genresJSON:    marshalJSONMap(genres),
			tagsJSON:      marshalJSONMap(tags),
		}
	}

	return ea, creds, works, recRels, places, recTag
}

// Unused import guard for normalize (used by sibling files in package importer).
var _ = normalize.Text
