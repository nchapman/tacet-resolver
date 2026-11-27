package resolver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrNotFound is returned by catalog lookup methods when an MBID does not exist.
var ErrNotFound = errors.New("entity not found")

// CatalogStore defines read-only curatorial and recommender graph queries over
// the extended MusicBrainz side tables.
type CatalogStore interface {
	GetArtistDetail(ctx context.Context, mbid string) (*ArtistDetail, error)
	GetArtistCredits(ctx context.Context, mbid, roleGroup string, limit, offset int) (*ArtistCreditsPage, error)
	GetReleaseGroupDetail(ctx context.Context, mbid string) (*ReleaseGroupDetail, error)
	GetReleaseDetail(ctx context.Context, mbid string) (*ReleaseDetail, error)
	GetRecordingDetail(ctx context.Context, mbid string) (*RecordingDetail, error)
	GetLabelReleaseGroups(ctx context.Context, labelMBID string, limit, offset int) (*LabelReleaseGroupsPage, error)
	GetWorkRecordings(ctx context.Context, workMBID string, limit, offset int) (*WorkRecordingsDetail, error)
}

// --- API response models ---

type EntityArtistCredit struct {
	Position   int16  `json:"position"`
	ArtistMBID string `json:"artist_mbid"`
	ArtistName string `json:"artist_name"`
	JoinPhrase string `json:"join_phrase,omitempty"`
}

type CreditEntry struct {
	ArtistMBID string   `json:"artist_mbid"`
	ArtistName string   `json:"artist_name"`
	RoleGroup  string   `json:"role_group"`
	Role       string   `json:"role"`
	Attributes []string `json:"attributes,omitempty"`
	Source     string   `json:"source,omitempty"` // "recording" | "release" | "work"
}

type PlaceCredit struct {
	PlaceMBID    string `json:"place_mbid"`
	PlaceName    string `json:"place_name"`
	PlaceType    string `json:"place_type,omitempty"`
	AreaName     string `json:"area_name,omitempty"`
	RelationType string `json:"relation_type"`
	BeginYear    *int   `json:"begin_year,omitempty"`
	EndYear      *int   `json:"end_year,omitempty"`
}

type ArtistRelationEntry struct {
	Direction    string   `json:"direction"` // "outgoing" | "incoming"
	ArtistMBID   string   `json:"artist_mbid"`
	ArtistName   string   `json:"artist_name"`
	RelationType string   `json:"relation_type"`
	Attributes   []string `json:"attributes,omitempty"`
	BeginYear    *int     `json:"begin_year,omitempty"`
	EndYear      *int     `json:"end_year,omitempty"`
}

type ReleaseGroupSummary struct {
	MBID             string   `json:"mbid"`
	Title            string   `json:"title"`
	ArtistName       string   `json:"artist_name"`
	PrimaryType      string   `json:"primary_type,omitempty"`
	SecondaryTypes   []string `json:"secondary_types,omitempty"`
	FirstReleaseYear *int     `json:"first_release_year,omitempty"`
	Rating           *float32 `json:"rating,omitempty"`
	RatingVotes      int      `json:"rating_votes,omitempty"`
}

type ArtistDetail struct {
	MBID           string                `json:"mbid"`
	Name           string                `json:"name"`
	Aliases        []string              `json:"aliases,omitempty"`
	Type           string                `json:"type,omitempty"`
	Gender         string                `json:"gender,omitempty"`
	Country        string                `json:"country,omitempty"`
	AreaName       string                `json:"area_name,omitempty"`
	BeginAreaName  string                `json:"begin_area_name,omitempty"`
	BeginYear      *int                  `json:"begin_year,omitempty"`
	EndYear        *int                  `json:"end_year,omitempty"`
	Ended          bool                  `json:"ended"`
	Disambiguation string                `json:"disambiguation,omitempty"`
	Genres         map[string]int        `json:"genres,omitempty"`
	Tags           map[string]int        `json:"tags,omitempty"`
	Links          map[string]string     `json:"links,omitempty"`
	Relations      []ArtistRelationEntry `json:"relations,omitempty"`
	ReleaseGroups  []ReleaseGroupSummary `json:"release_groups,omitempty"`
}

type ArtistCreditItem struct {
	EntityType string   `json:"entity_type"` // "recording" | "release" | "work"
	EntityMBID string   `json:"entity_mbid"`
	Title      string   `json:"title,omitempty"`
	ArtistName string   `json:"artist_name,omitempty"`
	Year       *int     `json:"year,omitempty"`
	RoleGroup  string   `json:"role_group"`
	Role       string   `json:"role"`
	Attributes []string `json:"attributes,omitempty"`
}

type ArtistCreditsPage struct {
	ArtistMBID string             `json:"artist_mbid"`
	RoleGroup  string             `json:"role_group,omitempty"`
	Limit      int                `json:"limit"`
	Offset     int                `json:"offset"`
	Items      []ArtistCreditItem `json:"items"`
}

type LabelEntry struct {
	LabelMBID     string `json:"label_mbid"`
	LabelName     string `json:"label_name"`
	CatalogNumber string `json:"catalog_number,omitempty"`
}

type ReleaseSummary struct {
	MBID           string   `json:"mbid"`
	Title          string   `json:"title"`
	ReleaseDate    string   `json:"release_date,omitempty"`
	Country        string   `json:"country,omitempty"`
	Formats        []string `json:"formats,omitempty"`
	Status         string   `json:"status,omitempty"`
	TrackCount     int      `json:"track_count"`
	Disambiguation string   `json:"disambiguation,omitempty"`
}

type ReleaseGroupDetail struct {
	MBID              string               `json:"mbid"`
	Title             string               `json:"title"`
	ArtistName        string               `json:"artist_name"`
	PrimaryArtistMBID *string              `json:"primary_artist_mbid,omitempty"`
	Artists           []EntityArtistCredit `json:"artists,omitempty"`
	PrimaryType       string               `json:"primary_type,omitempty"`
	SecondaryTypes    []string             `json:"secondary_types,omitempty"`
	FirstReleaseYear  *int                 `json:"first_release_year,omitempty"`
	Disambiguation    string               `json:"disambiguation,omitempty"`
	Rating            *float32             `json:"rating,omitempty"`
	RatingVotes       int                  `json:"rating_votes,omitempty"`
	Genres            map[string]int       `json:"genres,omitempty"`
	Tags              map[string]int       `json:"tags,omitempty"`
	Links             map[string]string    `json:"links,omitempty"`
	Labels            []LabelEntry         `json:"labels,omitempty"`
	Releases          []ReleaseSummary     `json:"releases,omitempty"`
}

type ReleaseTrackEntry struct {
	DiscNum       int    `json:"disc_num"`
	TrackNum      int    `json:"track_num"`
	RecordingMBID string `json:"recording_mbid"`
	Title         string `json:"title"`
	ArtistName    string `json:"artist_name"`
	DurationMs    *int   `json:"duration_ms,omitempty"`
}

type ReleaseDetail struct {
	MBID             string               `json:"mbid"`
	ReleaseGroupMBID *string              `json:"release_group_mbid,omitempty"`
	Title            string               `json:"title"`
	ArtistName       string               `json:"artist_name"`
	Artists          []EntityArtistCredit `json:"artists,omitempty"`
	ReleaseDate      string               `json:"release_date,omitempty"`
	Year             *int                 `json:"year,omitempty"`
	Country          string               `json:"country,omitempty"`
	Barcode          string               `json:"barcode,omitempty"`
	Status           string               `json:"status,omitempty"`
	Formats          []string             `json:"formats,omitempty"`
	Disambiguation   string               `json:"disambiguation,omitempty"`
	Links            map[string]string    `json:"links,omitempty"`
	Labels           []LabelEntry         `json:"labels,omitempty"`
	Credits          []CreditEntry        `json:"credits,omitempty"`
	Places           []PlaceCredit        `json:"places,omitempty"`
	Tracks           []ReleaseTrackEntry  `json:"tracks,omitempty"`
}

type RecordingWorkEntry struct {
	WorkMBID       string        `json:"work_mbid"`
	Title          string        `json:"title"`
	Type           string        `json:"type,omitempty"`
	Languages      []string      `json:"languages,omitempty"`
	ISWCs          []string      `json:"iswcs,omitempty"`
	IsCover        bool          `json:"is_cover"`
	IsLive         bool          `json:"is_live"`
	IsInstrumental bool          `json:"is_instrumental"`
	IsMedley       bool          `json:"is_medley"`
	Credits        []CreditEntry `json:"credits,omitempty"`
}

type RecordingRelationEntry struct {
	Direction     string `json:"direction"` // "outgoing" | "incoming"
	RecordingMBID string `json:"recording_mbid"`
	Title         string `json:"title,omitempty"`
	ArtistName    string `json:"artist_name,omitempty"`
	RelationType  string `json:"relation_type"`
}

type RecordingDetail struct {
	MBID                    string                   `json:"mbid"`
	Title                   string                   `json:"title"`
	ArtistName              string                   `json:"artist_name"`
	ArtistMBID              *string                  `json:"artist_mbid,omitempty"`
	Artists                 []EntityArtistCredit     `json:"artists,omitempty"`
	DurationMs              *int                     `json:"duration_ms,omitempty"`
	PrimaryReleaseMBID      *string                  `json:"primary_release_mbid,omitempty"`
	PrimaryReleaseGroupMBID *string                  `json:"primary_release_group_mbid,omitempty"`
	PrimaryReleaseTitle     string                   `json:"primary_release_title,omitempty"`
	PrimaryReleaseYear      *int                     `json:"primary_release_year,omitempty"`
	ISRCs                   []string                 `json:"isrcs,omitempty"`
	Genres                  map[string]int           `json:"genres,omitempty"`
	Tags                    map[string]int           `json:"tags,omitempty"`
	Credits                 []CreditEntry            `json:"credits,omitempty"`
	Works                   []RecordingWorkEntry     `json:"works,omitempty"`
	Relations               []RecordingRelationEntry `json:"relations,omitempty"`
	Places                  []PlaceCredit            `json:"places,omitempty"`
}

type LabelReleaseGroupsPage struct {
	LabelMBID string                `json:"label_mbid"`
	LabelName string                `json:"label_name,omitempty"`
	Limit     int                   `json:"limit"`
	Offset    int                   `json:"offset"`
	Items     []ReleaseGroupSummary `json:"items"`
}

type WorkRecordingItem struct {
	RecordingMBID      string `json:"recording_mbid"`
	Title              string `json:"title"`
	ArtistName         string `json:"artist_name"`
	DurationMs         *int   `json:"duration_ms,omitempty"`
	PrimaryReleaseYear *int   `json:"primary_release_year,omitempty"`
	IsCover            bool   `json:"is_cover"`
	IsLive             bool   `json:"is_live"`
	IsInstrumental     bool   `json:"is_instrumental"`
	IsMedley           bool   `json:"is_medley"`
}

type WorkRecordingsDetail struct {
	MBID           string              `json:"mbid"`
	Title          string              `json:"title"`
	Type           string              `json:"type,omitempty"`
	Languages      []string            `json:"languages,omitempty"`
	ISWCs          []string            `json:"iswcs,omitempty"`
	Disambiguation string              `json:"disambiguation,omitempty"`
	Credits        []CreditEntry       `json:"credits,omitempty"`
	Limit          int                 `json:"limit"`
	Offset         int                 `json:"offset"`
	Recordings     []WorkRecordingItem `json:"recordings"`
}

// --- Engine forwarding (implements CatalogStore when backed by PostgresStore) ---

func (e *Engine) catalogStore() (CatalogStore, error) {
	cs, ok := e.store.(CatalogStore)
	if !ok {
		return nil, fmt.Errorf("catalog queries not supported by configured store")
	}
	return cs, nil
}

func (e *Engine) GetArtistDetail(ctx context.Context, mbid string) (*ArtistDetail, error) {
	cs, err := e.catalogStore()
	if err != nil {
		return nil, err
	}
	return cs.GetArtistDetail(ctx, mbid)
}

func (e *Engine) GetArtistCredits(ctx context.Context, mbid, roleGroup string, limit, offset int) (*ArtistCreditsPage, error) {
	cs, err := e.catalogStore()
	if err != nil {
		return nil, err
	}
	return cs.GetArtistCredits(ctx, mbid, roleGroup, limit, offset)
}

func (e *Engine) GetReleaseGroupDetail(ctx context.Context, mbid string) (*ReleaseGroupDetail, error) {
	cs, err := e.catalogStore()
	if err != nil {
		return nil, err
	}
	return cs.GetReleaseGroupDetail(ctx, mbid)
}

func (e *Engine) GetReleaseDetail(ctx context.Context, mbid string) (*ReleaseDetail, error) {
	cs, err := e.catalogStore()
	if err != nil {
		return nil, err
	}
	return cs.GetReleaseDetail(ctx, mbid)
}

func (e *Engine) GetRecordingDetail(ctx context.Context, mbid string) (*RecordingDetail, error) {
	cs, err := e.catalogStore()
	if err != nil {
		return nil, err
	}
	return cs.GetRecordingDetail(ctx, mbid)
}

func (e *Engine) GetLabelReleaseGroups(ctx context.Context, labelMBID string, limit, offset int) (*LabelReleaseGroupsPage, error) {
	cs, err := e.catalogStore()
	if err != nil {
		return nil, err
	}
	return cs.GetLabelReleaseGroups(ctx, labelMBID, limit, offset)
}

func (e *Engine) GetWorkRecordings(ctx context.Context, workMBID string, limit, offset int) (*WorkRecordingsDetail, error) {
	cs, err := e.catalogStore()
	if err != nil {
		return nil, err
	}
	return cs.GetWorkRecordings(ctx, workMBID, limit, offset)
}

// --- PostgresStore implementations ---

func unmarshalIntMap(raw []byte) map[string]int {
	if len(raw) == 0 {
		return nil
	}
	var m map[string]int
	if err := json.Unmarshal(raw, &m); err != nil || len(m) == 0 {
		return nil
	}
	return m
}

func unmarshalStringMap(raw []byte) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil || len(m) == 0 {
		return nil
	}
	return m
}

func (s *PostgresStore) GetArtistDetail(ctx context.Context, mbid string) (*ArtistDetail, error) {
	var d ArtistDetail
	var genresRaw, tagsRaw, linksRaw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT a.mbid::text, a.name, a.aliases,
		       COALESCE(ad.type, ''), COALESCE(ad.gender, ''), COALESCE(ad.country, ''),
		       COALESCE(ad.area_name, ''), COALESCE(ad.begin_area_name, ''),
		       ad.begin_year, ad.end_year, COALESCE(ad.ended, false),
		       COALESCE(ad.disambiguation, ''),
		       COALESCE(ad.genres, '{}'::jsonb), COALESCE(ad.tags, '{}'::jsonb), COALESCE(ad.links, '{}'::jsonb)
		FROM artists a
		LEFT JOIN artist_details ad ON ad.artist_mbid = a.mbid
		WHERE a.mbid = $1::uuid
	`, mbid).Scan(
		&d.MBID, &d.Name, &d.Aliases,
		&d.Type, &d.Gender, &d.Country, &d.AreaName, &d.BeginAreaName,
		&d.BeginYear, &d.EndYear, &d.Ended, &d.Disambiguation,
		&genresRaw, &tagsRaw, &linksRaw,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	d.Genres = unmarshalIntMap(genresRaw)
	d.Tags = unmarshalIntMap(tagsRaw)
	d.Links = unmarshalStringMap(linksRaw)

	relRows, err := s.pool.Query(ctx, `
		SELECT 'outgoing', r.dst_artist_mbid::text, COALESCE(a.name, ''), r.relation_type, r.attributes, r.begin_year, r.end_year
		FROM artist_relations r
		LEFT JOIN artists a ON a.mbid = r.dst_artist_mbid
		WHERE r.src_artist_mbid = $1::uuid
		UNION ALL
		SELECT 'incoming', r.src_artist_mbid::text, COALESCE(a.name, ''), r.relation_type, r.attributes, r.begin_year, r.end_year
		FROM artist_relations r
		LEFT JOIN artists a ON a.mbid = r.src_artist_mbid
		WHERE r.dst_artist_mbid = $1::uuid
		LIMIT 100
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer relRows.Close()
	for relRows.Next() {
		var r ArtistRelationEntry
		if err := relRows.Scan(&r.Direction, &r.ArtistMBID, &r.ArtistName, &r.RelationType, &r.Attributes, &r.BeginYear, &r.EndYear); err != nil {
			return nil, err
		}
		d.Relations = append(d.Relations, r)
	}
	if err := relRows.Err(); err != nil {
		return nil, err
	}

	rgRows, err := s.pool.Query(ctx, `
		SELECT mbid::text, title, artist_name, primary_type, secondary_types, first_release_year, rating, rating_votes
		FROM release_groups
		WHERE primary_artist_mbid = $1::uuid
		ORDER BY first_release_year DESC NULLS LAST, title
		LIMIT 100
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer rgRows.Close()
	for rgRows.Next() {
		var rg ReleaseGroupSummary
		if err := rgRows.Scan(&rg.MBID, &rg.Title, &rg.ArtistName, &rg.PrimaryType, &rg.SecondaryTypes, &rg.FirstReleaseYear, &rg.Rating, &rg.RatingVotes); err != nil {
			return nil, err
		}
		d.ReleaseGroups = append(d.ReleaseGroups, rg)
	}
	if err := rgRows.Err(); err != nil {
		return nil, err
	}
	return &d, nil
}

func (s *PostgresStore) GetArtistCredits(ctx context.Context, mbid, roleGroup string, limit, offset int) (*ArtistCreditsPage, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT c.entity_type, c.entity_mbid::text, c.role_group, c.role, c.attributes,
		       COALESCE(rec.title, rel.title, w.title, '') AS entity_title,
		       COALESCE(rec.artist_name, rel.artist_name, '') AS entity_artist,
		       COALESCE(rec.primary_release_year, rel.year) AS entity_year
		FROM credits c
		LEFT JOIN recordings rec ON c.entity_type = 'recording' AND rec.mbid = c.entity_mbid
		LEFT JOIN releases   rel ON c.entity_type = 'release'   AND rel.mbid = c.entity_mbid
		LEFT JOIN works      w   ON c.entity_type = 'work'      AND w.mbid   = c.entity_mbid
		WHERE c.artist_mbid = $1::uuid
		  AND ($2 = '' OR c.role_group = $2)
		ORDER BY c.role_group, entity_year DESC NULLS LAST, entity_title
		LIMIT $3 OFFSET $4
	`, mbid, roleGroup, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	page := &ArtistCreditsPage{
		ArtistMBID: mbid,
		RoleGroup:  roleGroup,
		Limit:      limit,
		Offset:     offset,
		Items:      []ArtistCreditItem{},
	}
	for rows.Next() {
		var item ArtistCreditItem
		if err := rows.Scan(
			&item.EntityType, &item.EntityMBID, &item.RoleGroup, &item.Role, &item.Attributes,
			&item.Title, &item.ArtistName, &item.Year,
		); err != nil {
			return nil, err
		}
		page.Items = append(page.Items, item)
	}
	return page, rows.Err()
}

func (s *PostgresStore) GetReleaseGroupDetail(ctx context.Context, mbid string) (*ReleaseGroupDetail, error) {
	var d ReleaseGroupDetail
	var genresRaw, tagsRaw, linksRaw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT mbid::text, title, artist_name, primary_artist_mbid::text,
		       primary_type, secondary_types, first_release_year, disambiguation,
		       rating, rating_votes, genres, tags, links
		FROM release_groups
		WHERE mbid = $1::uuid
	`, mbid).Scan(
		&d.MBID, &d.Title, &d.ArtistName, &d.PrimaryArtistMBID,
		&d.PrimaryType, &d.SecondaryTypes, &d.FirstReleaseYear, &d.Disambiguation,
		&d.Rating, &d.RatingVotes, &genresRaw, &tagsRaw, &linksRaw,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	d.Genres = unmarshalIntMap(genresRaw)
	d.Tags = unmarshalIntMap(tagsRaw)
	d.Links = unmarshalStringMap(linksRaw)

	artists, err := s.fetchEntityArtists(ctx, "release_group", mbid)
	if err != nil {
		return nil, err
	}
	d.Artists = artists

	lblRows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (label_mbid, catalog_number) label_mbid::text, label_name, catalog_number
		FROM release_labels
		WHERE release_group_mbid = $1::uuid
		ORDER BY label_mbid, catalog_number
		LIMIT 50
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer lblRows.Close()
	for lblRows.Next() {
		var l LabelEntry
		if err := lblRows.Scan(&l.LabelMBID, &l.LabelName, &l.CatalogNumber); err != nil {
			return nil, err
		}
		d.Labels = append(d.Labels, l)
	}
	if err := lblRows.Err(); err != nil {
		return nil, err
	}

	relRows, err := s.pool.Query(ctx, `
		SELECT r.mbid::text, r.title, COALESCE(rd.release_date, ''), COALESCE(rd.country, ''),
		       COALESCE(rd.formats, '{}'::text[]), r.status, r.track_count, COALESCE(rd.disambiguation, '')
		FROM releases r
		LEFT JOIN release_details rd ON rd.release_mbid = r.mbid
		WHERE r.release_group_mbid = $1::uuid
		ORDER BY r.year ASC NULLS LAST, r.track_count DESC
		LIMIT 50
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer relRows.Close()
	for relRows.Next() {
		var rs ReleaseSummary
		if err := relRows.Scan(&rs.MBID, &rs.Title, &rs.ReleaseDate, &rs.Country, &rs.Formats, &rs.Status, &rs.TrackCount, &rs.Disambiguation); err != nil {
			return nil, err
		}
		d.Releases = append(d.Releases, rs)
	}
	return &d, relRows.Err()
}

func (s *PostgresStore) GetReleaseDetail(ctx context.Context, mbid string) (*ReleaseDetail, error) {
	var d ReleaseDetail
	var linksRaw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT r.mbid::text, r.release_group_mbid::text, r.title, r.artist_name,
		       COALESCE(rd.release_date, ''), r.year, COALESCE(rd.country, ''),
		       r.barcode, r.status, COALESCE(rd.formats, '{}'::text[]),
		       COALESCE(rd.disambiguation, ''), COALESCE(rd.links, '{}'::jsonb)
		FROM releases r
		LEFT JOIN release_details rd ON rd.release_mbid = r.mbid
		WHERE r.mbid = $1::uuid
	`, mbid).Scan(
		&d.MBID, &d.ReleaseGroupMBID, &d.Title, &d.ArtistName,
		&d.ReleaseDate, &d.Year, &d.Country,
		&d.Barcode, &d.Status, &d.Formats,
		&d.Disambiguation, &linksRaw,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	d.Links = unmarshalStringMap(linksRaw)

	var fetchErr error
	if d.Artists, fetchErr = s.fetchEntityArtists(ctx, "release", mbid); fetchErr != nil {
		return nil, fetchErr
	}
	if d.Credits, fetchErr = s.fetchEntityCredits(ctx, "release", mbid); fetchErr != nil {
		return nil, fetchErr
	}
	if d.Places, fetchErr = s.fetchEntityPlaces(ctx, "release", mbid); fetchErr != nil {
		return nil, fetchErr
	}

	lblRows, err := s.pool.Query(ctx, `
		SELECT label_mbid::text, label_name, catalog_number
		FROM release_labels
		WHERE release_mbid = $1::uuid
		ORDER BY label_name, catalog_number
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer lblRows.Close()
	for lblRows.Next() {
		var l LabelEntry
		if err := lblRows.Scan(&l.LabelMBID, &l.LabelName, &l.CatalogNumber); err != nil {
			return nil, err
		}
		d.Labels = append(d.Labels, l)
	}
	if err := lblRows.Err(); err != nil {
		return nil, err
	}

	trRows, err := s.pool.Query(ctx, `
		SELECT disc_num, track_num, recording_mbid::text, title, artist_name, duration_ms
		FROM tracks
		WHERE release_mbid = $1::uuid
		ORDER BY disc_num, track_num
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer trRows.Close()
	for trRows.Next() {
		var t ReleaseTrackEntry
		if err := trRows.Scan(&t.DiscNum, &t.TrackNum, &t.RecordingMBID, &t.Title, &t.ArtistName, &t.DurationMs); err != nil {
			return nil, err
		}
		d.Tracks = append(d.Tracks, t)
	}
	return &d, trRows.Err()
}

func (s *PostgresStore) GetRecordingDetail(ctx context.Context, mbid string) (*RecordingDetail, error) {
	var d RecordingDetail
	var genresRaw, tagsRaw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT r.mbid::text, r.title, r.artist_name, r.artist_mbid::text, r.duration_ms,
		       r.primary_release_mbid::text, r.primary_release_group_mbid::text,
		       r.primary_release_title, r.primary_release_year, r.isrcs,
		       COALESCE(rt.genres, '{}'::jsonb), COALESCE(rt.tags, '{}'::jsonb)
		FROM recordings r
		LEFT JOIN recording_tags rt ON rt.recording_mbid = r.mbid
		WHERE r.mbid = $1::uuid
	`, mbid).Scan(
		&d.MBID, &d.Title, &d.ArtistName, &d.ArtistMBID, &d.DurationMs,
		&d.PrimaryReleaseMBID, &d.PrimaryReleaseGroupMBID,
		&d.PrimaryReleaseTitle, &d.PrimaryReleaseYear, &d.ISRCs,
		&genresRaw, &tagsRaw,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	d.Genres = unmarshalIntMap(genresRaw)
	d.Tags = unmarshalIntMap(tagsRaw)

	var fetchErr error
	if d.Artists, fetchErr = s.fetchEntityArtists(ctx, "recording", mbid); fetchErr != nil {
		return nil, fetchErr
	}
	if d.Credits, fetchErr = s.fetchEntityCredits(ctx, "recording", mbid); fetchErr != nil {
		return nil, fetchErr
	}
	if d.Places, fetchErr = s.fetchEntityPlaces(ctx, "recording", mbid); fetchErr != nil {
		return nil, fetchErr
	}

	// Linked works + composition flags + inherited work credits (composers/lyricists)
	wRows, err := s.pool.Query(ctx, `
		SELECT rw.work_mbid::text, COALESCE(w.title, ''), COALESCE(w.type, ''),
		       COALESCE(w.languages, '{}'::text[]), COALESCE(w.iswcs, '{}'::text[]),
		       rw.is_cover, rw.is_live, rw.is_instrumental, rw.is_medley
		FROM recording_works rw
		LEFT JOIN works w ON w.mbid = rw.work_mbid
		WHERE rw.recording_mbid = $1::uuid
		LIMIT 20
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer wRows.Close()
	for wRows.Next() {
		var we RecordingWorkEntry
		if err := wRows.Scan(&we.WorkMBID, &we.Title, &we.Type, &we.Languages, &we.ISWCs,
			&we.IsCover, &we.IsLive, &we.IsInstrumental, &we.IsMedley); err != nil {
			return nil, err
		}
		d.Works = append(d.Works, we)
	}
	if err := wRows.Err(); err != nil {
		return nil, err
	}
	for i := range d.Works {
		creds, err := s.fetchEntityCredits(ctx, "work", d.Works[i].WorkMBID)
		if err != nil {
			return nil, err
		}
		d.Works[i].Credits = creds
	}

	// Recording lineage (samples / remixes / medleys) in both directions
	rrRows, err := s.pool.Query(ctx, `
		SELECT 'outgoing', rr.dst_recording_mbid::text, COALESCE(r.title, ''), COALESCE(r.artist_name, ''), rr.relation_type
		FROM recording_relations rr
		LEFT JOIN recordings r ON r.mbid = rr.dst_recording_mbid
		WHERE rr.src_recording_mbid = $1::uuid
		UNION ALL
		SELECT 'incoming', rr.src_recording_mbid::text, COALESCE(r.title, ''), COALESCE(r.artist_name, ''), rr.relation_type
		FROM recording_relations rr
		LEFT JOIN recordings r ON r.mbid = rr.src_recording_mbid
		WHERE rr.dst_recording_mbid = $1::uuid
		LIMIT 100
	`, mbid)
	if err != nil {
		return nil, err
	}
	defer rrRows.Close()
	for rrRows.Next() {
		var rel RecordingRelationEntry
		if err := rrRows.Scan(&rel.Direction, &rel.RecordingMBID, &rel.Title, &rel.ArtistName, &rel.RelationType); err != nil {
			return nil, err
		}
		d.Relations = append(d.Relations, rel)
	}
	return &d, rrRows.Err()
}

func (s *PostgresStore) GetLabelReleaseGroups(ctx context.Context, labelMBID string, limit, offset int) (*LabelReleaseGroupsPage, error) {
	page := &LabelReleaseGroupsPage{
		LabelMBID: labelMBID,
		Limit:     limit,
		Offset:    offset,
		Items:     []ReleaseGroupSummary{},
	}

	// Grab label name from any release_labels row (fast via idx_release_labels_label_rg).
	if err := s.pool.QueryRow(ctx, `
		SELECT label_name FROM release_labels WHERE label_mbid = $1::uuid LIMIT 1
	`, labelMBID).Scan(&page.LabelName); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT rg.mbid::text, rg.title, rg.artist_name, rg.primary_type, rg.secondary_types,
		       rg.first_release_year, rg.rating, rg.rating_votes
		FROM (
			SELECT DISTINCT release_group_mbid
			FROM release_labels
			WHERE label_mbid = $1::uuid
			  AND release_group_mbid IS NOT NULL
		) l
		JOIN release_groups rg ON rg.mbid = l.release_group_mbid
		ORDER BY rg.first_release_year DESC NULLS LAST, rg.title
		LIMIT $2 OFFSET $3
	`, labelMBID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rg ReleaseGroupSummary
		if err := rows.Scan(&rg.MBID, &rg.Title, &rg.ArtistName, &rg.PrimaryType, &rg.SecondaryTypes, &rg.FirstReleaseYear, &rg.Rating, &rg.RatingVotes); err != nil {
			return nil, err
		}
		page.Items = append(page.Items, rg)
	}
	return page, rows.Err()
}

func (s *PostgresStore) GetWorkRecordings(ctx context.Context, workMBID string, limit, offset int) (*WorkRecordingsDetail, error) {
	d := &WorkRecordingsDetail{
		Limit:      limit,
		Offset:     offset,
		Recordings: []WorkRecordingItem{},
	}
	err := s.pool.QueryRow(ctx, `
		SELECT mbid::text, title, type, languages, iswcs, disambiguation
		FROM works
		WHERE mbid = $1::uuid
	`, workMBID).Scan(&d.MBID, &d.Title, &d.Type, &d.Languages, &d.ISWCs, &d.Disambiguation)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	creds, err := s.fetchEntityCredits(ctx, "work", workMBID)
	if err != nil {
		return nil, err
	}
	d.Credits = creds

	rows, err := s.pool.Query(ctx, `
		SELECT rw.recording_mbid::text, COALESCE(r.title, ''), COALESCE(r.artist_name, ''),
		       r.duration_ms, r.primary_release_year,
		       rw.is_cover, rw.is_live, rw.is_instrumental, rw.is_medley
		FROM recording_works rw
		LEFT JOIN recordings r ON r.mbid = rw.recording_mbid
		WHERE rw.work_mbid = $1::uuid
		ORDER BY rw.is_cover ASC, r.primary_release_year ASC NULLS LAST, r.title
		LIMIT $2 OFFSET $3
	`, workMBID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var item WorkRecordingItem
		if err := rows.Scan(&item.RecordingMBID, &item.Title, &item.ArtistName, &item.DurationMs,
			&item.PrimaryReleaseYear, &item.IsCover, &item.IsLive, &item.IsInstrumental, &item.IsMedley); err != nil {
			return nil, err
		}
		d.Recordings = append(d.Recordings, item)
	}
	return d, rows.Err()
}

// --- Shared side-table query helpers ---

func (s *PostgresStore) fetchEntityArtists(ctx context.Context, entityType, entityMBID string) ([]EntityArtistCredit, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT position, artist_mbid::text, artist_name, join_phrase
		FROM entity_artists
		WHERE entity_type = $1 AND entity_mbid = $2::uuid
		ORDER BY position
	`, entityType, entityMBID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EntityArtistCredit
	for rows.Next() {
		var a EntityArtistCredit
		if err := rows.Scan(&a.Position, &a.ArtistMBID, &a.ArtistName, &a.JoinPhrase); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *PostgresStore) fetchEntityCredits(ctx context.Context, entityType, entityMBID string) ([]CreditEntry, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT artist_mbid::text, artist_name, role_group, role, attributes
		FROM credits
		WHERE entity_type = $1 AND entity_mbid = $2::uuid
		ORDER BY role_group, role, artist_name
		LIMIT 200
	`, entityType, entityMBID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CreditEntry
	for rows.Next() {
		var c CreditEntry
		c.Source = entityType
		if err := rows.Scan(&c.ArtistMBID, &c.ArtistName, &c.RoleGroup, &c.Role, &c.Attributes); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *PostgresStore) fetchEntityPlaces(ctx context.Context, entityType, entityMBID string) ([]PlaceCredit, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT place_mbid::text, place_name, place_type, area_name, relation_type, begin_year, end_year
		FROM entity_places
		WHERE entity_type = $1 AND entity_mbid = $2::uuid
		ORDER BY relation_type, place_name
		LIMIT 50
	`, entityType, entityMBID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PlaceCredit
	for rows.Next() {
		var p PlaceCredit
		if err := rows.Scan(&p.PlaceMBID, &p.PlaceName, &p.PlaceType, &p.AreaName, &p.RelationType, &p.BeginYear, &p.EndYear); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
