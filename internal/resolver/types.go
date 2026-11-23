package resolver

// MatchSource identifies which signal(s) contributed to a match.
type MatchSource string

const (
	MatchSourceMBID        MatchSource = "mbid"
	MatchSourceUPC         MatchSource = "upc"
	MatchSourceISRC        MatchSource = "isrc"
	MatchSourceFingerprint MatchSource = "fingerprint"
	MatchSourceMetadata    MatchSource = "metadata"
)

// TrackInput matches the OpenAPI TrackInput schema.
type TrackInput struct {
	Index       int      `json:"index"`
	Disc        *int     `json:"disc,omitempty"`
	Track       *int     `json:"track,omitempty"`
	Title       string   `json:"title,omitempty"`
	Artist      string   `json:"artist,omitempty"`
	Album       string   `json:"album,omitempty"`
	Year        *int     `json:"year,omitempty"`
	DurationSec   *float64 `json:"durationSec,omitempty"`
	ISRC          string   `json:"isrc,omitempty"`
	RecordingMBID string   `json:"recordingMbid,omitempty"`
	Fingerprint   string   `json:"fingerprint,omitempty"`
}

// AlbumResolveRequest matches the OpenAPI AlbumResolveRequest schema.
type AlbumResolveRequest struct {
	Artist      string       `json:"artist,omitempty"`
	Album       string       `json:"album,omitempty"`
	Year        *int         `json:"year,omitempty"`
	UPC         string       `json:"upc,omitempty"`
	ReleaseMBID string       `json:"releaseMbid,omitempty"`
	Tracks      []TrackInput `json:"tracks"`
}

// ResolvedAlbum matches the OpenAPI ResolvedAlbum schema.
type ResolvedAlbum struct {
	ReleaseMBID      string   `json:"releaseMbid"`
	ReleaseGroupMBID string   `json:"releaseGroupMbid,omitempty"`
	ArtistMBID       string   `json:"artistMbid,omitempty"`
	Title            string   `json:"title"`
	Artist           string   `json:"artist"`
	Year             *int     `json:"year,omitempty"`
	UPC              string   `json:"upc,omitempty"`
	Genres           []string `json:"genres,omitempty"`
}

// ResolvedTrack matches the OpenAPI ResolvedTrack schema.
type ResolvedTrack struct {
	Index            int           `json:"index"`
	Matched          bool          `json:"matched"`
	Confidence       float64       `json:"confidence"`
	MatchedBy        []MatchSource `json:"matchedBy,omitempty"`
	RecordingMBID    string        `json:"recordingMbid,omitempty"`
	ArtistMBID       string        `json:"artistMbid,omitempty"`
	ReleaseMBID      string        `json:"releaseMbid,omitempty"`
	ReleaseGroupMBID string        `json:"releaseGroupMbid,omitempty"`
	ISRC             string        `json:"isrc,omitempty"`
	Title            string        `json:"title,omitempty"`
	Artist           string        `json:"artist,omitempty"`
	DurationSec      *float64      `json:"durationSec,omitempty"`
	Genres           []string      `json:"genres,omitempty"`
}

// AlbumResolveResponse matches the OpenAPI AlbumResolveResponse schema.
type AlbumResolveResponse struct {
	Matched          bool            `json:"matched"`
	Confidence       float64         `json:"confidence"`
	MatchedBy        []MatchSource   `json:"matchedBy,omitempty"`
	Album            *ResolvedAlbum  `json:"album,omitempty"`
	Tracks           []ResolvedTrack `json:"tracks"`
	UnmatchedIndices []int           `json:"unmatchedIndices"`
}

// TrackBatchResolveRequest matches the OpenAPI TrackBatchResolveRequest schema.
type TrackBatchResolveRequest struct {
	Tracks []TrackInput `json:"tracks"`
}

// TrackBatchResolveResponse matches the OpenAPI TrackBatchResolveResponse schema.
type TrackBatchResolveResponse struct {
	Tracks []ResolvedTrack `json:"tracks"`
}

// --- Internal catalog records loaded from Postgres ---

// ReleaseRecord represents a MusicBrainz release and its tracks.
type ReleaseRecord struct {
	MBID             string
	ReleaseGroupMBID string
	ArtistMBID       string
	Title            string
	ArtistName       string
	Year             *int
	FirstReleaseYear *int
	Barcode          string
	Status           string
	PrimaryType      string
	SecondaryTypes   []string
	DiscCount        int
	TrackCount       int
	Genres           []string
	Tracks           []ReleaseTrackRecord
}

// ReleaseTrackRecord represents one track on a MusicBrainz release.
type ReleaseTrackRecord struct {
	ReleaseMBID   string
	DiscNum       int
	TrackNum      int
	RecordingMBID string
	ArtistMBID    string
	Title         string
	ArtistName    string
	DurationMs    *int
	ISRCs         []string
	Genres        []string
}

// RecordingRecord represents a MusicBrainz recording with its primary release context.
type RecordingRecord struct {
	MBID                    string
	ArtistMBID              string
	Title                   string
	ArtistName              string
	DurationMs              *int
	PrimaryReleaseMBID      string
	PrimaryReleaseGroupMBID string
	PrimaryReleaseTitle     string
	PrimaryReleaseYear      *int
	PrimaryType             string
	ISRCs                   []string
	Genres                  []string
}

// FingerprintRecord represents a stored AcoustID fingerprint mapped to MusicBrainz recordings.
type FingerprintRecord struct {
	ID             int64
	DurationSec    int
	Fingerprint    []int32
	RecordingMBIDs []string
}
