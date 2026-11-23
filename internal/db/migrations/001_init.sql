-- Compact, purpose-built schema for Tacet Metadata Resolver.
-- Populated directly from MusicBrainz JSONL dumps and AcoustID daily JSONL.gz dumps.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS artists (
    mbid       UUID PRIMARY KEY,
    name       TEXT NOT NULL,
    norm_name  TEXT NOT NULL,
    aliases    TEXT[] NOT NULL DEFAULT '{}',
    genres     TEXT[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS releases (
    mbid               UUID PRIMARY KEY,
    release_group_mbid UUID,
    artist_mbid        UUID,
    title              TEXT NOT NULL,
    norm_title         TEXT NOT NULL,
    artist_name        TEXT NOT NULL,
    norm_artist        TEXT NOT NULL,
    year               INT,
    first_release_year INT,
    barcode            TEXT NOT NULL DEFAULT '',
    status             TEXT NOT NULL DEFAULT '',
    primary_type       TEXT NOT NULL DEFAULT '',
    secondary_types    TEXT[] NOT NULL DEFAULT '{}',
    disc_count         INT NOT NULL DEFAULT 1,
    track_count        INT NOT NULL DEFAULT 0,
    genres             TEXT[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS recordings (
    mbid                       UUID PRIMARY KEY,
    artist_mbid                UUID,
    title                      TEXT NOT NULL,
    norm_title                 TEXT NOT NULL,
    artist_name                TEXT NOT NULL,
    norm_artist                TEXT NOT NULL,
    duration_ms                INT,
    primary_release_mbid       UUID,
    primary_release_group_mbid UUID,
    primary_release_title      TEXT NOT NULL DEFAULT '',
    primary_release_norm_title TEXT NOT NULL DEFAULT '',
    primary_release_year       INT,
    primary_type               TEXT NOT NULL DEFAULT '',
    isrcs                      TEXT[] NOT NULL DEFAULT '{}',
    genres                     TEXT[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS tracks (
    release_mbid   UUID NOT NULL,
    disc_num       INT NOT NULL,
    track_num      INT NOT NULL,
    recording_mbid UUID NOT NULL,
    artist_mbid    UUID,
    title          TEXT NOT NULL,
    norm_title     TEXT NOT NULL,
    artist_name    TEXT NOT NULL,
    norm_artist    TEXT NOT NULL,
    duration_ms    INT,
    PRIMARY KEY (release_mbid, disc_num, track_num)
);

CREATE TABLE IF NOT EXISTS recording_isrcs (
    isrc           TEXT NOT NULL,
    recording_mbid UUID NOT NULL,
    PRIMARY KEY (isrc, recording_mbid)
);

CREATE TABLE IF NOT EXISTS acoustid_track_mbids (
    track_id       BIGINT NOT NULL,
    recording_mbid UUID NOT NULL,
    PRIMARY KEY (track_id, recording_mbid)
);

CREATE TABLE IF NOT EXISTS acoustid_track_fingerprints (
    fingerprint_id BIGINT NOT NULL,
    track_id       BIGINT NOT NULL,
    PRIMARY KEY (fingerprint_id, track_id)
);

CREATE TABLE IF NOT EXISTS acoustid_fingerprints (
    id              BIGINT PRIMARY KEY,
    track_id        BIGINT NOT NULL,
    duration_sec    INT NOT NULL,
    fingerprint     INT[] NOT NULL,
    recording_mbids UUID[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS import_state (
    source     TEXT PRIMARY KEY,
    watermark  TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Lookup & fuzzy-search indexes
CREATE INDEX IF NOT EXISTS idx_releases_barcode
    ON releases (barcode) WHERE barcode <> '';

CREATE INDEX IF NOT EXISTS idx_releases_norm_title_trgm
    ON releases USING GIN (norm_title gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_releases_norm_artist_trgm
    ON releases USING GIN (norm_artist gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_recordings_norm_title_trgm
    ON recordings USING GIN (norm_title gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_recordings_norm_artist_trgm
    ON recordings USING GIN (norm_artist gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_tracks_recording_mbid
    ON tracks (recording_mbid);

CREATE INDEX IF NOT EXISTS idx_recording_isrcs_recording_mbid
    ON recording_isrcs (recording_mbid);

CREATE INDEX IF NOT EXISTS idx_acoustid_fp_track_id
    ON acoustid_fingerprints (track_id);
