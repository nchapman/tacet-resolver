-- Extended curatorial & recommender graph side tables populated from
-- MusicBrainz CC0 JSON Data Dumps (artist, release-group, work, release,
-- recording). Kept strictly separate from hot /v1/resolve/* tables so
-- resolution latency is unaffected.

-- 1. Canonical album entities (~3.5M rows) from release-group.tar.xz
CREATE TABLE IF NOT EXISTS release_groups (
    mbid                UUID PRIMARY KEY,
    title               TEXT NOT NULL,
    artist_name         TEXT NOT NULL,
    primary_artist_mbid UUID,
    primary_type        TEXT NOT NULL DEFAULT '',
    secondary_types     TEXT[] NOT NULL DEFAULT '{}',
    first_release_year  INT,
    disambiguation      TEXT NOT NULL DEFAULT '',
    rating              REAL,
    rating_votes        INT NOT NULL DEFAULT 0,
    genres              JSONB NOT NULL DEFAULT '{}',
    tags                JSONB NOT NULL DEFAULT '{}',
    links               JSONB NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_release_groups_primary_artist
    ON release_groups (primary_artist_mbid)
    WHERE primary_artist_mbid IS NOT NULL;

-- 2. Canonical compositions (~2.2M rows) from work.tar.xz
CREATE TABLE IF NOT EXISTS works (
    mbid           UUID PRIMARY KEY,
    title          TEXT NOT NULL,
    type           TEXT NOT NULL DEFAULT '',
    languages      TEXT[] NOT NULL DEFAULT '{}',
    iswcs          TEXT[] NOT NULL DEFAULT '{}',
    disambiguation TEXT NOT NULL DEFAULT ''
);

-- 3. Rich artist metadata (~3M rows) from artist.tar.xz
CREATE TABLE IF NOT EXISTS artist_details (
    artist_mbid     UUID PRIMARY KEY,
    type            TEXT NOT NULL DEFAULT '',
    gender          TEXT NOT NULL DEFAULT '',
    country         TEXT NOT NULL DEFAULT '',
    area_name       TEXT NOT NULL DEFAULT '',
    begin_area_name TEXT NOT NULL DEFAULT '',
    begin_year      INT,
    end_year        INT,
    ended           BOOLEAN NOT NULL DEFAULT FALSE,
    disambiguation  TEXT NOT NULL DEFAULT '',
    genres          JSONB NOT NULL DEFAULT '{}',
    tags            JSONB NOT NULL DEFAULT '{}',
    links           JSONB NOT NULL DEFAULT '{}'
);

-- 4. Pressing-specific release details (~6M rows) from release.tar.xz
CREATE TABLE IF NOT EXISTS release_details (
    release_mbid   UUID PRIMARY KEY,
    release_date   TEXT NOT NULL DEFAULT '',
    country        TEXT NOT NULL DEFAULT '',
    formats        TEXT[] NOT NULL DEFAULT '{}',
    disambiguation TEXT NOT NULL DEFAULT '',
    links          JSONB NOT NULL DEFAULT '{}'
);

-- 5. Multi-artist credits for collaborations, featured artists, classical ensembles
CREATE TABLE IF NOT EXISTS entity_artists (
    entity_type TEXT NOT NULL,
    entity_mbid UUID NOT NULL,
    position    SMALLINT NOT NULL,
    artist_mbid UUID NOT NULL,
    artist_name TEXT NOT NULL,
    join_phrase TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (entity_type, entity_mbid, position)
);

CREATE INDEX IF NOT EXISTS idx_entity_artists_artist
    ON entity_artists (artist_mbid, entity_type);

-- 6. Unified production, composition, performance, engineering & visual credits
CREATE TABLE IF NOT EXISTS credits (
    entity_type TEXT NOT NULL, -- 'recording' | 'release' | 'work'
    entity_mbid UUID NOT NULL,
    artist_mbid UUID NOT NULL,
    artist_name TEXT NOT NULL,
    role_group  TEXT NOT NULL, -- 'production' | 'composition' | 'performance' | 'engineering' | 'visual_admin'
    role        TEXT NOT NULL,
    attributes  TEXT[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (entity_type, entity_mbid, artist_mbid, role)
);

CREATE INDEX IF NOT EXISTS idx_credits_artist_role
    ON credits (artist_mbid, role_group);

-- 7. Directed artist-to-artist relations (canonicalized forward-only)
CREATE TABLE IF NOT EXISTS artist_relations (
    src_artist_mbid UUID NOT NULL,
    dst_artist_mbid UUID NOT NULL,
    relation_type   TEXT NOT NULL,
    attributes      TEXT[] NOT NULL DEFAULT '{}',
    begin_year      INT,
    end_year        INT,
    PRIMARY KEY (src_artist_mbid, dst_artist_mbid, relation_type)
);

CREATE INDEX IF NOT EXISTS idx_artist_relations_dst
    ON artist_relations (dst_artist_mbid, relation_type);

-- 8. Release labels (denormalized release_group_mbid; excludes MB '[no label]')
CREATE TABLE IF NOT EXISTS release_labels (
    release_mbid       UUID NOT NULL,
    release_group_mbid UUID,
    label_mbid         UUID NOT NULL,
    label_name         TEXT NOT NULL,
    catalog_number     TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (release_mbid, label_mbid, catalog_number)
);

CREATE INDEX IF NOT EXISTS idx_release_labels_label_rg
    ON release_labels (label_mbid, release_group_mbid);

CREATE INDEX IF NOT EXISTS idx_release_labels_rg
    ON release_labels (release_group_mbid)
    WHERE release_group_mbid IS NOT NULL;

-- 9. Recording -> Work bridge (composition credits + cover/live/instrumental/medley flags)
CREATE TABLE IF NOT EXISTS recording_works (
    recording_mbid  UUID NOT NULL,
    work_mbid       UUID NOT NULL,
    is_cover        BOOLEAN NOT NULL DEFAULT FALSE,
    is_live         BOOLEAN NOT NULL DEFAULT FALSE,
    is_instrumental BOOLEAN NOT NULL DEFAULT FALSE,
    is_medley       BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (recording_mbid, work_mbid)
);

CREATE INDEX IF NOT EXISTS idx_recording_works_work
    ON recording_works (work_mbid);

-- 10. Directed recording lineage (forward-only: samples, remixes, medleys, mash-ups)
CREATE TABLE IF NOT EXISTS recording_relations (
    src_recording_mbid UUID NOT NULL,
    dst_recording_mbid UUID NOT NULL,
    relation_type      TEXT NOT NULL,
    PRIMARY KEY (src_recording_mbid, dst_recording_mbid, relation_type)
);

CREATE INDEX IF NOT EXISTS idx_recording_relations_dst
    ON recording_relations (dst_recording_mbid, relation_type);

-- 11. Studios & live venues (sparse, embedded in recording & release dumps)
CREATE TABLE IF NOT EXISTS entity_places (
    entity_type   TEXT NOT NULL, -- 'recording' | 'release'
    entity_mbid   UUID NOT NULL,
    place_mbid    UUID NOT NULL,
    place_name    TEXT NOT NULL,
    place_type    TEXT NOT NULL DEFAULT '',
    area_name     TEXT NOT NULL DEFAULT '',
    relation_type TEXT NOT NULL,
    begin_year    INT,
    end_year      INT,
    PRIMARY KEY (entity_type, entity_mbid, place_mbid, relation_type)
);

CREATE INDEX IF NOT EXISTS idx_entity_places_place
    ON entity_places (place_mbid, relation_type);

-- 12. Sparse recording tags/genres (only inserted when non-empty)
CREATE TABLE IF NOT EXISTS recording_tags (
    recording_mbid UUID PRIMARY KEY,
    genres         JSONB NOT NULL DEFAULT '{}',
    tags           JSONB NOT NULL DEFAULT '{}'
);

-- Lookup helper for canonical releases belonging to a release group
CREATE INDEX IF NOT EXISTS idx_releases_release_group_mbid
    ON releases (release_group_mbid)
    WHERE release_group_mbid IS NOT NULL;
