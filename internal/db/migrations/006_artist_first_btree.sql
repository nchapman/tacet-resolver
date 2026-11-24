-- Replace the 4 multi-gigabyte GIN trigram indexes on recordings (41M rows) and
-- releases (6M rows) with deterministic B-tree lookups plus a compact GiST KNN
-- trigram index on artists (3M rows).
--
-- Eliminates ~3.7 GB of GIN index overhead and removes the entire class of
-- unbounded GIN heap-fetch latency cliffs on common music words.

DROP INDEX IF EXISTS idx_releases_norm_title_trgm;
DROP INDEX IF EXISTS idx_releases_norm_artist_trgm;
DROP INDEX IF EXISTS idx_recordings_norm_title_trgm;
DROP INDEX IF EXISTS idx_recordings_norm_artist_trgm;

CREATE INDEX IF NOT EXISTS idx_releases_norm_title
    ON releases (norm_title)
    WHERE norm_title <> '';

CREATE INDEX IF NOT EXISTS idx_artists_norm_name_gist
    ON artists USING gist (norm_name gist_trgm_ops(siglen=64))
    WHERE norm_name <> '';
