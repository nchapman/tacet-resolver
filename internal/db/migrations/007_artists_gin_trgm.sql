-- Replace the 237 MB GiST index on artists (which scanned ~30k pages / ~560ms
-- for KNN lookups) with a smaller ~110 MB GIN trigram index (fastupdate = off)
-- on the compact 3M-row artists table for ~2-5ms artist typo resolution.

DROP INDEX IF EXISTS idx_artists_norm_name_gist;

CREATE INDEX IF NOT EXISTS idx_artists_norm_name_trgm
    ON artists USING gin (norm_name gin_trgm_ops)
    WITH (fastupdate = off)
    WHERE norm_name <> '';
