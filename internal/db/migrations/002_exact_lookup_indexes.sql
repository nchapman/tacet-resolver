-- Composite B-tree indexes for sub-millisecond exact normalized (artist, title)
-- lookups before falling back to GIN trigram fuzzy search.

CREATE INDEX IF NOT EXISTS idx_releases_norm_artist_title
    ON releases (norm_artist, norm_title);

CREATE INDEX IF NOT EXISTS idx_recordings_norm_artist_title
    ON recordings (norm_artist, norm_title);
