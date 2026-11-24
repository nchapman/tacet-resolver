-- SME performance & index hygiene tuning:
-- 1. Disable GIN fastupdate pending-list accumulation on the 4 trigram indexes
--    so incremental MusicBrainz updates cannot cause multi-second pending-list
--    flush stalls on read queries.
-- 2. Tighten autovacuum thresholds on the large catalog tables so visibility
--    maps stay all-visible for Index-Only Scans.
-- 3. Restore canonical primary key name on acoustid_fingerprints after compact swap.

ALTER INDEX IF EXISTS idx_releases_norm_title_trgm SET (fastupdate = off);
ALTER INDEX IF EXISTS idx_releases_norm_artist_trgm SET (fastupdate = off);
ALTER INDEX IF EXISTS idx_recordings_norm_title_trgm SET (fastupdate = off);
ALTER INDEX IF EXISTS idx_recordings_norm_artist_trgm SET (fastupdate = off);

ALTER TABLE recordings SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE tracks     SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
ALTER TABLE releases   SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'acoustid_fingerprints_compact_pkey' AND relkind = 'i')
       AND NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'acoustid_fingerprints_pkey' AND relkind = 'i') THEN
        ALTER INDEX acoustid_fingerprints_compact_pkey RENAME TO acoustid_fingerprints_pkey;
    END IF;
END $$;
