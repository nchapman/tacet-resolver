-- Store Chromaprint fingerprints in their native compressed BYTEA format
-- (~75% smaller than raw INTEGER[]) and retain submission_count on
-- acoustid_track_fingerprints for quality-based pruning.

ALTER TABLE acoustid_track_mbids
    ADD COLUMN IF NOT EXISTS submission_count INT NOT NULL DEFAULT 1;

ALTER TABLE acoustid_track_fingerprints
    ADD COLUMN IF NOT EXISTS submission_count INT NOT NULL DEFAULT 1;

CREATE INDEX IF NOT EXISTS idx_acoustid_track_mbids_mbid
    ON acoustid_track_mbids (recording_mbid, submission_count DESC);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_name = 'acoustid_fingerprints'
          AND column_name = 'fingerprint'
          AND data_type = 'ARRAY'
    ) THEN
        TRUNCATE TABLE acoustid_fingerprints;
        ALTER TABLE acoustid_fingerprints
            ALTER COLUMN fingerprint TYPE BYTEA USING '\x'::bytea;
        DELETE FROM import_state WHERE source = 'acoustid_fpindex_last_id';
    END IF;
END $$;
