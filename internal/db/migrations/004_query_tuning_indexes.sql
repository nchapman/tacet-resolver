-- Replace non-covering idx_tracks_recording_mbid with a covering index so
-- FindReleaseMBIDsByRecordings runs as an Index-Only Scan, and drop unused
-- indexes to reclaim ~1 GB+ of storage and speed up bulk imports.

CREATE INDEX IF NOT EXISTS idx_tracks_recording_mbid_cov
    ON tracks (recording_mbid) INCLUDE (release_mbid);

DROP INDEX IF EXISTS idx_tracks_recording_mbid;
DROP INDEX IF EXISTS idx_recording_isrcs_recording_mbid;
DROP INDEX IF EXISTS idx_acoustid_fp_track_id;
