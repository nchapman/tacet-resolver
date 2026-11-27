package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nchapman/tacet-resolver/internal/chromaprint"
	"github.com/nchapman/tacet-resolver/internal/db"
	"github.com/nchapman/tacet-resolver/internal/fpindex"
	"github.com/nchapman/tacet-resolver/internal/importer"
)

var version = "dev"

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cmd := os.Args[1]
	args := os.Args[2:]

	if cmd == "version" || cmd == "--version" || cmd == "-v" {
		fmt.Println(version)
		return
	}

	pool, err := db.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	switch cmd {
	case "migrate":
		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}
		logger.Info("migrations applied successfully")

	case "mb":
		fs := flag.NewFlagSet("mb", flag.ExitOnError)
		releasePath := fs.String("release", "", "Path to MusicBrainz release.tar.xz (or .jsonl)")
		artistPath := fs.String("artist", "", "Optional path to MusicBrainz artist.tar.xz (or .jsonl)")
		releaseGroupPath := fs.String("release-group", "", "Optional path to MusicBrainz release-group.tar.xz (or .jsonl)")
		workPath := fs.String("work", "", "Optional path to MusicBrainz work.tar.xz (or .jsonl)")
		recordingPath := fs.String("recording", "", "Optional path to MusicBrainz recording.tar.xz (standalone recordings)")
		batchSize := fs.Int("batch-size", 2500, "Releases per Postgres COPY batch")
		workers := fs.Int("workers", 0, "Parallel JSON parsing workers (0 = auto)")
		bulk := fs.Bool("bulk", false, "Drop secondary/GIN indexes before import and rebuild + ANALYZE after")
		_ = fs.Parse(args)

		if *releasePath == "" && *artistPath == "" && *releaseGroupPath == "" && *workPath == "" && *recordingPath == "" {
			fmt.Fprintln(os.Stderr, "at least one of --artist, --release-group, --work, --release, or --recording is required")
			os.Exit(2)
		}
		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}

		mbImp := importer.NewMusicBrainzImporter(pool, *batchSize, logger)
		if *workers > 0 {
			mbImp.SetWorkers(*workers)
		}
		var importErr error
		indexesDropped := false
		if *bulk {
			if err := mbImp.DropSecondaryIndexes(ctx); err != nil {
				logger.Error("drop secondary indexes failed", "error", err)
				os.Exit(1)
			}
			indexesDropped = true
		}
		if importErr == nil && *artistPath != "" {
			if _, err := mbImp.ImportArtistsFile(ctx, *artistPath); err != nil {
				logger.Error("artist import failed", "error", err)
				importErr = err
			}
		}
		if importErr == nil && *releaseGroupPath != "" {
			if _, err := mbImp.ImportReleaseGroupsFile(ctx, *releaseGroupPath); err != nil {
				logger.Error("release group import failed", "error", err)
				importErr = err
			}
		}
		if importErr == nil && *workPath != "" {
			if _, err := mbImp.ImportWorksFile(ctx, *workPath); err != nil {
				logger.Error("work import failed", "error", err)
				importErr = err
			}
		}
		if importErr == nil && *releasePath != "" {
			if _, err := mbImp.ImportReleasesFile(ctx, *releasePath); err != nil {
				logger.Error("release import failed", "error", err)
				importErr = err
			}
		}
		if importErr == nil && *recordingPath != "" {
			if _, err := mbImp.ImportStandaloneRecordingsFile(ctx, *recordingPath); err != nil {
				logger.Error("standalone recording import failed", "error", err)
				importErr = err
			}
		}
		if indexesDropped {
			// Always rebuild dropped secondary/GIN indexes even if an import step
			// failed, so the resolver database is never left without indexes.
			rebuildCtx := ctx
			if rebuildCtx.Err() != nil {
				rebuildCtx = context.Background()
			}
			if err := mbImp.RebuildSecondaryIndexes(rebuildCtx); err != nil {
				logger.Error("rebuild secondary indexes failed", "error", err)
				os.Exit(1)
			}
		}
		if importErr != nil {
			os.Exit(1)
		}

	case "acoustid":
		fs := flag.NewFlagSet("acoustid", flag.ExitOnError)
		dir := fs.String("dir", "", "Directory containing AcoustID daily .jsonl.gz files")
		fpURL := fs.String("fpindex-url", os.Getenv("FPINDEX_URL"), "acoustid-index base URL")
		idxName := fs.String("index", envOrDefault("FPINDEX_NAME", "main"), "acoustid-index index name")
		batchSize := fs.Int("batch-size", 1000, "Rows per batch")
		_ = fs.Parse(args)

		if *dir == "" {
			fmt.Fprintln(os.Stderr, "--dir is required")
			os.Exit(2)
		}
		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}

		var fpClient *fpindex.Client
		if *fpURL != "" {
			fpClient = fpindex.NewClient(*fpURL, *idxName)
		}
		aidImp := importer.NewAcoustIDImporter(pool, fpClient, *batchSize, logger)
		if err := aidImp.ImportDir(ctx, *dir); err != nil {
			logger.Error("acoustid import failed", "error", err)
			os.Exit(1)
		}

	case "acoustid-sync":
		fs := flag.NewFlagSet("acoustid-sync", flag.ExitOnError)
		baseURL := fs.String("base-url", "https://data.acoustid.org", "AcoustID dump base URL")
		fromDate := fs.String("from", "", "Optional start date YYYY-MM-DD (inclusive)")
		toDate := fs.String("to", "", "Optional end date YYYY-MM-DD (inclusive)")
		maxPerTrack := fs.Int("max-per-track", 1, "Top fingerprints to keep per AcoustID track_id")
		maxPerRecording := fs.Int("max-per-recording", 3, "Top AcoustID track_ids to keep per MusicBrainz recording")
		dlConcurrency := fs.Int("download-concurrency", 4, "Rolling download prefetch window")
		scratchDir := fs.String("scratch-dir", "/tmp/acoustid-sync", "Scratch directory for temporary downloaded files")
		fpURL := fs.String("fpindex-url", os.Getenv("FPINDEX_URL"), "acoustid-index base URL")
		idxName := fs.String("index", envOrDefault("FPINDEX_NAME", "main"), "acoustid-index index name")
		batchSize := fs.Int("batch-size", 1000, "Rows per DB batch")
		syncFP := fs.Bool("sync-fpindex", true, "Sync newly imported fingerprints into acoustid-index")
		ignoreWM := fs.Bool("ignore-watermarks", false, "Process [from, to] window regardless of saved watermarks")
		_ = fs.Parse(args)

		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}
		var fpClient *fpindex.Client
		if *fpURL != "" && *syncFP {
			fpClient = fpindex.NewClient(*fpURL, *idxName)
		}
		aidImp := importer.NewAcoustIDImporter(pool, fpClient, *batchSize, logger)
		stats, err := aidImp.SyncFromRemote(ctx, importer.AcoustIDSyncOptions{
			BaseURL:             *baseURL,
			FromDate:            *fromDate,
			ToDate:              *toDate,
			MaxPerTrack:         *maxPerTrack,
			MaxPerRecording:     *maxPerRecording,
			DownloadConcurrency: *dlConcurrency,
			ScratchDir:          *scratchDir,
			SyncFPIndex:         *syncFP,
			IgnoreWatermarks:    *ignoreWM,
		})
		if err != nil {
			logger.Error("acoustid-sync failed", "error", err)
			os.Exit(1)
		}
		mbDownloaded := float64(stats.BytesDownloaded) / (1024 * 1024)
		keepPct := 0.0
		if stats.RawFPSeen > 0 {
			keepPct = 100.0 * float64(stats.KeptFPWritten) / float64(stats.RawFPSeen)
		}
		logger.Info("acoustid-sync complete",
			"mbid_files", stats.MBIDFiles,
			"track_fp_files", stats.TrackFPFiles,
			"fp_files", stats.FPFiles,
			"downloaded_mb", fmt.Sprintf("%.1f", mbDownloaded),
			"keep_set_size", stats.KeepSetSize,
			"raw_fp_seen", stats.RawFPSeen,
			"kept_fp_written", stats.KeptFPWritten,
			"keep_pct", fmt.Sprintf("%.1f%%", keepPct),
			"elapsed", stats.Elapsed.Round(time.Millisecond).String(),
		)

	case "sync-fpindex":
		fs := flag.NewFlagSet("sync-fpindex", flag.ExitOnError)
		fpURL := fs.String("fpindex-url", os.Getenv("FPINDEX_URL"), "acoustid-index base URL")
		idxName := fs.String("index", envOrDefault("FPINDEX_NAME", "main"), "acoustid-index index name")
		batchSize := fs.Int("batch-size", 2000, "Fingerprints per _update batch")
		full := fs.Bool("full", false, "Re-sync all fingerprints from ID 0 instead of resuming from watermark")
		_ = fs.Parse(args)

		if *fpURL == "" {
			fmt.Fprintln(os.Stderr, "--fpindex-url or FPINDEX_URL is required")
			os.Exit(2)
		}
		fpClient := fpindex.NewClient(*fpURL, *idxName)
		aidImp := importer.NewAcoustIDImporter(pool, fpClient, *batchSize, logger)
		if err := aidImp.SyncIndex(ctx, *full); err != nil {
			logger.Error("fpindex sync failed", "error", err)
			os.Exit(1)
		}

	case "compact-fingerprints":
		fs := flag.NewFlagSet("compact-fingerprints", flag.ExitOnError)
		maxFrames := fs.Int("max-frames", chromaprint.MaxStoredSubfingerprints, "Maximum Chromaprint subfingerprints to retain (480 ≈ 60s)")
		_ = fs.Parse(args)

		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}
		aidImp := importer.NewAcoustIDImporter(pool, nil, 10000, logger)
		rows, err := aidImp.CompactFingerprints(ctx, *maxFrames)
		if err != nil {
			logger.Error("compact-fingerprints failed", "error", err)
			os.Exit(1)
		}
		logger.Info("compact-fingerprints complete", "rows", rows, "max_frames", *maxFrames)

	case "prune-fingerprints":
		fs := flag.NewFlagSet("prune-fingerprints", flag.ExitOnError)
		maxPerTrack := fs.Int("max-per-track", 1, "Maximum fingerprints to keep per AcoustID track_id")
		maxPerRecording := fs.Int("max-per-recording", 3, "Maximum AcoustID track_ids to keep per MusicBrainz recording")
		_ = fs.Parse(args)

		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}
		aidImp := importer.NewAcoustIDImporter(pool, nil, 1000, logger)
		if _, err := aidImp.PruneFingerprints(ctx, *maxPerTrack, *maxPerRecording); err != nil {
			logger.Error("prune fingerprints failed", "error", err)
			os.Exit(1)
		}

	case "mb-sync":
		fs := flag.NewFlagSet("mb-sync", flag.ExitOnError)
		baseURL := fs.String("base-url", "https://data.metabrainz.org/pub/musicbrainz/data/json-dumps", "MusicBrainz JSON dump base URL")
		scratchDir := fs.String("scratch-dir", "/tmp/mb-sync", "Scratch directory for downloaded .tar.xz files")
		batchSize := fs.Int("batch-size", 2500, "Releases per Postgres COPY batch")
		workers := fs.Int("workers", 0, "Parallel JSON parsing workers (0 = auto)")
		force := fs.Bool("force", false, "Re-import even if LATEST matches saved watermark")
		_ = fs.Parse(args)

		if err := db.Migrate(ctx, pool); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}
		mbImp := importer.NewMusicBrainzImporter(pool, *batchSize, logger)
		if *workers > 0 {
			mbImp.SetWorkers(*workers)
		}
		stats, err := mbImp.SyncLatestDump(ctx, importer.MusicBrainzSyncOptions{
			BaseURL:    *baseURL,
			ScratchDir: *scratchDir,
			Force:      *force,
		})
		if err != nil {
			logger.Error("mb-sync failed", "error", err)
			os.Exit(1)
		}
		logger.Info("mb-sync complete",
			"version", stats.DumpVersion,
			"skipped", stats.Skipped,
			"artists", stats.Artists,
			"release_groups", stats.ReleaseGroups,
			"works", stats.Works,
			"releases", stats.Releases,
			"recordings", stats.Recordings,
			"downloaded_mb", fmt.Sprintf("%.1f", float64(stats.BytesDownloaded)/(1024*1024)),
			"elapsed", stats.Elapsed.Round(time.Millisecond).String(),
		)

	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: tacet-importer <command> [flags]

Commands:
  migrate               Apply Postgres schema migrations
  mb                    Import MusicBrainz JSONL dumps (--release, --artist, --recording)
  mb-sync               Download and online-upsert the latest MusicBrainz JSON dump from data.metabrainz.org
  acoustid              Import AcoustID daily .jsonl.gz dumps from a local dir (--dir)
  acoustid-sync         Two-phase rolling-window sync directly from data.acoustid.org
  sync-fpindex          Push MBID-linked fingerprints from Postgres into acoustid-index
  prune-fingerprints    Keep only the highest-consensus fingerprints per track/recording
  compact-fingerprints  Truncate stored Chromaprints to --max-frames (default 480 ≈ 60s) and rebuild table inline`)
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
