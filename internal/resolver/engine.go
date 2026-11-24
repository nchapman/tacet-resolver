package resolver

import (
	"context"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/nchapman/tacet-resolver/internal/chromaprint"
	"github.com/nchapman/tacet-resolver/internal/normalize"
)

const (
	defaultAlbumThreshold       = 0.60
	defaultTrackThreshold       = 0.55
	defaultFingerprintThreshold = 0.50
	maxCandidateReleases        = 40
	maxCandidateRecordings      = 30
	maxAlbumAnchorFingerprints  = 8
	maxGlobalTrackWorkers       = 16
	fpTier1Limit                = 20
	fpTier2Limit                = 100
	albumSkipFPConfidence       = 0.88
	albumSkipFPMatchRatio       = 0.80
	maxGenres                   = 5
)

// Engine resolves albums and standalone tracks by combining all available signals
// (UPC, ISRC, Chromaprint fingerprints, and fuzzy metadata) against the local catalog.
type Engine struct {
	store          Store
	fpIndex        FingerprintIndex
	logger         *slog.Logger
	albumThreshold float64
	trackThreshold float64
	globalTrackSem chan struct{}
}

// NewEngine constructs a resolution Engine. fpIndex may be nil if fingerprint
// search is disabled.
func NewEngine(store Store, fpIndex FingerprintIndex, logger *slog.Logger) *Engine {
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		store:          store,
		fpIndex:        fpIndex,
		logger:         logger,
		albumThreshold: defaultAlbumThreshold,
		trackThreshold: defaultTrackThreshold,
		globalTrackSem: make(chan struct{}, maxGlobalTrackWorkers),
	}
}

// ResolveAlbum resolves an album request to a single canonical MusicBrainz release
// and aligns each input track 1-to-1 to its recording.
func (e *Engine) ResolveAlbum(ctx context.Context, req AlbumResolveRequest) (AlbumResolveResponse, error) {
	if len(req.Tracks) == 0 {
		return unmatchedAlbumResponse(nil, 0), nil
	}

	candidateIDs := make(map[string]struct{})
	var candidateOrder []string
	addCandidate := func(id string, capLimit int) {
		if len(candidateOrder) >= capLimit {
			return
		}
		if _, exists := candidateIDs[id]; !exists {
			candidateIDs[id] = struct{}{}
			candidateOrder = append(candidateOrder, id)
		}
	}
	upcMatched := make(map[string]bool)
	mbidMatched := make(map[string]bool)

	// 0. Direct Release MBID signal (highest priority when caller already has MBID tags)
	if reqMBID := strings.TrimSpace(req.ReleaseMBID); isValidUUID(reqMBID) {
		addCandidate(reqMBID, maxCandidateReleases)
		mbidMatched[reqMBID] = true
	}

	// 1. UPC / Barcode signal (up to 10 reserved slots)
	if variants := normalize.BarcodeVariants(req.UPC); len(variants) > 0 {
		ids, err := e.store.FindReleaseMBIDsByBarcodes(ctx, variants, 10)
		if err != nil {
			return AlbumResolveResponse{}, err
		}
		for _, id := range ids {
			addCandidate(id, 12)
			upcMatched[id] = true
		}
	}

	// 2. Track ISRC signals
	inputISRCByIdx := make(map[int]string)
	var uniqueISRCs []string
	seenISRC := make(map[string]bool)
	for _, tr := range req.Tracks {
		if norm := normalize.ISRC(tr.ISRC); norm != "" {
			inputISRCByIdx[tr.Index] = norm
			if !seenISRC[norm] {
				seenISRC[norm] = true
				uniqueISRCs = append(uniqueISRCs, norm)
			}
		}
	}

	isrcRecordings, err := e.store.FindRecordingMBIDsByISRCs(ctx, uniqueISRCs)
	if err != nil {
		return AlbumResolveResponse{}, err
	}
	var anchorRecordingIDs []string
	seenRec := make(map[string]bool)
	for _, recIDs := range isrcRecordings {
		for _, id := range recIDs {
			if !seenRec[id] {
				seenRec[id] = true
				anchorRecordingIDs = append(anchorRecordingIDs, id)
			}
		}
	}

	// Track direct Recording MBID hints
	inputRecMBIDByIdx := make(map[int]string)
	for _, tr := range req.Tracks {
		if id := strings.TrimSpace(tr.RecordingMBID); isValidUUID(id) {
			inputRecMBIDByIdx[tr.Index] = id
			if !seenRec[id] {
				seenRec[id] = true
				anchorRecordingIDs = append(anchorRecordingIDs, id)
			}
		}
	}

	// Two-stage resolution: when strong IDs (releaseMbid, upc, recordingMbid, isrc)
	// already produce candidates, score them first and skip anchor fingerprint RPCs
	// if they already nail the album at high confidence + track coverage.
	albumArtist := detectAlbumArtist(req)
	normArtist := normalize.CanonicalArtist(albumArtist)
	normAlbum := normalize.StripEdition(req.Album)

	fpScoresByIdx := make(map[int]map[string]float64)
	anchorLimit := len(candidateOrder) + 15
	if anchorLimit > maxCandidateReleases-12 {
		anchorLimit = maxCandidateReleases - 12
	}
	if len(anchorRecordingIDs) > 0 {
		relIDs, err := e.store.FindReleaseMBIDsByRecordings(ctx, anchorRecordingIDs, len(req.Tracks), 15)
		if err != nil {
			return AlbumResolveResponse{}, err
		}
		for _, id := range relIDs {
			addCandidate(id, anchorLimit)
		}
	}

	skipFingerprints := false
	var releases []ReleaseRecord
	var best *scoredAlbum

	if len(candidateOrder) > 0 {
		releases, err = e.store.GetReleasesWithTracks(ctx, candidateOrder)
		if err != nil {
			return AlbumResolveResponse{}, err
		}
		best = e.pickBestAlbumCandidate(req, albumArtist, releases, mbidMatched, upcMatched, inputRecMBIDByIdx, inputISRCByIdx, isrcRecordings, fpScoresByIdx)
		if best != nil && (mbidMatched[best.release.MBID] || upcMatched[best.release.MBID]) &&
			best.confidence >= albumSkipFPConfidence && best.matchRatio() >= albumSkipFPMatchRatio {
			skipFingerprints = true
		}
	}

	// 3. Track Chromaprint fingerprint signals (bounded to at most maxAlbumAnchorFingerprints
	// evenly sampled tracks), only when Stage 1 didn't already nail the release.
	if !skipFingerprints {
		anchorTracks := selectAnchorFingerprintTracks(req.Tracks, maxAlbumAnchorFingerprints)
		if len(anchorTracks) > 0 && e.fpIndex != nil {
			fpScoresByIdx = e.lookupAlbumAnchorFingerprints(ctx, anchorTracks)
			var newRecIDs []string
			for _, scores := range fpScoresByIdx {
				for recID := range scores {
					if !seenRec[recID] {
						seenRec[recID] = true
						newRecIDs = append(newRecIDs, recID)
					}
				}
			}
			if len(newRecIDs) > 0 {
				relIDs, err := e.store.FindReleaseMBIDsByRecordings(ctx, newRecIDs, len(req.Tracks), 15)
				if err != nil {
					return AlbumResolveResponse{}, err
				}
				for _, id := range relIDs {
					addCandidate(id, maxCandidateReleases-12)
				}
			}
		}

		// 4. Metadata signal (album + artist). Skip when direct release MBID/UPC
		// already produced candidates to avoid unnecessary trigram scans.
		if len(mbidMatched) == 0 && len(upcMatched) == 0 && (normArtist != "" || normAlbum != "") {
			relIDs, err := e.store.SearchReleaseMBIDsByMetadata(ctx, normArtist, normAlbum, len(req.Tracks), 20)
			if err != nil {
				return AlbumResolveResponse{}, err
			}
			for _, id := range relIDs {
				addCandidate(id, maxCandidateReleases)
			}
		}

		if len(candidateOrder) == 0 {
			return unmatchedAlbumResponse(req.Tracks, 0), nil
		}

		// Fetch only newly discovered candidate releases we haven't loaded yet.
		loaded := make(map[string]bool, len(releases))
		for _, r := range releases {
			loaded[r.MBID] = true
		}
		var toFetch []string
		for _, id := range candidateOrder {
			if !loaded[id] {
				toFetch = append(toFetch, id)
			}
		}
		if len(toFetch) > 0 {
			more, err := e.store.GetReleasesWithTracks(ctx, toFetch)
			if err != nil {
				return AlbumResolveResponse{}, err
			}
			releases = append(releases, more...)
		}
		if len(releases) == 0 {
			return unmatchedAlbumResponse(req.Tracks, 0), nil
		}

		best = e.pickBestAlbumCandidate(req, albumArtist, releases, mbidMatched, upcMatched, inputRecMBIDByIdx, inputISRCByIdx, isrcRecordings, fpScoresByIdx)
	}

	if best == nil || best.confidence < e.albumThreshold {
		conf := 0.0
		if best != nil {
			conf = roundScore(best.confidence)
		}
		return unmatchedAlbumResponse(req.Tracks, conf), nil
	}

	// Enrich only the single winning release's matched tracks from recordings
	// (avoids joining all 40 candidate releases against the 41M-row recordings table).
	matchedRecIDs := make([]string, 0, len(best.alignments))
	seenMatchedRec := make(map[string]bool)
	for _, align := range best.alignments {
		if align.track != nil && align.confidence >= e.trackThreshold && !seenMatchedRec[align.track.RecordingMBID] {
			seenMatchedRec[align.track.RecordingMBID] = true
			matchedRecIDs = append(matchedRecIDs, align.track.RecordingMBID)
		}
	}
	recByID := make(map[string]RecordingRecord, len(matchedRecIDs))
	if len(matchedRecIDs) > 0 {
		recs, recErr := e.store.GetRecordingsByMBIDs(ctx, matchedRecIDs)
		if recErr != nil {
			e.logger.Warn("winning release recording enrichment failed", "error", recErr)
		} else {
			for _, rec := range recs {
				recByID[rec.MBID] = rec
			}
		}
	}

	// Fetch artist fallback genres only for the winning release + its tracks.
	artistIDs := collectAlbumArtistIDs(best.release, recByID)
	artistGenres, err := e.store.GetArtistGenres(ctx, artistIDs)
	if err != nil {
		e.logger.Warn("artist genre lookup failed", "error", err)
		artistGenres = nil
	}

	albumGenres := pickGenres(best.release.Genres, nil, artistGenres[best.release.ArtistMBID])
	resolvedAlbum := &ResolvedAlbum{
		ReleaseMBID:      best.release.MBID,
		ReleaseGroupMBID: best.release.ReleaseGroupMBID,
		ArtistMBID:       best.release.ArtistMBID,
		Title:            best.release.Title,
		Artist:           best.release.ArtistName,
		Year:             chooseReleaseYear(best.release),
		UPC:              best.release.Barcode,
		Genres:           albumGenres,
	}

	resolvedTracks := make([]ResolvedTrack, 0, len(req.Tracks))
	unmatched := make([]int, 0)
	for _, align := range best.alignments {
		if align.track == nil || align.confidence < e.trackThreshold {
			resolvedTracks = append(resolvedTracks, ResolvedTrack{
				Index:      align.input.Index,
				Matched:    false,
				Confidence: roundScore(align.confidence),
			})
			unmatched = append(unmatched, align.input.Index)
			continue
		}

		tr := align.track
		rec := recByID[tr.RecordingMBID]

		artistMBID := tr.ArtistMBID
		if artistMBID == "" {
			artistMBID = rec.ArtistMBID
		}
		durMs := tr.DurationMs
		if durMs == nil || *durMs <= 0 {
			durMs = rec.DurationMs
		}
		isrcs := tr.ISRCs
		if len(isrcs) == 0 {
			isrcs = rec.ISRCs
		}
		genres := tr.Genres
		if len(genres) == 0 {
			genres = rec.Genres
		}

		var durSec *float64
		if durMs != nil && *durMs > 0 {
			v := math.Round(float64(*durMs)/10.0) / 100.0
			durSec = &v
		}
		trackGenres := pickGenres(genres, best.release.Genres, artistGenres[artistMBID])
		if len(trackGenres) == 0 {
			trackGenres = albumGenres
		}

		resolvedTracks = append(resolvedTracks, ResolvedTrack{
			Index:            align.input.Index,
			Matched:          true,
			Confidence:       roundScore(align.confidence),
			MatchedBy:        align.sources,
			RecordingMBID:    tr.RecordingMBID,
			ArtistMBID:       artistMBID,
			ReleaseMBID:      best.release.MBID,
			ReleaseGroupMBID: best.release.ReleaseGroupMBID,
			ISRC:             pickISRC(isrcs),
			Title:            tr.Title,
			Artist:           tr.ArtistName,
			DurationSec:      durSec,
			Genres:           trackGenres,
		})
	}

	return AlbumResolveResponse{
		Matched:          true,
		Confidence:       roundScore(best.confidence),
		MatchedBy:        best.sources,
		Album:            resolvedAlbum,
		Tracks:           resolvedTracks,
		UnmatchedIndices: unmatched,
	}, nil
}

// ResolveTracks resolves a batch of independent tracks 1-to-1 aligned with input order.
func (e *Engine) ResolveTracks(ctx context.Context, req TrackBatchResolveRequest) (TrackBatchResolveResponse, error) {
	results := make([]ResolvedTrack, len(req.Tracks))

	// Batch ISRC lookup across all tracks in the request.
	var allISRCs []string
	seenISRC := make(map[string]bool)
	for _, tr := range req.Tracks {
		if norm := normalize.ISRC(tr.ISRC); norm != "" && !seenISRC[norm] {
			seenISRC[norm] = true
			allISRCs = append(allISRCs, norm)
		}
	}
	isrcMap, err := e.store.FindRecordingMBIDsByISRCs(ctx, allISRCs)
	if err != nil {
		return TrackBatchResolveResponse{}, err
	}

	// Resolve tracks concurrently with bounded parallelism while preserving 1-to-1 order.
	const maxWorkers = 8
	sem := make(chan struct{}, maxWorkers)
	var (
		wg       sync.WaitGroup
		firstErr error
		errMu    sync.Mutex
	)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	for i, input := range req.Tracks {
		wg.Add(1)
		go func(idx int, in TrackInput) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errMu.Lock()
				if firstErr == nil {
					firstErr = ctx.Err()
				}
				errMu.Unlock()
				return
			}
			// Also acquire global worker slot to bound concurrent DB fan-out across requests.
			if e.globalTrackSem != nil {
				select {
				case e.globalTrackSem <- struct{}{}:
					defer func() { <-e.globalTrackSem }()
				case <-ctx.Done():
					errMu.Lock()
					if firstErr == nil {
						firstErr = ctx.Err()
					}
					errMu.Unlock()
					return
				}
			}
			res, err := e.resolveSingleTrack(ctx, in, isrcMap)
			if err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				errMu.Unlock()
				return
			}
			results[idx] = res
		}(i, input)
	}
	wg.Wait()
	if firstErr != nil {
		return TrackBatchResolveResponse{}, firstErr
	}
	if err := ctx.Err(); err != nil {
		return TrackBatchResolveResponse{}, err
	}

	// Batch artist-genre fallback across all matched tracks that have no
	// recording-level genres (avoids N+1 queries on large track batches).
	var missingGenreArtistIDs []string
	seenArtist := make(map[string]bool)
	for _, res := range results {
		if res.Matched && len(res.Genres) == 0 && res.ArtistMBID != "" && !seenArtist[res.ArtistMBID] {
			seenArtist[res.ArtistMBID] = true
			missingGenreArtistIDs = append(missingGenreArtistIDs, res.ArtistMBID)
		}
	}
	if len(missingGenreArtistIDs) > 0 {
		if artistGenres, err := e.store.GetArtistGenres(ctx, missingGenreArtistIDs); err == nil {
			for i := range results {
				if results[i].Matched && len(results[i].Genres) == 0 && results[i].ArtistMBID != "" {
					results[i].Genres = pickGenres(nil, nil, artistGenres[results[i].ArtistMBID])
				}
			}
		}
	}

	return TrackBatchResolveResponse{Tracks: results}, nil
}

func (e *Engine) resolveSingleTrack(ctx context.Context, input TrackInput, isrcMap map[string][]string) (ResolvedTrack, error) {
	candidatesByID := make(map[string]RecordingRecord)
	mbidHits := make(map[string]bool)
	isrcHits := make(map[string]bool)
	var fpHits map[string]float64

	var directIDs []string
	seenID := make(map[string]bool)

	if recID := strings.TrimSpace(input.RecordingMBID); isValidUUID(recID) {
		mbidHits[recID] = true
		seenID[recID] = true
		directIDs = append(directIDs, recID)
	}

	if normISRC := normalize.ISRC(input.ISRC); normISRC != "" {
		for _, recID := range isrcMap[normISRC] {
			isrcHits[recID] = true
			if !seenID[recID] {
				seenID[recID] = true
				directIDs = append(directIDs, recID)
			}
		}
	}

	if strings.TrimSpace(input.Fingerprint) != "" {
		dur := 0.0
		if input.DurationSec != nil {
			dur = *input.DurationSec
		}
		scores, fpErr := e.lookupFingerprint(ctx, input.Fingerprint, dur)
		if fpErr != nil {
			e.logger.Warn("fingerprint lookup failed for track", "track_index", input.Index, "error", fpErr)
		} else {
			fpHits = scores
			for recID := range scores {
				if !seenID[recID] {
					seenID[recID] = true
					directIDs = append(directIDs, recID)
				}
			}
		}
	}

	if len(directIDs) > 0 {
		recs, err := e.store.GetRecordingsByMBIDs(ctx, directIDs)
		if err != nil {
			return ResolvedTrack{}, err
		}
		for _, rec := range recs {
			candidatesByID[rec.MBID] = rec
		}
	}

	// Gate metadata search: if direct MBID/ISRC/fingerprint already yielded a
	// strong candidate (>= 0.85), skip the metadata query (avoiding unnecessary
	// GIN trigram scans on 41M recordings).
	strongDirectMatch := false
	for _, rec := range candidatesByID {
		s, _, _ := scoreStandaloneRecording(input, rec, mbidHits[rec.MBID], isrcHits[rec.MBID], fpHits[rec.MBID])
		if s >= 0.85 {
			strongDirectMatch = true
			break
		}
	}

	normArtist := normalize.CanonicalArtist(input.Artist)
	normTitle := normalize.StripFeat(input.Title)
	if !strongDirectMatch && normTitle != "" {
		durMs := 0
		if input.DurationSec != nil && *input.DurationSec > 0 {
			durMs = int(math.Round(*input.DurationSec * 1000))
		}
		metaRecs, err := e.store.SearchRecordingsByMetadata(ctx, normArtist, normTitle, durMs, maxCandidateRecordings)
		if err != nil {
			return ResolvedTrack{}, err
		}
		for _, rec := range metaRecs {
			candidatesByID[rec.MBID] = rec
		}
	}

	if len(candidatesByID) == 0 {
		return ResolvedTrack{
			Index:      input.Index,
			Matched:    false,
			Confidence: 0,
		}, nil
	}

	var bestRec *RecordingRecord
	bestScore := -1.0
	bestSort := -1.0
	var bestSources []MatchSource

	for _, rec := range candidatesByID {
		score, sortKey, sources := scoreStandaloneRecording(input, rec, mbidHits[rec.MBID], isrcHits[rec.MBID], fpHits[rec.MBID])
		if sortKey > bestSort {
			r := rec
			bestRec = &r
			bestScore = score
			bestSort = sortKey
			bestSources = sources
		}
	}

	if bestRec == nil || bestScore < e.trackThreshold {
		conf := 0.0
		if bestScore > 0 {
			conf = roundScore(bestScore)
		}
		return ResolvedTrack{
			Index:      input.Index,
			Matched:    false,
			Confidence: conf,
		}, nil
	}

	var durSec *float64
	if bestRec.DurationMs != nil && *bestRec.DurationMs > 0 {
		v := math.Round(float64(*bestRec.DurationMs)/10.0) / 100.0
		durSec = &v
	}

	return ResolvedTrack{
		Index:            input.Index,
		Matched:          true,
		Confidence:       roundScore(bestScore),
		MatchedBy:        bestSources,
		RecordingMBID:    bestRec.MBID,
		ArtistMBID:       bestRec.ArtistMBID,
		ReleaseMBID:      bestRec.PrimaryReleaseMBID,
		ReleaseGroupMBID: bestRec.PrimaryReleaseGroupMBID,
		ISRC:             pickISRC(bestRec.ISRCs),
		Title:            bestRec.Title,
		Artist:           bestRec.ArtistName,
		DurationSec:      durSec,
		Genres:           pickGenres(bestRec.Genres, nil, nil),
	}, nil
}

// lookupFingerprint decodes a Chromaprint string, queries acoustid-index for
// candidate fingerprint IDs, and verifies them in two tiers (top 20 first, then
// 21..100 only if no candidate in top 20 clears defaultFingerprintThreshold),
// cutting random Postgres heap IOPS by ~4-5x.
func (e *Engine) lookupFingerprint(ctx context.Context, encoded string, durationSec float64) (map[string]float64, error) {
	if e.fpIndex == nil {
		return nil, nil
	}
	alg, rawFP, err := chromaprint.Decode(encoded)
	if err != nil {
		return nil, err
	}
	// AcoustID / fpcalc default is algorithm 2 (header byte 1).
	if alg != 1 {
		return nil, nil
	}
	hashes := chromaprint.ExtractQuery(rawFP)
	if len(hashes) == 0 {
		return nil, nil
	}

	hits, err := e.fpIndex.Search(ctx, hashes, fpTier2Limit)
	if err != nil || len(hits) == 0 {
		return nil, err
	}

	ids := make([]int64, 0, len(hits))
	for _, h := range hits {
		ids = append(ids, h.ID)
	}

	// Tier 1: verify top 20 candidates from acoustid-index first.
	tier1End := len(ids)
	if tier1End > fpTier1Limit {
		tier1End = fpTier1Limit
	}
	scores, err := e.verifyFingerprintIDs(ctx, rawFP, durationSec, ids[:tier1End])
	if err != nil {
		return nil, err
	}
	if len(scores) > 0 || tier1End == len(ids) {
		return scores, nil
	}

	// Tier 2: fall back to candidates 21..100 only when Tier 1 found no match.
	return e.verifyFingerprintIDs(ctx, rawFP, durationSec, ids[tier1End:])
}

func (e *Engine) verifyFingerprintIDs(ctx context.Context, rawFP []int32, durationSec float64, ids []int64) (map[string]float64, error) {
	records, err := e.store.GetFingerprintsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	scores := make(map[string]float64)
	for _, rec := range records {
		if durationSec > 0 && rec.DurationSec > 0 {
			maxDurDiff := math.Max(15.0, 0.08*math.Min(durationSec, float64(rec.DurationSec)))
			if math.Abs(durationSec-float64(rec.DurationSec)) > maxDurDiff {
				continue
			}
		}
		sim := chromaprint.Compare(rawFP, rec.Fingerprint, chromaprint.DefaultMaxOffset)
		if sim < defaultFingerprintThreshold {
			continue
		}
		for _, mbid := range rec.RecordingMBIDs {
			if sim > scores[mbid] {
				scores[mbid] = sim
			}
		}
	}
	return scores, nil
}

// lookupAlbumAnchorFingerprints runs bounded concurrent fpindex searches across
// up to maxAlbumAnchorFingerprints tracks, then verifies the deduplicated top
// candidate IDs in a single batched Postgres query.
func (e *Engine) lookupAlbumAnchorFingerprints(ctx context.Context, anchorTracks []TrackInput) map[int]map[string]float64 {
	type anchorJob struct {
		idx         int
		rawFP       []int32
		durationSec float64
		hitIDs      []int64
	}

	jobs := make([]anchorJob, len(anchorTracks))
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup

	for i, tr := range anchorTracks {
		alg, rawFP, err := chromaprint.Decode(tr.Fingerprint)
		if err != nil || alg != 1 {
			continue
		}
		hashes := chromaprint.ExtractQuery(rawFP)
		if len(hashes) == 0 {
			continue
		}
		dur := 0.0
		if tr.DurationSec != nil {
			dur = *tr.DurationSec
		}
		jobs[i] = anchorJob{idx: tr.Index, rawFP: rawFP, durationSec: dur}

		wg.Add(1)
		go func(slot int, h []uint32) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			hits, err := e.fpIndex.Search(ctx, h, fpTier1Limit)
			if err != nil {
				e.logger.Warn("fingerprint lookup failed; continuing with other signals", "track_index", jobs[slot].idx, "error", err)
				return
			}
			ids := make([]int64, 0, len(hits))
			for _, hit := range hits {
				ids = append(ids, hit.ID)
			}
			jobs[slot].hitIDs = ids
		}(i, hashes)
	}
	wg.Wait()

	// Single batched Postgres fetch across all anchor tracks' top candidate IDs.
	uniqueIDs := make([]int64, 0, len(anchorTracks)*fpTier1Limit)
	seenID := make(map[int64]bool)
	for _, job := range jobs {
		for _, id := range job.hitIDs {
			if !seenID[id] {
				seenID[id] = true
				uniqueIDs = append(uniqueIDs, id)
			}
		}
	}
	if len(uniqueIDs) == 0 {
		return nil
	}

	records, err := e.store.GetFingerprintsByIDs(ctx, uniqueIDs)
	if err != nil {
		e.logger.Warn("batched fingerprint fetch failed", "error", err)
		return nil
	}
	recByID := make(map[int64]FingerprintRecord, len(records))
	for _, r := range records {
		recByID[r.ID] = r
	}

	out := make(map[int]map[string]float64)
	for _, job := range jobs {
		if len(job.rawFP) == 0 || len(job.hitIDs) == 0 {
			continue
		}
		scores := make(map[string]float64)
		for _, id := range job.hitIDs {
			rec, ok := recByID[id]
			if !ok {
				continue
			}
			if job.durationSec > 0 && rec.DurationSec > 0 {
				maxDurDiff := math.Max(15.0, 0.08*math.Min(job.durationSec, float64(rec.DurationSec)))
				if math.Abs(job.durationSec-float64(rec.DurationSec)) > maxDurDiff {
					continue
				}
			}
			sim := chromaprint.Compare(job.rawFP, rec.Fingerprint, chromaprint.DefaultMaxOffset)
			if sim < defaultFingerprintThreshold {
				continue
			}
			for _, mbid := range rec.RecordingMBIDs {
				if sim > scores[mbid] {
					scores[mbid] = sim
				}
			}
		}
		if len(scores) > 0 {
			out[job.idx] = scores
		}
	}
	return out
}

func (e *Engine) pickBestAlbumCandidate(
	req AlbumResolveRequest,
	albumArtist string,
	releases []ReleaseRecord,
	mbidMatched map[string]bool,
	upcMatched map[string]bool,
	inputRecMBIDByIdx map[int]string,
	inputISRCByIdx map[int]string,
	isrcRecordings map[string][]string,
	fpScoresByIdx map[int]map[string]float64,
) *scoredAlbum {
	// Guard against multi-thousand-track box sets blowing up O(N*M) alignment
	// unless directly targeted by releaseMbid or UPC.
	maxReasonableTracks := len(req.Tracks) * 4
	if len(req.Tracks)+60 > maxReasonableTracks {
		maxReasonableTracks = len(req.Tracks) + 60
	}

	var best *scoredAlbum
	for i := range releases {
		rel := releases[i]
		if !mbidMatched[rel.MBID] && !upcMatched[rel.MBID] && len(rel.Tracks) > maxReasonableTracks {
			continue
		}
		cand := scoreAlbumCandidate(req, albumArtist, rel, mbidMatched[rel.MBID], upcMatched[rel.MBID], inputRecMBIDByIdx, inputISRCByIdx, isrcRecordings, fpScoresByIdx)
		if best == nil || cand.sortKey > best.sortKey {
			best = &cand
		}
	}
	return best
}

func (s *scoredAlbum) matchRatio() float64 {
	if len(s.alignments) == 0 {
		return 0
	}
	matched := 0
	for _, a := range s.alignments {
		if a.track != nil {
			matched++
		}
	}
	return float64(matched) / float64(len(s.alignments))
}

// --- Scoring & alignment helpers ---

type trackAlignment struct {
	input      TrackInput
	track      *ReleaseTrackRecord
	confidence float64
	sources    []MatchSource
}

type scoredAlbum struct {
	release    ReleaseRecord
	confidence float64
	sortKey    float64
	sources    []MatchSource
	alignments []trackAlignment
}

func scoreAlbumCandidate(
	req AlbumResolveRequest,
	albumArtist string,
	rel ReleaseRecord,
	isMBIDMatch bool,
	isUPCMatch bool,
	inputRecMBIDByIdx map[int]string,
	inputISRCByIdx map[int]string,
	isrcRecordings map[string][]string,
	fpScoresByIdx map[int]map[string]float64,
) scoredAlbum {
	alignments := alignTracks(req.Tracks, rel.Tracks, albumArtist, isMBIDMatch, isUPCMatch, inputRecMBIDByIdx, inputISRCByIdx, isrcRecordings, fpScoresByIdx)

	matchedCount := 0
	sumTrackConf := 0.0
	hasMBID := isMBIDMatch
	hasISRC := false
	hasFP := false
	hasMeta := false

	for _, a := range alignments {
		if a.track != nil && a.confidence >= defaultTrackThreshold {
			matchedCount++
			sumTrackConf += a.confidence
			for _, s := range a.sources {
				switch s {
				case MatchSourceMBID:
					hasMBID = true
				case MatchSourceISRC:
					hasISRC = true
				case MatchSourceFingerprint:
					hasFP = true
				case MatchSourceMetadata:
					hasMeta = true
				}
			}
		}
	}

	matchRatio := float64(matchedCount) / float64(len(req.Tracks))
	avgTrackConf := 0.0
	if matchedCount > 0 {
		avgTrackConf = sumTrackConf / float64(matchedCount)
	}

	// Metadata similarity at album level.
	weightSum := 0.0
	weightedScore := 0.0

	if req.Album != "" {
		sim := normalize.TextSimilarity(req.Album, rel.Title)
		weightedScore += 0.25 * sim
		weightSum += 0.25
		if sim >= 0.6 {
			hasMeta = true
		}
	}
	if albumArtist != "" {
		sim := normalize.TextSimilarity(albumArtist, rel.ArtistName)
		weightedScore += 0.15 * sim
		weightSum += 0.15
		if sim >= 0.6 {
			hasMeta = true
		}
	}

	// Track alignment is the dominant structural signal.
	trackStruct := matchRatio * avgTrackConf
	weightedScore += 0.50 * trackStruct
	weightSum += 0.50

	// Track count agreement.
	if rel.TrackCount > 0 {
		diff := math.Abs(float64(rel.TrackCount - len(req.Tracks)))
		tcScore := math.Max(0, 1.0-diff/math.Max(float64(len(req.Tracks)), 1.0))
		weightedScore += 0.10 * tcScore
		weightSum += 0.10
	}

	baseConf := 0.0
	if weightSum > 0 {
		baseConf = weightedScore / weightSum
	}

	// Strong identifier bonuses (MBID, UPC, ISRC, Chromaprint).
	if isMBIDMatch && matchRatio >= 0.5 {
		baseConf = math.Min(1.0, baseConf*0.40+0.60)
	}
	if isUPCMatch && matchRatio >= 0.5 {
		baseConf = math.Min(1.0, baseConf*0.55+0.45)
	}
	if hasFP && matchRatio >= 0.5 {
		baseConf = math.Min(1.0, baseConf+0.12)
	}
	if hasISRC && matchRatio >= 0.5 {
		baseConf = math.Min(1.0, baseConf+0.10)
	}

	// Mild year agreement adjustment.
	if req.Year != nil {
		if relYear := chooseReleaseYear(rel); relYear != nil {
			diff := math.Abs(float64(*req.Year - *relYear))
			if diff == 0 {
				baseConf = math.Min(1.0, baseConf+0.02)
			} else if diff > 3 {
				baseConf = math.Max(0, baseConf-0.03)
			}
		}
	}

	// Tie-breaker favors Official Album releases with exact track counts.
	tieBreak := 0.0
	if strings.EqualFold(rel.Status, "Official") {
		tieBreak += 0.015
	}
	if strings.EqualFold(rel.PrimaryType, "Album") && len(rel.SecondaryTypes) == 0 {
		tieBreak += 0.010
	}
	if rel.TrackCount == len(req.Tracks) {
		tieBreak += 0.008
	}

	var sources []MatchSource
	if hasMBID {
		sources = append(sources, MatchSourceMBID)
	}
	if isUPCMatch {
		sources = append(sources, MatchSourceUPC)
	}
	if hasISRC {
		sources = append(sources, MatchSourceISRC)
	}
	if hasFP {
		sources = append(sources, MatchSourceFingerprint)
	}
	if hasMeta {
		sources = append(sources, MatchSourceMetadata)
	}

	return scoredAlbum{
		release:    rel,
		confidence: clamp01(baseConf),
		sortKey:    clamp01(baseConf) + tieBreak,
		sources:    sources,
		alignments: alignments,
	}
}

func alignTracks(
	inputs []TrackInput,
	relTracks []ReleaseTrackRecord,
	albumArtist string,
	isMBIDMatch bool,
	isUPCMatch bool,
	inputRecMBIDByIdx map[int]string,
	inputISRCByIdx map[int]string,
	isrcRecordings map[string][]string,
	fpScoresByIdx map[int]map[string]float64,
) []trackAlignment {
	alignments := make([]trackAlignment, len(inputs))
	for i, in := range inputs {
		alignments[i] = trackAlignment{input: in}
	}
	if len(inputs) == 0 || len(relTracks) == 0 {
		return alignments
	}

	// Score all (input, release_track) pairs and assign globally best 1-to-1
	// matches descending by score so weak positional or early-track pairs
	// cannot steal strong ISRC/fingerprint/title matches.
	type pair struct {
		inIdx      int
		relIdx     int
		score      float64
		posMatched bool
		sources    []MatchSource
	}

	// Precompute normalized text variants once per track before the O(N*M)
	// pairwise alignment loop to avoid redundant NFKC + regex work.
	prepAlbumArtist := normalize.PrepareText(albumArtist)
	inTitles := make([]normalize.PreparedText, len(inputs))
	inArtists := make([]normalize.PreparedText, len(inputs))
	for i, in := range inputs {
		inTitles[i] = normalize.PrepareText(in.Title)
		if in.Artist != "" {
			inArtists[i] = normalize.PrepareText(in.Artist)
		} else {
			inArtists[i] = prepAlbumArtist
		}
	}
	rtTitles := make([]normalize.PreparedText, len(relTracks))
	rtArtists := make([]normalize.PreparedText, len(relTracks))
	for j, rt := range relTracks {
		rtTitles[j] = normalize.PrepareText(rt.Title)
		rtArtists[j] = normalize.PrepareText(rt.ArtistName)
	}

	pairs := make([]pair, 0, len(inputs)*len(relTracks))
	bestUnmatchedScore := make([]float64, len(inputs))

	for i, in := range inputs {
		for j, rt := range relTracks {
			posMatched := false
			if in.Track != nil {
				if in.Disc != nil {
					posMatched = rt.DiscNum == *in.Disc && rt.TrackNum == *in.Track
				} else {
					// Support both disc-1 track numbering and flat-numbered multi-disc libraries.
					posMatched = (rt.DiscNum == 1 && rt.TrackNum == *in.Track) || (j+1 == *in.Track)
				}
			}
			score, sources := scoreTrackPair(in, rt, albumArtist, inTitles[i], inArtists[i], rtTitles[j], rtArtists[j], isMBIDMatch, isUPCMatch, posMatched, inputRecMBIDByIdx[in.Index], inputISRCByIdx[in.Index], isrcRecordings, fpScoresByIdx[in.Index])
			if score > bestUnmatchedScore[i] {
				bestUnmatchedScore[i] = score
			}
			if score >= defaultTrackThreshold {
				pairs = append(pairs, pair{
					inIdx:      i,
					relIdx:     j,
					score:      score,
					posMatched: posMatched,
					sources:    sources,
				})
			}
		}
	}

	slices.SortFunc(pairs, func(a, b pair) int {
		if a.score != b.score {
			if a.score > b.score {
				return -1
			}
			return 1
		}
		if a.posMatched != b.posMatched {
			if a.posMatched {
				return -1
			}
			return 1
		}
		if a.inIdx != b.inIdx {
			return a.inIdx - b.inIdx
		}
		return a.relIdx - b.relIdx
	})

	usedIn := make([]bool, len(inputs))
	usedRel := make([]bool, len(relTracks))
	for _, p := range pairs {
		if usedIn[p.inIdx] || usedRel[p.relIdx] {
			continue
		}
		usedIn[p.inIdx] = true
		usedRel[p.relIdx] = true
		tr := relTracks[p.relIdx]
		alignments[p.inIdx] = trackAlignment{
			input:      inputs[p.inIdx],
			track:      &tr,
			confidence: p.score,
			sources:    p.sources,
		}
	}

	for i := range alignments {
		if alignments[i].track == nil {
			alignments[i].confidence = bestUnmatchedScore[i]
		}
	}
	return alignments
}

func scoreTrackPair(
	in TrackInput,
	rt ReleaseTrackRecord,
	albumArtist string,
	inTitle, inArtist, rtTitle, rtArtist normalize.PreparedText,
	isMBIDMatch bool,
	isUPCMatch bool,
	posMatched bool,
	inputRecMBID string,
	normISRC string,
	isrcRecordings map[string][]string,
	fpScores map[string]float64,
) (float64, []MatchSource) {
	var sources []MatchSource
	recMBIDMatch := inputRecMBID != "" && inputRecMBID == rt.RecordingMBID
	if recMBIDMatch {
		sources = append(sources, MatchSourceMBID)
	}
	isrcMatch := false
	if normISRC != "" {
		if slices.Contains(rt.ISRCs, normISRC) || slices.Contains(isrcRecordings[normISRC], rt.RecordingMBID) {
			isrcMatch = true
			sources = append(sources, MatchSourceISRC)
		}
	}

	fpSim := fpScores[rt.RecordingMBID]
	if fpSim >= defaultFingerprintThreshold {
		sources = append(sources, MatchSourceFingerprint)
	}

	titleSim := 0.0
	hasTitle := in.Title != ""
	if hasTitle {
		titleSim = normalize.PreparedSimilarity(inTitle, rtTitle)
	}

	artist := in.Artist
	if artist == "" {
		artist = albumArtist
	}
	artistSim := 0.0
	hasArtist := artist != ""
	if hasArtist {
		artistSim = normalize.PreparedSimilarity(inArtist, rtArtist)
	}

	durSim := 0.0
	hasDur := in.DurationSec != nil && *in.DurationSec > 0 && rt.DurationMs != nil && *rt.DurationMs > 0
	if hasDur {
		durSim = normalize.DurationSimilarity(*in.DurationSec, float64(*rt.DurationMs)/1000.0)
	}

	// Compute metadata confidence.
	metaWeight := 0.0
	metaScore := 0.0
	if hasTitle {
		metaScore += 0.60 * titleSim
		metaWeight += 0.60
	}
	if hasArtist {
		metaScore += 0.20 * artistSim
		metaWeight += 0.20
	}
	if hasDur {
		metaScore += 0.15 * durSim
		metaWeight += 0.15
	}
	if posMatched {
		metaScore += 0.05
		metaWeight += 0.05
	}

	metaConf := 0.0
	if metaWeight > 0 {
		metaConf = metaScore / metaWeight
	}
	if metaConf >= 0.55 && (hasTitle || hasArtist) {
		sources = append(sources, MatchSourceMetadata)
	}

	// Combine identifier and metadata scores.
	score := metaConf
	if recMBIDMatch {
		if hasTitle && titleSim < 0.3 && hasDur && durSim < 0.3 && fpSim < defaultFingerprintThreshold {
			// Guard against stale/corrupt MBID tag when both title and duration disagree.
			score = math.Max(score, 0.50)
		} else {
			score = math.Max(score, 0.98)
		}
	}
	if isrcMatch {
		if hasTitle && titleSim < 0.3 && fpSim < defaultFingerprintThreshold && (!hasDur || durSim < 0.5) {
			// Guard against mis-tagged ISRC when title and duration disagree.
			score = math.Max(score, 0.50)
		} else {
			score = math.Max(score, 0.94+0.06*metaConf)
		}
	}
	if fpSim >= defaultFingerprintThreshold {
		fpConf := 0.58 + 0.42*fpSim
		if hasTitle || hasArtist {
			fpConf = 0.75*fpConf + 0.25*metaConf
		}
		score = math.Max(score, fpConf)
	}
	if (isMBIDMatch || isUPCMatch) && posMatched && (!hasTitle || titleSim >= 0.45) && (!hasDur || durSim >= 0.4) {
		if isMBIDMatch && !slices.Contains(sources, MatchSourceMBID) {
			sources = append([]MatchSource{MatchSourceMBID}, sources...)
		}
		if isUPCMatch && !slices.Contains(sources, MatchSourceUPC) {
			sources = append([]MatchSource{MatchSourceUPC}, sources...)
		}
		upcConf := 0.85
		if hasDur {
			upcConf = 0.75 + 0.25*durSim
		}
		score = math.Max(score, upcConf)
	}

	return clamp01(score), sources
}

func scoreStandaloneRecording(in TrackInput, rec RecordingRecord, mbidMatch, isrcMatch bool, fpSim float64) (float64, float64, []MatchSource) {
	var sources []MatchSource
	if mbidMatch {
		sources = append(sources, MatchSourceMBID)
	}
	if isrcMatch {
		sources = append(sources, MatchSourceISRC)
	}
	if fpSim >= defaultFingerprintThreshold {
		sources = append(sources, MatchSourceFingerprint)
	}

	metaWeight := 0.0
	metaScore := 0.0
	titleSim := 0.0
	hasTextMeta := false
	if in.Title != "" {
		hasTextMeta = true
		titleSim = normalize.TextSimilarity(in.Title, rec.Title)
		metaScore += 0.50 * titleSim
		metaWeight += 0.50
	}
	if in.Artist != "" {
		hasTextMeta = true
		artistSim := normalize.TextSimilarity(in.Artist, rec.ArtistName)
		metaScore += 0.25 * artistSim
		metaWeight += 0.25
	}
	if in.Album != "" && rec.PrimaryReleaseTitle != "" {
		hasTextMeta = true
		albumSim := normalize.TextSimilarity(in.Album, rec.PrimaryReleaseTitle)
		metaScore += 0.10 * albumSim
		metaWeight += 0.10
	}
	if in.DurationSec != nil && *in.DurationSec > 0 {
		metaWeight += 0.15
		if rec.DurationMs != nil && *rec.DurationMs > 0 {
			durSim := normalize.DurationSimilarity(*in.DurationSec, float64(*rec.DurationMs)/1000.0)
			metaScore += 0.15 * durSim
		} else {
			// Missing duration on candidate is neutral rather than a free 1.0,
			// so studio recordings with matching duration rank ahead of incomplete entries.
			metaScore += 0.15 * 0.5
		}
	}

	metaConf := 0.0
	if metaWeight > 0 {
		metaConf = metaScore / metaWeight
	}
	if hasTextMeta && metaConf >= 0.55 {
		sources = append(sources, MatchSourceMetadata)
	}

	score := metaConf
	if mbidMatch {
		if in.Title != "" && titleSim < 0.3 && fpSim < defaultFingerprintThreshold {
			score = math.Max(score, 0.50)
		} else {
			score = math.Max(score, 0.98)
		}
	}
	if isrcMatch {
		if in.Title != "" && titleSim < 0.3 && fpSim < defaultFingerprintThreshold {
			score = math.Max(score, 0.50)
		} else {
			score = math.Max(score, 0.94+0.06*metaConf)
		}
	}
	if fpSim >= defaultFingerprintThreshold {
		fpConf := 0.58 + 0.42*fpSim
		if hasTextMeta {
			fpConf = 0.75*fpConf + 0.25*metaConf
		}
		score = math.Max(score, fpConf)
	}

	tieBreak := 0.0
	switch strings.ToLower(rec.PrimaryType) {
	case "album":
		tieBreak += 0.015
	case "single", "ep":
		tieBreak += 0.010
	}
	if len(rec.ISRCs) > 0 {
		tieBreak += 0.015
	}
	if rec.DurationMs != nil && *rec.DurationMs > 0 {
		tieBreak += 0.005
	}

	return clamp01(score), clamp01(score) + tieBreak, sources
}

func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func unmatchedAlbumResponse(tracks []TrackInput, confidence float64) AlbumResolveResponse {
	resolved := make([]ResolvedTrack, len(tracks))
	unmatched := make([]int, len(tracks))
	for i, t := range tracks {
		resolved[i] = ResolvedTrack{
			Index:      t.Index,
			Matched:    false,
			Confidence: 0,
		}
		unmatched[i] = t.Index
	}
	return AlbumResolveResponse{
		Matched:          false,
		Confidence:       confidence,
		Tracks:           resolved,
		UnmatchedIndices: unmatched,
	}
}

func chooseReleaseYear(rel ReleaseRecord) *int {
	if rel.Year != nil && *rel.Year > 0 {
		return rel.Year
	}
	if rel.FirstReleaseYear != nil && *rel.FirstReleaseYear > 0 {
		return rel.FirstReleaseYear
	}
	return nil
}

func pickISRC(isrcs []string) string {
	if len(isrcs) == 0 {
		return ""
	}
	cp := slices.Clone(isrcs)
	slices.Sort(cp)
	return cp[0]
}

func pickGenres(primary, secondary, fallback []string) []string {
	for _, list := range [][]string{primary, secondary, fallback} {
		if len(list) > 0 {
			if len(list) > maxGenres {
				return list[:maxGenres]
			}
			return list
		}
	}
	return nil
}

func collectAlbumArtistIDs(rel ReleaseRecord, recByID map[string]RecordingRecord) []string {
	seen := make(map[string]bool)
	var ids []string
	if rel.ArtistMBID != "" {
		seen[rel.ArtistMBID] = true
		ids = append(ids, rel.ArtistMBID)
	}
	for _, t := range rel.Tracks {
		aid := t.ArtistMBID
		if aid == "" {
			aid = recByID[t.RecordingMBID].ArtistMBID
		}
		if aid != "" && !seen[aid] {
			seen[aid] = true
			ids = append(ids, aid)
		}
	}
	return ids
}

func detectAlbumArtist(req AlbumResolveRequest) string {
	if req.Artist != "" {
		return req.Artist
	}
	distinct := make(map[string]string)
	var first string
	for _, tr := range req.Tracks {
		if tr.Artist == "" {
			continue
		}
		if first == "" {
			first = tr.Artist
		}
		norm := normalize.CanonicalArtist(tr.Artist)
		if norm != "" {
			distinct[norm] = tr.Artist
		}
	}
	if len(distinct) >= 3 {
		return "Various Artists"
	}
	return first
}

func selectAnchorFingerprintTracks(tracks []TrackInput, maxCount int) []TrackInput {
	var withFP []TrackInput
	for _, tr := range tracks {
		if strings.TrimSpace(tr.Fingerprint) != "" {
			withFP = append(withFP, tr)
		}
	}
	if len(withFP) <= maxCount || maxCount <= 0 {
		return withFP
	}
	selected := make([]TrackInput, 0, maxCount)
	step := float64(len(withFP)-1) / float64(maxCount-1)
	for i := 0; i < maxCount; i++ {
		idx := int(math.Round(float64(i) * step))
		selected = append(selected, withFP[idx])
	}
	return selected
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func roundScore(v float64) float64 {
	return math.Round(clamp01(v)*10000) / 10000
}
