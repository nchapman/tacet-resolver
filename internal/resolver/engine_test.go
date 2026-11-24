package resolver

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/nchapman/tacet-resolver/internal/chromaprint"
	"github.com/nchapman/tacet-resolver/internal/fpindex"
	"github.com/nchapman/tacet-resolver/internal/normalize"
)

type fakeStore struct {
	releases     map[string]ReleaseRecord
	recordings   map[string]RecordingRecord
	artistGenres map[string][]string
	fingerprints map[int64]FingerprintRecord
}

func (f *fakeStore) FindReleaseMBIDsByBarcodes(_ context.Context, barcodes []string, _ int) ([]string, error) {
	var out []string
	for id, r := range f.releases {
		if slices.Contains(barcodes, r.Barcode) {
			out = append(out, id)
		}
	}
	return out, nil
}

func (f *fakeStore) FindRecordingMBIDsByISRCs(_ context.Context, isrcs []string) (map[string][]string, error) {
	out := make(map[string][]string)
	for _, r := range f.recordings {
		for _, isrc := range r.ISRCs {
			if slices.Contains(isrcs, isrc) {
				out[isrc] = append(out[isrc], r.MBID)
			}
		}
	}
	return out, nil
}

func (f *fakeStore) FindReleaseMBIDsByRecordings(_ context.Context, recordingMBIDs []string, _, _ int) ([]string, error) {
	var out []string
	for id, rel := range f.releases {
		for _, tr := range rel.Tracks {
			if slices.Contains(recordingMBIDs, tr.RecordingMBID) {
				out = append(out, id)
				break
			}
		}
	}
	return out, nil
}

func (f *fakeStore) SearchReleaseMBIDsByMetadata(_ context.Context, normArtist, normAlbum string, _, _ int) ([]string, error) {
	var out []string
	for id, rel := range f.releases {
		if (normAlbum == "" || normalize.TextSimilarity(normAlbum, rel.Title) >= 0.5) &&
			(normArtist == "" || normalize.TextSimilarity(normArtist, rel.ArtistName) >= 0.5) {
			out = append(out, id)
		}
	}
	return out, nil
}

func (f *fakeStore) GetReleasesWithTracks(_ context.Context, releaseMBIDs []string) ([]ReleaseRecord, error) {
	var out []ReleaseRecord
	for _, id := range releaseMBIDs {
		if r, ok := f.releases[id]; ok {
			out = append(out, r)
		}
	}
	return out, nil
}

func (f *fakeStore) GetRecordingsByMBIDs(_ context.Context, recordingMBIDs []string) ([]RecordingRecord, error) {
	var out []RecordingRecord
	for _, id := range recordingMBIDs {
		if r, ok := f.recordings[id]; ok {
			out = append(out, r)
		}
	}
	return out, nil
}

func (f *fakeStore) SearchRecordingsByMetadata(_ context.Context, normArtist, normTitle string, _, _ int) ([]RecordingRecord, error) {
	var out []RecordingRecord
	for _, rec := range f.recordings {
		if normalize.TextSimilarity(normTitle, rec.Title) >= 0.5 &&
			(normArtist == "" || normalize.TextSimilarity(normArtist, rec.ArtistName) >= 0.5) {
			out = append(out, rec)
		}
	}
	return out, nil
}

func (f *fakeStore) GetArtistGenres(_ context.Context, artistMBIDs []string) (map[string][]string, error) {
	out := make(map[string][]string)
	for _, id := range artistMBIDs {
		if g, ok := f.artistGenres[id]; ok {
			out[id] = g
		}
	}
	return out, nil
}

func (f *fakeStore) GetFingerprintsByIDs(_ context.Context, ids []int64) ([]FingerprintRecord, error) {
	var out []FingerprintRecord
	for _, id := range ids {
		if fp, ok := f.fingerprints[id]; ok {
			out = append(out, fp)
		}
	}
	return out, nil
}

type fakeFPIndex struct {
	hits []fpindex.SearchHit
}

func (f *fakeFPIndex) Search(_ context.Context, _ []uint32, _ int) ([]fpindex.SearchHit, error) {
	return f.hits, nil
}

func ptr[T any](v T) *T { return &v }

func makeTestCatalog() (*fakeStore, string) {
	rng := rand.New(rand.NewPCG(101, 202))
	rawFP := make([]int32, 240)
	for i := range rawFP {
		rawFP[i] = int32(rng.Uint32())
	}
	encodedFP := chromaprint.Encode(1, rawFP)

	const (
		artistID = "a74b1b7f-71a5-4011-9441-d0b5e4122711"
		rgID     = "b1392450-e666-3926-a536-22c65f834433"
		relID    = "d8225777-230a-4784-b201-5650842f8d22"
		rec1ID   = "11111111-1111-1111-1111-111111111111"
		rec2ID   = "22222222-2222-2222-2222-222222222222"
	)

	store := &fakeStore{
		releases: map[string]ReleaseRecord{
			relID: {
				MBID:             relID,
				ReleaseGroupMBID: rgID,
				ArtistMBID:       artistID,
				Title:            "OK Computer",
				ArtistName:       "Radiohead",
				Year:             ptr(1997),
				Barcode:          "724385522925",
				Status:           "Official",
				PrimaryType:      "Album",
				DiscCount:        1,
				TrackCount:       2,
				Genres:           []string{"alternative rock", "art rock"},
				Tracks: []ReleaseTrackRecord{
					{
						ReleaseMBID:   relID,
						DiscNum:       1,
						TrackNum:      1,
						RecordingMBID: rec1ID,
						ArtistMBID:    artistID,
						Title:         "Airbag",
						ArtistName:    "Radiohead",
						DurationMs:    ptr(284000),
						ISRCs:         []string{"GBAYE9701371"},
					},
					{
						ReleaseMBID:   relID,
						DiscNum:       1,
						TrackNum:      2,
						RecordingMBID: rec2ID,
						ArtistMBID:    artistID,
						Title:         "Paranoid Android",
						ArtistName:    "Radiohead",
						DurationMs:    ptr(383000),
						ISRCs:         []string{"GBAYE9701372"},
					},
				},
			},
		},
		recordings: map[string]RecordingRecord{
			rec1ID: {
				MBID:                    rec1ID,
				ArtistMBID:              artistID,
				Title:                   "Airbag",
				ArtistName:              "Radiohead",
				DurationMs:              ptr(284000),
				PrimaryReleaseMBID:      relID,
				PrimaryReleaseGroupMBID: rgID,
				PrimaryReleaseTitle:     "OK Computer",
				PrimaryReleaseYear:      ptr(1997),
				PrimaryType:             "Album",
				ISRCs:                   []string{"GBAYE9701371"},
			},
			rec2ID: {
				MBID:                    rec2ID,
				ArtistMBID:              artistID,
				Title:                   "Paranoid Android",
				ArtistName:              "Radiohead",
				DurationMs:              ptr(383000),
				PrimaryReleaseMBID:      relID,
				PrimaryReleaseGroupMBID: rgID,
				PrimaryReleaseTitle:     "OK Computer",
				PrimaryReleaseYear:      ptr(1997),
				PrimaryType:             "Album",
				ISRCs:                   []string{"GBAYE9701372"},
			},
		},
		artistGenres: map[string][]string{
			artistID: {"alternative rock", "electronic"},
		},
		fingerprints: map[int64]FingerprintRecord{
			99: {
				ID:             99,
				DurationSec:    284,
				Fingerprint:    rawFP,
				RecordingMBIDs: []string{rec1ID},
			},
		},
	}

	return store, encodedFP
}

func TestResolveAlbumMultiSignal(t *testing.T) {
	store, encodedFP := makeTestCatalog()
	engine := NewEngine(store, &fakeFPIndex{hits: []fpindex.SearchHit{{ID: 99, Score: 40}}}, nil)

	resp, err := engine.ResolveAlbum(context.Background(), AlbumResolveRequest{
		Artist: "Radiohead",
		Album:  "OK Computer",
		Year:   ptr(1997),
		UPC:    "0724385522925", // EAN-13 form of 12-digit UPC
		Tracks: []TrackInput{
			{Index: 0, Disc: ptr(1), Track: ptr(1), Title: "Airbag", DurationSec: ptr(284.2), Fingerprint: encodedFP},
			{Index: 1, Disc: ptr(1), Track: ptr(2), Title: "Paranoid Android", DurationSec: ptr(383.0), ISRC: "GBAYE9701372"},
		},
	})
	if err != nil {
		t.Fatalf("ResolveAlbum error: %v", err)
	}
	if !resp.Matched {
		t.Fatalf("expected album match, got matched=false (conf=%f)", resp.Confidence)
	}
	if resp.Confidence < 0.90 {
		t.Fatalf("expected high confidence >=0.90, got %f", resp.Confidence)
	}
	if resp.Album == nil || resp.Album.Title != "OK Computer" {
		t.Fatalf("unexpected resolved album: %+v", resp.Album)
	}
	if len(resp.UnmatchedIndices) != 0 {
		t.Fatalf("expected 0 unmatched tracks, got %v", resp.UnmatchedIndices)
	}
	// When UPC + ISRC + metadata already nail the album at >=0.88 confidence and
	// >=80% track coverage, Stage 1 skips redundant anchor fingerprint RPCs.
	if !slices.Contains(resp.MatchedBy, MatchSourceUPC) || !slices.Contains(resp.MatchedBy, MatchSourceISRC) {
		t.Fatalf("expected upc and isrc in matchedBy, got %v", resp.MatchedBy)
	}
	if len(resp.Tracks) != 2 || resp.Tracks[0].RecordingMBID != "11111111-1111-1111-1111-111111111111" {
		t.Fatalf("unexpected resolved tracks: %+v", resp.Tracks)
	}

	// Without UPC/titles, Stage 2 runs anchor fingerprints and resolves via fingerprint + isrc.
	respFP, err := engine.ResolveAlbum(context.Background(), AlbumResolveRequest{
		Tracks: []TrackInput{
			{Index: 0, DurationSec: ptr(284.2), Fingerprint: encodedFP},
			{Index: 1, DurationSec: ptr(383.0), ISRC: "GBAYE9701372"},
		},
	})
	if err != nil {
		t.Fatalf("ResolveAlbum (FP fallback) error: %v", err)
	}
	if !respFP.Matched || !slices.Contains(respFP.MatchedBy, MatchSourceFingerprint) || !slices.Contains(respFP.MatchedBy, MatchSourceISRC) {
		t.Fatalf("expected fingerprint + isrc match when UPC/titles absent, got matched=%v matchedBy=%v", respFP.Matched, respFP.MatchedBy)
	}
}

func TestResolveAlbumUnmatchedReturnsFalse(t *testing.T) {
	store, _ := makeTestCatalog()
	engine := NewEngine(store, nil, nil)

	resp, err := engine.ResolveAlbum(context.Background(), AlbumResolveRequest{
		Artist: "Completely Unknown Artist",
		Album:  "Nonexistent Album",
		Tracks: []TrackInput{
			{Index: 0, Title: "Mystery Song"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Matched {
		t.Fatalf("expected matched=false")
	}
	if !slices.Equal(resp.UnmatchedIndices, []int{0}) {
		t.Fatalf("expected unmatchedIndices [0], got %v", resp.UnmatchedIndices)
	}
}

func TestResolveTracksBatch(t *testing.T) {
	store, encodedFP := makeTestCatalog()
	engine := NewEngine(store, &fakeFPIndex{hits: []fpindex.SearchHit{{ID: 99, Score: 40}}}, nil)

	resp, err := engine.ResolveTracks(context.Background(), TrackBatchResolveRequest{
		Tracks: []TrackInput{
			{Index: 0, Title: "Airbag", DurationSec: ptr(284.0), Fingerprint: encodedFP},
			{Index: 1, ISRC: "GBAYE9701372"},
			{Index: 2, Artist: "Unknown", Title: "No Match Track"},
		},
	})
	if err != nil {
		t.Fatalf("ResolveTracks error: %v", err)
	}
	if len(resp.Tracks) != 3 {
		t.Fatalf("expected 3 tracks, got %d", len(resp.Tracks))
	}
	if !resp.Tracks[0].Matched || !slices.Contains(resp.Tracks[0].MatchedBy, MatchSourceFingerprint) {
		t.Fatalf("expected track 0 fingerprint match, got %+v", resp.Tracks[0])
	}
	if !resp.Tracks[1].Matched || !slices.Contains(resp.Tracks[1].MatchedBy, MatchSourceISRC) {
		t.Fatalf("expected track 1 ISRC match, got %+v", resp.Tracks[1])
	}
	if resp.Tracks[1].Genres == nil || len(resp.Tracks[1].Genres) == 0 {
		t.Fatalf("expected artist fallback genres on track 1, got %+v", resp.Tracks[1].Genres)
	}
	if resp.Tracks[2].Matched {
		t.Fatalf("expected track 2 unmatched, got %+v", resp.Tracks[2])
	}
}

func TestResolveAlbumCandidateCapPreservesHighPriorityUUID(t *testing.T) {
	store, _ := makeTestCatalog()
	// Add 50 filler releases with lexicographically low UUIDs ("00000000-...")
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("00000000-0000-0000-0000-%012d", i)
		store.releases[id] = ReleaseRecord{
			MBID:       id,
			Title:      "OK Computer",
			ArtistName: "Radiohead",
			TrackCount: 12,
		}
	}
	// Add the true ISRC-matching release with a lexicographically high UUID ("ffffffff-...").
	const targetRel = "ffffffff-ffff-ffff-ffff-ffffffffffff"
	const targetRec = "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
	store.releases[targetRel] = ReleaseRecord{
		MBID:       targetRel,
		Title:      "OK Computer",
		ArtistName: "Radiohead",
		Status:     "Official",
		TrackCount: 1,
		Tracks: []ReleaseTrackRecord{
			{
				ReleaseMBID:   targetRel,
				DiscNum:       1,
				TrackNum:      1,
				RecordingMBID: targetRec,
				Title:         "Airbag",
				ArtistName:    "Radiohead",
				DurationMs:    ptr(284000),
				ISRCs:         []string{"USZZZ9900001"},
			},
		},
	}
	store.recordings[targetRec] = RecordingRecord{
		MBID:  targetRec,
		Title: "Airbag",
		ISRCs: []string{"USZZZ9900001"},
	}

	engine := NewEngine(store, nil, nil)
	resp, err := engine.ResolveAlbum(context.Background(), AlbumResolveRequest{
		Artist: "Radiohead",
		Album:  "OK Computer",
		Tracks: []TrackInput{
			{Index: 0, Disc: ptr(1), Track: ptr(1), Title: "Airbag", ISRC: "USZZZ9900001"},
		},
	})
	if err != nil {
		t.Fatalf("ResolveAlbum error: %v", err)
	}
	if !resp.Matched || resp.Album == nil || resp.Album.ReleaseMBID != targetRel {
		t.Fatalf("expected high-priority ISRC release %s to survive candidate cap, got %+v", targetRel, resp.Album)
	}
}

func TestResolveTracksFingerprintOnlyAndMBIDEnrichment(t *testing.T) {
	store, encodedFP := makeTestCatalog()
	engine := NewEngine(store, &fakeFPIndex{hits: []fpindex.SearchHit{{ID: 99, Score: 40}}}, nil)

	resp, err := engine.ResolveTracks(context.Background(), TrackBatchResolveRequest{
		Tracks: []TrackInput{
			{Index: 0, DurationSec: ptr(284.0), Fingerprint: encodedFP},
			{Index: 1, RecordingMBID: "22222222-2222-2222-2222-222222222222"},
		},
	})
	if err != nil {
		t.Fatalf("ResolveTracks error: %v", err)
	}
	if !slices.Equal(resp.Tracks[0].MatchedBy, []MatchSource{MatchSourceFingerprint}) {
		t.Fatalf("expected fingerprint-only matchedBy [fingerprint], got %v", resp.Tracks[0].MatchedBy)
	}
	if !resp.Tracks[1].Matched || !slices.Equal(resp.Tracks[1].MatchedBy, []MatchSource{MatchSourceMBID}) {
		t.Fatalf("expected MBID-only match [mbid], got %+v", resp.Tracks[1])
	}
}

func TestResolveAlbumZeroTracksNoNaN(t *testing.T) {
	store, _ := makeTestCatalog()
	engine := NewEngine(store, nil, nil)

	resp, err := engine.ResolveAlbum(context.Background(), AlbumResolveRequest{
		Artist: "Radiohead",
		Album:  "OK Computer",
		Tracks: nil,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Matched || resp.Confidence != 0 {
		t.Fatalf("expected unmatched 0 confidence for 0-track request, got %+v", resp)
	}
}

func TestFingerprintConfidenceMonotonicWithMetadata(t *testing.T) {
	rec := RecordingRecord{
		MBID:       "rec-1",
		Title:      "Completely Different Song",
		ArtistName: "Other Band",
	}
	scoreZero, _, _ := scoreStandaloneRecording(TrackInput{Title: "ZZZZZ", Artist: "YYYYY"}, rec, false, false, 0.55)
	scoreSmall, _, _ := scoreStandaloneRecording(TrackInput{Title: "Completely", Artist: "YYYYY"}, rec, false, false, 0.55)
	if scoreZero >= scoreSmall {
		t.Fatalf("expected score with 0 metadata similarity (%f) < score with partial metadata similarity (%f)", scoreZero, scoreSmall)
	}
}
