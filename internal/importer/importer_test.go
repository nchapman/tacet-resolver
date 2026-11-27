package importer

import (
	"slices"
	"strings"
	"testing"
)

func TestParseReleaseLine(t *testing.T) {
	const sample = `{
		"id": "d8225777-230a-4784-b201-5650842f8d22",
		"title": "OK Computer",
		"date": "1997-06-16",
		"barcode": "724385522925",
		"status": "Official",
		"artist-credit": [
			{"name": "Radiohead", "joinphrase": "", "artist": {"id": "a74b1b7f-71a5-4011-9441-d0b5e4122711", "name": "Radiohead"}}
		],
		"release-group": {
			"id": "b1392450-e666-3926-a536-22c65f834433",
			"primary-type": "Album",
			"secondary-types": [],
			"first-release-date": "1997-05-21",
			"genres": [{"name": "alternative rock", "count": 42}, {"name": "art rock", "count": 19}]
		},
		"genres": [{"name": "alternative rock", "count": 5}],
		"media": [
			{
				"position": 1,
				"tracks": [
					{
						"position": 1,
						"title": "Airbag",
						"length": 284000,
						"recording": {
							"id": "11111111-1111-1111-1111-111111111111",
							"title": "Airbag",
							"length": 284000,
							"isrcs": ["gb-aye-97-01371"],
							"genres": []
						}
					}
				]
			}
		]
	}`

	pr, err := parseReleaseLine([]byte(sample))
	if err != nil {
		t.Fatalf("parseReleaseLine error: %v", err)
	}
	if pr == nil {
		t.Fatalf("expected non-nil release")
	}
	rel, recs, tracks, isrcs := &pr.rel, pr.recs, pr.tracks, pr.isrcs
	if rel.title != "OK Computer" || rel.normTitle != "ok computer" {
		t.Fatalf("unexpected title: %q / %q", rel.title, rel.normTitle)
	}
	if rel.year == nil || *rel.year != 1997 {
		t.Fatalf("unexpected year: %v", rel.year)
	}
	if rel.barcode != "724385522925" || rel.trackCount != 1 {
		t.Fatalf("unexpected barcode/trackCount: %q / %d", rel.barcode, rel.trackCount)
	}
	if !slices.Equal(rel.genres, []string{"alternative rock", "art rock"}) {
		t.Fatalf("unexpected genres: %v", rel.genres)
	}
	if len(tracks) != 1 || tracks[0].discNum != 1 || tracks[0].trackNum != 1 {
		t.Fatalf("unexpected tracks: %+v", tracks)
	}
	if len(recs) != 1 || !slices.Equal(recs[0].isrcs, []string{"GBAYE9701371"}) {
		t.Fatalf("unexpected recordings: %+v", recs)
	}
	if len(isrcs) != 1 || isrcs[0].isrc != "GBAYE9701371" {
		t.Fatalf("unexpected isrcs: %+v", isrcs)
	}
}

func TestScanJSONLHandlesLargeLines(t *testing.T) {
	big := `{"id":"` + strings.Repeat("a", 128*1024) + `"}` + "\n" + `{"id":"second"}` + "\n"
	var count int
	if err := ScanJSONL(strings.NewReader(big), func(line []byte) error {
		count++
		return nil
	}); err != nil {
		t.Fatalf("ScanJSONL error: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 lines, got %d", count)
	}
}

func TestParseReleaseLinePregapAndInvalidUUID(t *testing.T) {
	// Pregap track has position 0 followed by track 1; they must not collide.
	const pregap = `{
		"id": "d8225777-230a-4784-b201-5650842f8d22",
		"title": "Hidden Track Album",
		"media": [{
			"position": 1,
			"tracks": [
				{"position": 0, "title": "Pregap", "recording": {"id": "11111111-1111-1111-1111-111111111111", "title": "Pregap"}},
				{"position": 1, "title": "Track One", "recording": {"id": "22222222-2222-2222-2222-222222222222", "title": "Track One"}}
			]
		}]
	}`
	pr, err := parseReleaseLine([]byte(pregap))
	if err != nil || pr == nil {
		t.Fatalf("unexpected error: %v", err)
	}
	tracks := pr.tracks
	if len(tracks) != 2 || tracks[0].trackNum != 0 || tracks[1].trackNum != 1 {
		t.Fatalf("expected distinct track numbers [0, 1], got %+v", tracks)
	}

	// Malformed release UUID should be cleanly skipped (nil release, no error).
	const badUUID = `{"id": "not-a-uuid", "title": "Broken"}`
	pr, err = parseReleaseLine([]byte(badUUID))
	if err != nil || pr != nil {
		t.Fatalf("expected nil release for invalid UUID, got pr=%+v err=%v", pr, err)
	}
}
