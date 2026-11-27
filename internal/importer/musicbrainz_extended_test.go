package importer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestClassifyCreditRole(t *testing.T) {
	cases := []struct {
		role string
		want string
	}{
		{"producer", "production"},
		{"Arranger", "production"},
		{"composer", "composition"},
		{"lyricist", "composition"},
		{"instrument", "performance"},
		{"vocal", "performance"},
		{"mix", "engineering"},
		{"mastering", "engineering"},
		{"art direction", "visual_admin"},
		{"liner notes", "visual_admin"},
		{"booking", ""},
		{"unknown-role", ""},
	}
	for _, tc := range cases {
		if got := classifyCreditRole(tc.role); got != tc.want {
			t.Errorf("classifyCreditRole(%q) = %q, want %q", tc.role, got, tc.want)
		}
	}
}

func TestExtractFilteredTags(t *testing.T) {
	genres := extractGenreCounts([]mbGenre{
		{Name: "Alternative Rock", Count: 12},
		{Name: "Electronic", Count: 5},
		{Name: "ZeroCount", Count: 0},
	}, 10)
	if genres["alternative rock"] != 12 || genres["electronic"] != 5 || len(genres) != 2 {
		t.Fatalf("unexpected genres: %v", genres)
	}

	tags := extractFilteredTags([]mbGenre{
		{Name: "alternative rock", Count: 12}, // duplicate of genre -> dropped
		{Name: "seen live", Count: 99},        // noisy -> dropped
		{Name: "2007", Count: 5},              // numeric -> dropped
		{Name: "my-favorites", Count: 3},      // personal -> dropped
		{Name: "melancholic", Count: 8},       // kept!
		{Name: "oxford", Count: 4},            // kept!
		{Name: "a", Count: 2},                 // too short -> dropped
	}, genres, 10)
	if len(tags) != 2 || tags["melancholic"] != 8 || tags["oxford"] != 4 {
		t.Fatalf("unexpected filtered tags: %v", tags)
	}
}

func TestExtractArtistExtended_DirectionalityAndLinks(t *testing.T) {
	raw := `{
		"id": "a74b1b7f-71a5-4011-9441-d0b5e4122711",
		"name": "Radiohead",
		"type": "Group",
		"country": "GB",
		"area": {"name": "United Kingdom"},
		"begin-area": {"name": "Abingdon-on-Thames"},
		"life-span": {"begin": "1985", "end": null, "ended": false},
		"disambiguation": "English rock band",
		"genres": [{"name": "art rock", "count": 20}],
		"tags": [{"name": "oxford", "count": 10}, {"name": "seen live", "count": 50}],
		"relations": [
			{
				"type": "member of band",
				"target-type": "artist",
				"direction": "backward",
				"attributes": ["lead vocals"],
				"artist": {"id": "8ed2e0b3-aa4c-4e13-bec3-dc7393ed4d6b", "name": "Thom Yorke"}
			},
			{
				"type": "collaboration",
				"target-type": "artist",
				"direction": "forward",
				"begin": "2001",
				"artist": {"id": "11111111-1111-4111-8111-111111111111", "name": "Other Band"}
			},
			{
				"type": "wikidata",
				"target-type": "url",
				"url": {"resource": "https://www.wikidata.org/wiki/Q44190"}
			},
			{
				"type": "purchase for download",
				"target-type": "url",
				"url": {"resource": "https://radiohead.bandcamp.com/"}
			}
		]
	}`

	var doc mbArtistDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	detail, rels := extractArtistExtended(doc)
	if detail.artistType != "Group" || detail.areaName != "United Kingdom" || detail.beginAreaName != "Abingdon-on-Thames" {
		t.Fatalf("unexpected detail: %+v", detail)
	}
	if detail.beginYear == nil || *detail.beginYear != 1985 || detail.ended {
		t.Fatalf("unexpected lifespan: begin=%v ended=%v", detail.beginYear, detail.ended)
	}
	// Only the forward artist relation must be kept (backward is skipped to prevent reversed duplicates).
	if len(rels) != 1 || rels[0].relationType != "collaboration" || rels[0].dstArtistMBID != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("unexpected artist relations: %+v", rels)
	}
	var links map[string]string
	if err := json.Unmarshal(detail.linksJSON, &links); err != nil {
		t.Fatalf("links json: %v", err)
	}
	if links["wikidata"] != "https://www.wikidata.org/wiki/Q44190" || links["bandcamp"] != "https://radiohead.bandcamp.com/" {
		t.Fatalf("unexpected links: %v", links)
	}
}

func TestExtractReleaseExtended_ExcludesNoLabel(t *testing.T) {
	rgID := "b1392450-e666-3926-a536-22c65f834433"
	raw := `{
		"id": "22222222-2222-4222-8222-222222222222",
		"title": "OK Computer",
		"date": "1997-06-16",
		"country": "GB",
		"media": [{"position": 1, "format": "CD"}, {"position": 2, "format": "CD"}, {"position": 3, "format": "12\" Vinyl"}],
		"label-info": [
			{"catalog-number": "NODATA 02", "label": {"id": "df7d1c7f-ef95-425f-8eef-445b3d7bcbd9", "name": "Parlophone"}},
			{"catalog-number": "", "label": {"id": "157afde4-4bf5-4039-8ad2-5a15acc85176", "name": "[no label]"}}
		],
		"relations": [
			{"type": "discogs", "target-type": "url", "url": {"resource": "https://www.discogs.com/release/123"}},
			{"type": "wikidata", "target-type": "url", "url": {"resource": "https://www.wikidata.org/wiki/Q1"}}
		]
	}`
	var doc mbReleaseDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	detail, labels, _, _, _ := extractReleaseExtended(doc, &rgID)
	if len(detail.formats) != 2 || detail.formats[0] != "CD" || detail.formats[1] != "12\" Vinyl" {
		t.Fatalf("unexpected formats: %v", detail.formats)
	}
	if len(labels) != 1 || labels[0].labelName != "Parlophone" || labels[0].catalogNumber != "NODATA 02" {
		t.Fatalf("expected [no label] excluded, got: %+v", labels)
	}
	var links map[string]string
	_ = json.Unmarshal(detail.linksJSON, &links)
	if links["discogs"] == "" || links["wikidata"] != "" {
		t.Fatalf("release links should keep discogs and skip wikidata, got: %v", links)
	}
}

func TestExtractRecordingExtended_WorksSamplesPlacesAndCredits(t *testing.T) {
	raw := `{
		"id": "33333333-3333-4333-8333-333333333333",
		"title": "Paranoid Android",
		"artist-credit": [
			{"name": "Radiohead", "joinphrase": " feat. ", "artist": {"id": "a74b1b7f-71a5-4011-9441-d0b5e4122711", "name": "Radiohead"}},
			{"name": "Guest", "joinphrase": "", "artist": {"id": "44444444-4444-4444-8444-444444444444", "name": "Guest"}}
		],
		"genres": [{"name": "art rock", "count": 5}],
		"relations": [
			{
				"type": "producer",
				"target-type": "artist",
				"artist": {"id": "55555555-5555-4555-8555-555555555555", "name": "Nigel Godrich"}
			},
			{
				"type": "performance",
				"target-type": "work",
				"attributes": ["cover", "live"],
				"work": {"id": "66666666-6666-4666-8666-666666666666"}
			},
			{
				"type": "samples material",
				"target-type": "recording",
				"direction": "forward",
				"recording": {"id": "77777777-7777-4777-8777-777777777777"}
			},
			{
				"type": "samples material",
				"target-type": "recording",
				"direction": "backward",
				"recording": {"id": "88888888-8888-4888-8888-888888888888"}
			},
			{
				"type": "recorded at",
				"target-type": "place",
				"begin": "1996-09",
				"place": {"id": "99999999-9999-4999-8999-999999999999", "name": "St Catherine's Court", "type": "Studio", "area": {"name": "Bath"}}
			}
		]
	}`
	var doc mbRecordingDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	ea, creds, works, recRels, places, recTag := extractRecordingExtended(doc)
	if len(ea) != 2 || ea[0].joinPhrase != " feat. " || ea[1].position != 1 {
		t.Fatalf("unexpected entity_artists: %+v", ea)
	}
	if len(creds) != 1 || creds[0].roleGroup != "production" || creds[0].artistName != "Nigel Godrich" {
		t.Fatalf("unexpected credits: %+v", creds)
	}
	if len(works) != 1 || !works[0].isCover || !works[0].isLive || works[0].isInstrumental {
		t.Fatalf("unexpected recording_works: %+v", works)
	}
	if len(recRels) != 1 || recRels[0].dstRecordingMBID != "77777777-7777-4777-8777-777777777777" {
		t.Fatalf("expected forward-only recording_relations, got: %+v", recRels)
	}
	if len(places) != 1 || places[0].placeName != "St Catherine's Court" || places[0].areaName != "Bath" || *places[0].beginYear != 1996 {
		t.Fatalf("unexpected places: %+v", places)
	}
	if recTag == nil {
		t.Fatalf("expected sparse recording_tags row")
	}
}

func TestParseReleaseLine_ExtractsEmbeddedTrackRecordingExtended(t *testing.T) {
	raw := `{
		"id": "22222222-2222-4222-8222-222222222222",
		"title": "OK Computer",
		"media": [{
			"position": 1,
			"format": "CD",
			"tracks": [{
				"position": 2,
				"title": "Paranoid Android",
				"recording": {
					"id": "33333333-3333-4333-8333-333333333333",
					"title": "Paranoid Android",
					"tags": [{"name": "progressive", "count": 4}],
					"relations": [
						{
							"type": "producer",
							"target-type": "artist",
							"artist": {"id": "55555555-5555-4555-8555-555555555555", "name": "Nigel Godrich"}
						},
						{
							"type": "performance",
							"target-type": "work",
							"attributes": ["live"],
							"work": {"id": "66666666-6666-4666-8666-666666666666"}
						},
						{
							"type": "samples material",
							"target-type": "recording",
							"direction": "forward",
							"recording": {"id": "77777777-7777-4777-8777-777777777777"}
						}
					]
				}
			}]
		}]
	}`
	pr, err := parseReleaseLine([]byte(raw))
	if err != nil || pr == nil {
		t.Fatalf("parseReleaseLine failed: pr=%+v err=%v", pr, err)
	}
	if len(pr.credits) != 1 || pr.credits[0].entityType != "recording" || pr.credits[0].artistName != "Nigel Godrich" {
		t.Fatalf("expected embedded track recording credit, got %+v", pr.credits)
	}
	if len(pr.recWorks) != 1 || !pr.recWorks[0].isLive || pr.recWorks[0].workMBID != "66666666-6666-4666-8666-666666666666" {
		t.Fatalf("expected embedded track recording_works, got %+v", pr.recWorks)
	}
	if len(pr.recRels) != 1 || pr.recRels[0].dstRecordingMBID != "77777777-7777-4777-8777-777777777777" {
		t.Fatalf("expected embedded track recording_relations, got %+v", pr.recRels)
	}
	if len(pr.recTags) != 1 || pr.recTags[0].recordingMBID != "33333333-3333-4333-8333-333333333333" {
		t.Fatalf("expected embedded track recording_tags, got %+v", pr.recTags)
	}
}

func TestExtractCuratedLinks_StreamingServices(t *testing.T) {
	rels := []mbRelation{
		{Type: "streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://open.qobuz.com/album/0094638016854"}},
		{Type: "streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://listen.tidal.com/album/12345"}},
		{Type: "streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://music.apple.com/us/album/ok-computer/1097861387"}},
		{Type: "free streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://open.spotify.com/album/6dVIqQ8qmQ5GBnJ9shOYGE"}},
		{Type: "free streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://www.deezer.com/album/302127"}},
		{Type: "free streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://music.youtube.com/playlist?list=OLAK5uy_abc"}},
		{Type: "streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://music.amazon.co.uk/albums/B0012345"}},
		{Type: "soundcloud", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://soundcloud.com/radiohead"}},
		{Type: "streaming", TargetType: "url", URL: &struct {
			Resource string `json:"resource"`
		}{Resource: "https://evilqobuz.com/album/fake"}},
	}

	got := extractCuratedLinks(rels, true)
	for _, wantKey := range []string{"qobuz", "tidal", "apple_music", "spotify", "deezer", "youtube_music", "amazon_music", "soundcloud"} {
		if got[wantKey] == "" {
			t.Errorf("missing expected streaming link %q in %v", wantKey, got)
		}
	}
	if len(got) != 8 {
		t.Errorf("expected 8 streaming links (excluding spoofed host), got %d: %v", len(got), got)
	}
}

func TestDownloadDumpWithRetry_ResumesViaRange(t *testing.T) {
	const payload = "0123456789abcdefghij"
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		rng := r.Header.Get("Range")
		if attempts == 1 {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			// Deliberately write only the first 10 bytes to simulate a mid-stream drop.
			_, _ = w.Write([]byte(payload[:10]))
			return
		}
		if !strings.HasPrefix(rng, "bytes=") {
			t.Errorf("expected Range header on retry, got %q", rng)
		}
		offsetStr := strings.TrimSuffix(strings.TrimPrefix(rng, "bytes="), "-")
		off, err := strconv.Atoi(offsetStr)
		if err != nil || off != 10 {
			t.Fatalf("unexpected range offset %q (%v)", offsetStr, err)
		}
		rest := payload[off:]
		w.Header().Set("Content-Length", strconv.Itoa(len(rest)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte(rest))
	}))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "release.tar.xz")
	n, err := downloadDumpWithRetry(context.Background(), srv.Client(), srv.URL, dest)
	if err != nil {
		t.Fatalf("downloadDumpWithRetry failed: %v", err)
	}
	if n != int64(len(payload)) {
		t.Fatalf("expected %d bytes, got %d", len(payload), n)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(got) != payload {
		t.Fatalf("got %q, want %q", string(got), payload)
	}
	if attempts != 2 {
		t.Fatalf("expected 2 attempts (initial + Range resume), got %d", attempts)
	}
}
