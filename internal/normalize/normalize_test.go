package normalize

import (
	"slices"
	"testing"
)

func TestTextNormalization(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"Björk", "bjork"},
		{"Simon & Garfunkel", "simon and garfunkel"},
		{"Don't Stop Believin'", "dont stop believin"},
		{"  OK   Computer!  ", "ok computer"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := Text(tc.in); got != tc.want {
			t.Errorf("Text(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestBarcodeVariants(t *testing.T) {
	got12 := BarcodeVariants("0-12345-67890-5")
	if !slices.Equal(got12, []string{"012345678905", "0012345678905"}) {
		t.Fatalf("unexpected 12-digit variants: %v", got12)
	}

	got13 := BarcodeVariants("0012345678905")
	if !slices.Equal(got13, []string{"0012345678905", "012345678905"}) {
		t.Fatalf("unexpected 13-digit variants: %v", got13)
	}
}

func TestISRC(t *testing.T) {
	if got := ISRC("us-rb4-03-00025"); got != "USRB40300025" {
		t.Fatalf("got %q, want USRB40300025", got)
	}
}

func TestTextSimilarity(t *testing.T) {
	if s := TextSimilarity("The Beatles", "Beatles"); s < 0.95 {
		t.Fatalf("expected high similarity for leading 'The', got %f", s)
	}
	if s := TextSimilarity("Get Lucky (feat. Pharrell Williams)", "Get Lucky"); s < 0.90 {
		t.Fatalf("expected high similarity when stripping feat., got %f", s)
	}
	if s := TextSimilarity("Paranoid Android", "Bohemian Rhapsody"); s > 0.35 {
		t.Fatalf("expected low similarity for unrelated titles, got %f", s)
	}
}

func TestDurationSimilarity(t *testing.T) {
	if s := DurationSimilarity(210.0, 211.5); s != 1.0 {
		t.Fatalf("expected 1.0 within 2s, got %f", s)
	}
	if s := DurationSimilarity(210.0, 240.0); s != 0.0 {
		t.Fatalf("expected 0.0 at >=20s delta, got %f", s)
	}
	if s := DurationSimilarity(210.0, 221.0); s <= 0.4 || s >= 0.6 {
		t.Fatalf("expected ~0.5 at 11s delta, got %f", s)
	}
}

func TestJapaneseDakutenAndNFKCAndVersions(t *testing.T) {
	if Text("ガラス") == Text("カラス") {
		t.Fatalf("expected Japanese dakuten to be preserved: %q == %q", Text("ガラス"), Text("カラス"))
	}
	if got := Text("ＡＢＣ＆Ｄ"); got != "abc and d" {
		t.Fatalf("expected NFKC full-width folding, got %q", got)
	}
	if CanonicalArtist("VA") != "various artists" {
		t.Fatalf("expected VA -> various artists, got %q", CanonicalArtist("VA"))
	}
	if sim := TextSimilarity("Airbag (2017 Remaster)", "Airbag"); sim < 0.95 {
		t.Fatalf("expected benign remaster tag to score high, got %f", sim)
	}
	if !VersionConflict("Airbag", "Airbag (Live)") {
		t.Fatalf("expected studio vs Live to trigger VersionConflict")
	}
	if sim := TextSimilarity("Airbag", "Airbag (Live)"); sim >= 0.85 {
		t.Fatalf("expected Live mismatch to be penalized, got %f", sim)
	}
}

func TestPreparedSimilarityMatchesTextSimilarity(t *testing.T) {
	pairs := [][2]string{
		{"Airbag", "Airbag (Live)"},
		{"Airbag", "Airbag - Acoustic"},
		{"Airbag (2017 Remaster)", "Airbag"},
		{"Paranoid Android [Demo]", "Paranoid Android"},
		{"Creep (Radio Edit)", "Creep (Remix)"},
		{"People Everywhere", "Peopl Everywhere"},
		{"", "Airbag"},
	}
	for _, p := range pairs {
		want := TextSimilarity(p[0], p[1])
		got := PreparedSimilarity(PrepareText(p[0]), PrepareText(p[1]))
		if got != want {
			t.Fatalf("PreparedSimilarity(%q, %q) = %f, want %f", p[0], p[1], got, want)
		}
	}
}
