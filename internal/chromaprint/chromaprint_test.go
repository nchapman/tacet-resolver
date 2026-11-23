package chromaprint

import (
	"math/rand/v2"
	"slices"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	orig := make([]int32, 240)
	for i := range orig {
		orig[i] = int32(rng.Uint32())
	}

	encoded := Encode(1, orig)
	algo, decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}
	if algo != 1 {
		t.Fatalf("expected algorithm 1, got %d", algo)
	}
	if !slices.Equal(orig, decoded) {
		t.Fatalf("decoded fingerprint does not match original")
	}
}

func TestDecodeInvalidInputs(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"empty", ""},
		{"bad base64", "!!!not-base64!!!"},
		{"short header", "AQI"},
		{"truncated payload", "AQAAAw"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := Decode(tc.input); err == nil {
				t.Fatalf("expected error for %q, got nil", tc.input)
			}
		})
	}
}

func TestExtractQuerySkipsSilenceAndDeduplicates(t *testing.T) {
	fp := make([]int32, 250)
	for i := range fp {
		if i%5 == 0 {
			fp[i] = silenceHash
		} else {
			// Give distinct top 28 bits.
			fp[i] = int32(uint32(i+1) << 4)
		}
	}
	// Introduce a duplicate in the query window.
	fp[90] = fp[89] | 0x3 // differs only in bottom 4 bits -> same masked hash

	q := ExtractQuery(fp)
	if len(q) == 0 || len(q) > queryLength {
		t.Fatalf("unexpected query length: %d", len(q))
	}

	seen := make(map[uint32]bool, len(q))
	for _, h := range q {
		if h&^queryMask != 0 {
			t.Fatalf("hash %#x has unmasked low bits", h)
		}
		if seen[h] {
			t.Fatalf("duplicate hash %#x in query", h)
		}
		seen[h] = true
	}
}

func TestCompareIdenticalShiftedAndUnrelated(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 13))
	base := make([]int32, 300)
	for i := range base {
		base[i] = int32(rng.Uint32())
	}

	// Identical fingerprint should score ~1.0.
	if score := Compare(base, base, DefaultMaxOffset); score < 0.99 {
		t.Fatalf("expected ~1.0 for identical fingerprints, got %f", score)
	}

	// Slightly shifted (5 frames) + 1 bit flip per frame should still score high.
	shifted := make([]int32, len(base)-5)
	for i := range shifted {
		shifted[i] = base[i+5] ^ (1 << (i % 16))
	}
	if score := Compare(base, shifted, DefaultMaxOffset); score < 0.85 {
		t.Fatalf("expected high score for shifted/noisy fingerprint, got %f", score)
	}

	// Unrelated random fingerprint should score near 0.
	other := make([]int32, 300)
	for i := range other {
		other[i] = int32(rng.Uint32())
	}
	if score := Compare(base, other, DefaultMaxOffset); score > 0.2 {
		t.Fatalf("expected low score for unrelated fingerprints, got %f", score)
	}
}

func TestCompareTopBucketAndIndexZero(t *testing.T) {
	// Include matchMask (all 1s in top 14 bits) at index 0 and verify alignment works.
	fp := make([]int32, 40)
	for i := range fp {
		fp[i] = int32(uint32(matchMask-i) << (32 - matchBits))
	}
	if score := Compare(fp, fp, DefaultMaxOffset); score < 0.99 {
		t.Fatalf("expected ~1.0 when top bucket is at index 0, got %f", score)
	}
}

func TestExtractQueryLeadingSilenceInvariance(t *testing.T) {
	clean := make([]int32, 300)
	for i := range clean {
		clean[i] = int32((i + 1) * 2654435761)
	}
	withSilence := make([]int32, 0, 400)
	for i := 0; i < 100; i++ {
		withSilence = append(withSilence, silenceHash)
	}
	withSilence = append(withSilence, clean...)

	q1 := ExtractQuery(clean)
	q2 := ExtractQuery(withSilence)
	if len(q1) != 120 || len(q2) != 120 {
		t.Fatalf("expected 120 query hashes, got %d and %d", len(q1), len(q2))
	}
	for i := range q1 {
		if q1[i] != q2[i] {
			t.Fatalf("leading silence shifted query hash at index %d: %d != %d", i, q1[i], q2[i])
		}
	}
}
