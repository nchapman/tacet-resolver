// Package normalize provides text, barcode, and ISRC normalization plus
// string and duration similarity scoring for music metadata resolution.
package normalize

import (
	"math"
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

var (
	featParenRe   = regexp.MustCompile(`(?i)\s*[\(\[]\s*(?:feat\.?|ft\.?|featuring)\s+[^\)\]]+[\)\]]`)
	featInlineRe  = regexp.MustCompile(`(?i)\s+(?:feat\.?|ft\.?|featuring)\s+[^(\[\-–—]+`)
	editionRe     = regexp.MustCompile(`(?i)\s*[\(\[]\s*(?:\d{4}\s+)?(?:remaster(?:ed)?|deluxe(?:\s+edition)?|expanded(?:\s+edition)?|special\s+edition|anniversary(?:\s+edition)?|bonus\s+tracks?|explicit|clean|mono|stereo)\s*[\)\]]`)
	versionTagRes = []struct {
		tag string
		re  *regexp.Regexp
	}{
		{"live", regexp.MustCompile(`(?i)(?:[\(\[]\s*live(?:\b[^\)\]]*)?[\)\]]|\s[-–—]\s*live\b)`)},
		{"acoustic", regexp.MustCompile(`(?i)(?:[\(\[]\s*acoustic(?:\b[^\)\]]*)?[\)\]]|\s[-–—]\s*acoustic\b)`)},
		{"instrumental", regexp.MustCompile(`(?i)(?:[\(\[]\s*instrumental(?:\b[^\)\]]*)?[\)\]]|\s[-–—]\s*instrumental\b)`)},
		{"karaoke", regexp.MustCompile(`(?i)(?:[\(\[]\s*karaoke(?:\b[^\)\]]*)?[\)\]]|\s[-–—]\s*karaoke\b)`)},
		{"demo", regexp.MustCompile(`(?i)(?:[\(\[]\s*demo(?:\b[^\)\]]*)?[\)\]]|\s[-–—]\s*demo\b)`)},
		{"remix", regexp.MustCompile(`(?i)(?:[\(\[]\s*[^\)\]]*\bremix\b[^\)\]]*[\)\]]|\s[-–—]\s*[^\(\[]*\bremix\b)`)},
		{"radio edit", regexp.MustCompile(`(?i)(?:[\(\[]\s*radio\s+edit(?:\b[^\)\]]*)?[\)\]]|\s[-–—]\s*radio\s+edit\b)`)},
	}
)

// Text normalizes an artist, album, or track title for fuzzy lookup and comparison:
// applies NFKC width folding, strips Latin diacritics (preserving Japanese
// dakuten/handakuten), lowercases, expands "&" to "and", removes punctuation,
// and collapses whitespace.
func Text(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}

	// Fold full-width characters and compatibility equivalents without breaking
	// composed Japanese dakuten/handakuten.
	s = norm.NFKC.String(s)
	s = strings.ToLower(s)
	s = strings.ReplaceAll(s, "&", " and ")

	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range s {
		if unicode.Is(unicode.Latin, r) && r > 0x7f {
			// Decompose Latin characters only, stripping combining marks (é -> e).
			for _, dr := range norm.NFD.String(string(r)) {
				if !unicode.Is(unicode.Mn, dr) {
					b.WriteRune(dr)
					lastSpace = false
				}
			}
			continue
		}
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
			lastSpace = false
		case r == '\'' || r == '\u2019':
			// Drop apostrophes inside words ("don't" -> "dont").
		default:
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
		}
	}
	return strings.TrimSpace(b.String())
}

// StripFeat removes parenthesized or trailing "feat. ..." credits before normalizing,
// preserving subsequent parenthesized version tags like "(Live)".
func StripFeat(s string) string {
	s = featParenRe.ReplaceAllString(s, "")
	s = featInlineRe.ReplaceAllString(s, "")
	return Text(s)
}

// StripEdition removes benign edition/remaster tags ("(2011 Remaster)", "(Deluxe Edition)")
// before normalizing.
func StripEdition(s string) string {
	return Text(editionRe.ReplaceAllString(s, ""))
}

// CanonicalArtist normalizes an artist name and canonicalizes common Various Artists aliases.
func CanonicalArtist(s string) string {
	n := Text(s)
	switch n {
	case "va", "v a", "various", "various artist", "various artists":
		return "various artists"
	default:
		return n
	}
}

// VersionConflict reports whether a and b carry conflicting version-changing
// tags (e.g. studio vs. Live/Instrumental/Acoustic/Remix/Karaoke/Demo).
func VersionConflict(a, b string) bool {
	ta := detectVersionTag(a)
	tb := detectVersionTag(b)
	return ta != tb
}

func detectVersionTag(s string) string {
	for _, v := range versionTagRes {
		if v.re.MatchString(s) {
			return v.tag
		}
	}
	return ""
}

// ISRC normalizes an ISRC code (uppercase ASCII alphanumerics only).
func ISRC(s string) string {
	var b strings.Builder
	b.Grow(12)
	for _, r := range strings.TrimSpace(s) {
		if (r >= '0' && r <= '9') || (r >= 'A' && r <= 'Z') {
			b.WriteRune(r)
		} else if r >= 'a' && r <= 'z' {
			b.WriteRune(r - 'a' + 'A')
		}
	}
	return b.String()
}

// Barcode strips non-digits from a UPC/EAN/barcode string.
func Barcode(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// BarcodeVariants returns equivalent UPC/EAN representations (e.g., 12-digit
// UPC-A and 13-digit EAN-13 with leading zero) for index lookup.
func BarcodeVariants(s string) []string {
	clean := Barcode(s)
	if clean == "" {
		return nil
	}
	variants := []string{clean}
	switch {
	case len(clean) == 12:
		variants = append(variants, "0"+clean)
	case len(clean) == 13 && strings.HasPrefix(clean, "0"):
		variants = append(variants, clean[1:])
	}
	return variants
}

// PreparedText holds pre-normalized variants and version tags for a string so
// repeated O(N*M) pairwise comparisons (e.g. album track alignment) avoid
// re-running NFKC folding and regexes on every pair.
type PreparedText struct {
	norm      string
	stripFeat string
	stripEd   string
	noThe     string
	version   string
}

// PrepareText precomputes normalized representations of s for fast pairwise
// similarity comparisons.
func PrepareText(s string) PreparedText {
	n := Text(s)
	if n == "" {
		return PreparedText{}
	}
	return PreparedText{
		norm:      n,
		stripFeat: StripFeat(s),
		stripEd:   StripEdition(s),
		noThe:     strings.TrimPrefix(n, "the "),
		version:   detectVersionTag(s),
	}
}

// PreparedSimilarity computes the exact same similarity score in [0, 1] as
// TextSimilarity using precomputed PreparedText values.
func PreparedSimilarity(a, b PreparedText) float64 {
	if a.norm == "" || b.norm == "" {
		return 0
	}
	if a.norm == b.norm {
		return 1
	}

	sim := blendSimilarity(a.norm, b.norm)

	if a.stripFeat != "" && b.stripFeat != "" && (a.stripFeat != a.norm || b.stripFeat != b.norm) {
		strippedSim := blendSimilarity(a.stripFeat, b.stripFeat) * 0.96
		if strippedSim > sim {
			sim = strippedSim
		}
	}

	if a.stripEd != "" && b.stripEd != "" && (a.stripEd != a.norm || b.stripEd != b.norm) {
		edSim := blendSimilarity(a.stripEd, b.stripEd) * 0.98
		if edSim > sim {
			sim = edSim
		}
	}

	if a.noThe != "" && b.noThe != "" && (a.noThe != a.norm || b.noThe != b.norm) {
		theSim := blendSimilarity(a.noThe, b.noThe) * 0.98
		if theSim > sim {
			sim = theSim
		}
	}

	if a.version != b.version {
		sim *= 0.80
	}
	return sim
}

// TextSimilarity computes a similarity score in [0, 1] between two raw or
// normalized music strings using a blend of normalized Levenshtein similarity
// and token Jaccard similarity.
func TextSimilarity(a, b string) float64 {
	return PreparedSimilarity(PrepareText(a), PrepareText(b))
}

func blendSimilarity(a, b string) float64 {
	lev := levenshteinSimilarity(a, b)
	tok := tokenJaccard(a, b)
	return 0.65*lev + 0.35*tok
}

func levenshteinSimilarity(a, b string) float64 {
	ra := []rune(a)
	rb := []rune(b)
	la, lb := len(ra), len(rb)
	maxLen := max(la, lb)
	if maxLen == 0 {
		return 1
	}

	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			curr[j] = min(
				prev[j]+1,
				curr[j-1]+1,
				prev[j-1]+cost,
			)
		}
		prev, curr = curr, prev
	}
	return 1.0 - float64(prev[lb])/float64(maxLen)
}

func tokenJaccard(a, b string) float64 {
	ta := tokenize(a)
	tb := tokenize(b)
	if len(ta) == 0 || len(tb) == 0 {
		return 0
	}
	setA := make(map[string]struct{}, len(ta))
	for _, w := range ta {
		setA[w] = struct{}{}
	}
	setB := make(map[string]struct{}, len(tb))
	for _, w := range tb {
		setB[w] = struct{}{}
	}
	inter := 0
	for w := range setA {
		if _, ok := setB[w]; ok {
			inter++
		}
	}
	union := len(setA) + len(setB) - inter
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}

func tokenize(s string) []string {
	fields := strings.Fields(s)
	if len(fields) == 1 && containsCJK(fields[0]) {
		rs := []rune(fields[0])
		if len(rs) <= 1 {
			return fields
		}
		bigrams := make([]string, 0, len(rs)-1)
		for i := 0; i < len(rs)-1; i++ {
			bigrams = append(bigrams, string(rs[i:i+2]))
		}
		return bigrams
	}
	return fields
}

func containsCJK(s string) bool {
	for _, r := range s {
		if unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul) {
			return true
		}
	}
	return false
}

// DurationSimilarity scores how closely two track durations (in seconds) match.
// Differences <= 2s score 1.0; decays smoothly to 0.0 at max(20s, 8% of shorter track).
func DurationSimilarity(aSec, bSec float64) float64 {
	if aSec <= 0 || bSec <= 0 {
		return 0
	}
	diff := math.Abs(aSec - bSec)
	if diff <= 2.0 {
		return 1.0
	}
	maxDiff := math.Max(20.0, 0.08*math.Min(aSec, bSec))
	if diff >= maxDiff {
		return 0.0
	}
	return 1.0 - (diff-2.0)/(maxDiff-2.0)
}
