// Package normalize provides text, barcode, and ISRC normalization plus
// string and duration similarity scoring for music metadata resolution.
package normalize

import (
	"math"
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/runes"
	"golang.org/x/text/transform"
	"golang.org/x/text/unicode/norm"
)

var (
	featRe = regexp.MustCompile(`(?i)\s*[\(\[]?\s*(?:feat\.?|ft\.?|featuring)\s+[^\)\]]+[\)\]]?`)
)

// Text normalizes an artist, album, or track title for fuzzy lookup and comparison:
// folds Unicode diacritics, lowercases, expands "&" to "and", removes punctuation,
// and collapses whitespace.
func Text(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}

	// Fold accents via NFD decomposition.
	t := transform.Chain(norm.NFD, runes.Remove(runes.In(unicode.Mn)), norm.NFC)
	if folded, _, err := transform.String(t, s); err == nil {
		s = folded
	}

	s = strings.ToLower(s)
	s = strings.ReplaceAll(s, "&", " and ")

	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range s {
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

// StripFeat removes trailing or parenthesized "feat. ..." credits before normalizing.
func StripFeat(s string) string {
	return Text(featRe.ReplaceAllString(s, ""))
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

// TextSimilarity computes a similarity score in [0, 1] between two raw or
// normalized music strings using a blend of normalized Levenshtein similarity
// and token Jaccard similarity.
func TextSimilarity(a, b string) float64 {
	na := Text(a)
	nb := Text(b)
	if na == "" || nb == "" {
		return 0
	}
	if na == nb {
		return 1
	}

	sim := blendSimilarity(na, nb)

	// Also check feat-stripped titles; slight discount if they only match without feat.
	sa := StripFeat(a)
	sb := StripFeat(b)
	if sa != "" && sb != "" && (sa != na || sb != nb) {
		strippedSim := blendSimilarity(sa, sb) * 0.96
		if strippedSim > sim {
			sim = strippedSim
		}
	}

	// Handle leading "the " differences ("Beatles" vs "The Beatles").
	ta := strings.TrimPrefix(na, "the ")
	tb := strings.TrimPrefix(nb, "the ")
	if ta != "" && tb != "" && (ta != na || tb != nb) {
		theSim := blendSimilarity(ta, tb) * 0.98
		if theSim > sim {
			sim = theSim
		}
	}

	return sim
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
	ta := strings.Fields(a)
	tb := strings.Fields(b)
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

// DurationSimilarity scores how closely two track durations (in seconds) match.
// Differences <= 2s score 1.0; decays smoothly to 0.0 around 20s delta.
func DurationSimilarity(aSec, bSec float64) float64 {
	if aSec <= 0 || bSec <= 0 {
		return 0
	}
	diff := math.Abs(aSec - bSec)
	if diff <= 2.0 {
		return 1.0
	}
	if diff >= 20.0 {
		return 0.0
	}
	return 1.0 - (diff-2.0)/18.0
}
