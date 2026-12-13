// Package wordpiece implements BERT's uncased WordPiece tokenizer: the text is
// cleaned, lowercased, stripped of accents and split on whitespace and
// punctuation, then each word is split into the longest pieces found in the
// vocabulary.
package wordpiece

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

// maxWordLen is the longest word that is split into pieces. Longer words
// become a single unknown token, as in the reference implementation.
const maxWordLen = 100

// Tokenizer turns text into token IDs. It is safe for concurrent use.
type Tokenizer struct {
	vocab         map[string]int64
	cls, sep, unk int64
}

// Load reads a vocabulary file with one token per line; the line number is
// the token ID.
func Load(path string) (*Tokenizer, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Read(f)
}

// Read is Load for an already open vocabulary.
func Read(r io.Reader) (*Tokenizer, error) {
	t := &Tokenizer{vocab: map[string]int64{}}
	sc := bufio.NewScanner(r)
	for n := int64(0); sc.Scan(); n++ {
		t.vocab[sc.Text()] = n
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	for _, s := range []struct {
		tok string
		id  *int64
	}{{"[CLS]", &t.cls}, {"[SEP]", &t.sep}, {"[UNK]", &t.unk}} {
		id, ok := t.vocab[s.tok]
		if !ok {
			return nil, fmt.Errorf("vocabulary has no %s token", s.tok)
		}
		*s.id = id
	}
	return t, nil
}

// Encode returns the token IDs for s, starting with [CLS] and ending with
// [SEP], cut to at most maxLen IDs.
func (t *Tokenizer) Encode(s string, maxLen int) []int64 {
	ids := []int64{t.cls}
	for _, w := range words(s) {
		ids = append(ids, t.pieces([]rune(w))...)
	}
	if len(ids) > maxLen-1 {
		ids = ids[:maxLen-1]
	}
	return append(ids, t.sep)
}

func isPunct(r rune) bool {
	return r >= 33 && r <= 47 || r >= 58 && r <= 64 || r >= 91 && r <= 96 || r >= 123 && r <= 126 || unicode.IsPunct(r)
}

func isCJK(r rune) bool {
	return r >= 0x4E00 && r <= 0x9FFF || r >= 0x3400 && r <= 0x4DBF || r >= 0x20000 && r <= 0x2A6DF ||
		r >= 0x2A700 && r <= 0x2B81F || r >= 0x2B820 && r <= 0x2CEAF || r >= 0xF900 && r <= 0xFAFF || r >= 0x2F800 && r <= 0x2FA1F
}

// words cleans s and splits it into lowercase words and punctuation.
func words(s string) []string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case unicode.IsSpace(r):
			b.WriteByte(' ')
		case r == 0 || r == 0xFFFD || unicode.Is(unicode.C, r):
			// control and format characters are dropped
		case isCJK(r):
			b.WriteString(" " + string(r) + " ")
		default:
			b.WriteRune(r)
		}
	}
	var out strings.Builder
	for _, r := range norm.NFD.String(b.String()) {
		if unicode.Is(unicode.Mn, r) {
			continue // accent marks
		}
		if isPunct(r) {
			out.WriteString(" " + string(r) + " ")
		} else {
			out.WriteRune(r)
		}
	}
	return strings.Fields(strings.ToLower(out.String()))
}

// pieces splits one word greedily into the longest vocabulary entries,
// marking pieces after the first with "##". A word that can't be split
// becomes [UNK].
func (t *Tokenizer) pieces(w []rune) []int64 {
	if len(w) > maxWordLen {
		return []int64{t.unk}
	}
	var out []int64
	for start := 0; start < len(w); {
		end, id, ok := len(w), int64(0), false
		for ; end > start; end-- {
			p := string(w[start:end])
			if start > 0 {
				p = "##" + p
			}
			if id, ok = t.vocab[p]; ok {
				break
			}
		}
		if !ok {
			return []int64{t.unk}
		}
		out = append(out, id)
		start = end
	}
	return out
}
