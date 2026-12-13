package wordpiece

import (
	"errors"
	"io/fs"
	"slices"
	"strings"
	"testing"
)

func tiny(t *testing.T) *Tokenizer {
	t.Helper()
	vocab := []string{"[PAD]", "[UNK]", "[CLS]", "[SEP]", "hello", "world", "un", "##aff", "##able", ",", "!", "cafe"}
	tok, err := Read(strings.NewReader(strings.Join(vocab, "\n")))
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestEncode(t *testing.T) {
	tok := tiny(t)
	for _, tc := range []struct {
		in     string
		maxLen int
		want   []int64
	}{
		{"Hello, World!", 128, []int64{2, 4, 9, 5, 10, 3}},
		{"unaffable", 128, []int64{2, 6, 7, 8, 3}},
		{"Café", 128, []int64{2, 11, 3}},
		{"  hello\t\nworld ", 128, []int64{2, 4, 5, 3}},
		{"unknownword", 128, []int64{2, 1, 3}},
		{strings.Repeat("hello", 21), 128, []int64{2, 1, 3}},
		{"", 128, []int64{2, 3}},
		{"hello world hello", 3, []int64{2, 4, 3}},
	} {
		if got := tok.Encode(tc.in, tc.maxLen); !slices.Equal(got, tc.want) {
			t.Errorf("Encode(%q, %d) = %v, want %v", tc.in, tc.maxLen, got, tc.want)
		}
	}
}

func TestReadNeedsSpecialTokens(t *testing.T) {
	if _, err := Read(strings.NewReader("[CLS]\n[SEP]\nhello")); err == nil {
		t.Fatal("expected an error for a vocabulary without [UNK]")
	}
}

// TestEncodeMatchesReference compares against IDs from the Hugging Face
// tokenizer for all-MiniLM-L6-v2. It needs the downloaded vocabulary.
func TestEncodeMatchesReference(t *testing.T) {
	tok, err := Load("../../models/vocab.txt")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("models/vocab.txt not found; run go run ./cmd/fetchmodel")
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		in   string
		want []int64
	}{
		{"hello world", []int64{101, 7592, 2088, 102}},
		{"The quick brown fox jumps over the lazy dog.", []int64{101, 1996, 4248, 2829, 4419, 14523, 2058, 1996, 13971, 3899, 1012, 102}},
		{"Café déjà vu, naïve résumé! Ångström", []int64{101, 7668, 2139, 3900, 24728, 1010, 15743, 13746, 999, 17076, 15687, 102}},
		{"don't stop-believing... (really?) $5.99 50%", []int64{101, 2123, 1005, 1056, 2644, 1011, 8929, 1012, 1012, 1012, 1006, 2428, 1029, 1007, 1002, 1019, 1012, 5585, 2753, 1003, 102}},
		{"东京 is 東京都 and こんにちは 한국어", []int64{101, 100, 1755, 2003, 1879, 1755, 1961, 1998, 1655, 30217, 30194, 30188, 30198, 1469, 30006, 30021, 29991, 30014, 30020, 29999, 30008, 102}},
		{"tabs\tand\nnewlines\r\n  spaces nbsp　wide", []int64{101, 21628, 2015, 1998, 2047, 12735, 7258, 1050, 5910, 2361, 2898, 102}},
		{"İstanbul ΑΣ straße ЁЖ", []int64{101, 9960, 1155, 29733, 2358, 27807, 1185, 29743, 102}},
		{strings.Repeat("x", 101), []int64{101, 100, 102}},
		{"“smart quotes” — em-dash … ellipsis «guillemets»", []int64{101, 1523, 6047, 16614, 1524, 1517, 7861, 1011, 11454, 1529, 3449, 15000, 6190, 1077, 26458, 6216, 11368, 2015, 1090, 102}},
		{"é combining ñ", []int64{101, 1041, 11566, 1050, 102}},
		{"a_b@c.com http://x.y/z?q=1&r=2 C++ #tag ~^`|<>=", []int64{101, 1037, 1035, 1038, 1030, 1039, 1012, 4012, 8299, 1024, 1013, 1013, 1060, 1012, 1061, 1013, 1062, 1029, 1053, 1027, 1015, 1004, 1054, 1027, 1016, 1039, 1009, 1009, 1001, 6415, 1066, 1034, 1036, 1064, 1026, 1028, 1027, 102}},
	} {
		if got := tok.Encode(tc.in, 128); !slices.Equal(got, tc.want) {
			t.Errorf("Encode(%q)\n got %v\nwant %v", tc.in, got, tc.want)
		}
	}
}
