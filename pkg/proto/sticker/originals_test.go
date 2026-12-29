package sticker

import (
	"slices"
	"strings"
	"testing"
)

func TestParseOriginals(t *testing.T) {
	a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
	values, err := ParseOriginals(b + "," + strings.ToUpper(a) + "," + a)
	if err != nil || !slices.Equal(values, []string{a, b}) {
		t.Fatalf("normalized %q, err %v", values, err)
	}
	if values, err := ParseOriginals(""); err != nil || len(values) != 0 {
		t.Fatal("legacy client rejected")
	}
	for _, v := range []string{a + ",", "bad", a + "&id=3", strings.Repeat("z", 32), strings.Repeat(a+",", 64) + a} {
		if _, err := ParseOriginals(v); err == nil {
			t.Fatalf("accepted invalid originals %q", v)
		}
	}
}

func TestNormalizeOriginalsBound(t *testing.T) {
	if _, err := NormalizeOriginals(make([]string, 65)); err == nil {
		t.Fatal("unbounded lookup")
	}
}
