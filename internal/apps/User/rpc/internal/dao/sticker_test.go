package dao

import (
	"testing"

	"IM2/internal/model"
)

func TestMoveBefore(t *testing.T) {
	for _, tc := range []struct {
		from         int
		before, want string
	}{
		{2, "a", "cab"}, {0, "c", "bac"}, {0, "", "bca"}, {1, "c", "abc"}, {2, "", "abc"}, {0, "removed", ""},
	} {
		items, err := moveBefore([]model.Sticker{{ID: "a"}, {ID: "b"}, {ID: "c"}}, tc.from, tc.before)
		if tc.want == "" {
			if err == nil {
				t.Fatal("stale target accepted")
			}
			continue
		}
		var got string
		for _, s := range items {
			got += s.ID
		}
		if err != nil || got != tc.want {
			t.Errorf("moving %d before %q: got %q, want %q, err=%v", tc.from, tc.before, got, tc.want, err)
		}
	}
}
