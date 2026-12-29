package dao

import (
	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/sticker"
	"context"
	"strings"
	"testing"

	"IM2/internal/model"
)

func TestRejectBadOriginalsBeforeUpdatingStickers(t *testing.T) {
	m := &UserDAO{}
	for _, cmd := range []*sticker.StickerRequest{
		{Action: sticker.StickerAction_LOOKUP, OriginalMd5S: []string{"invalid"}},
		{Action: sticker.StickerAction_SAVE, StickerId: strings.Repeat("b", 64), OriginalMd5S: []string{"x"}},
		{Action: sticker.StickerAction_REMOVE, StickerId: strings.Repeat("b", 64), OriginalMd5S: []string{strings.Repeat("a", 32)}},
	} {
		if _, err := m.UpdateStickers(context.Background(), &user.UpdateStickersRequest{UserId: 1, Command: cmd}); err == nil {
			t.Fatalf("accepted invalid command %v", cmd)
		}
	}
}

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
