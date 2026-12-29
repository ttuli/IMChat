package manager

import (
	"context"
	"strings"
	"testing"

	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"google.golang.org/grpc"
)

type stickerRecorder struct{ saved *user.UpdateStickersRequest }

func (r *stickerRecorder) UpdateStickers(_ context.Context, req *user.UpdateStickersRequest, _ ...grpc.CallOption) (*sticker.StickerLibrary, error) {
	r.saved = req
	return &sticker.StickerLibrary{}, nil
}

func TestStickerRecoveryFromImageInfo(t *testing.T) {
	id := strings.Repeat("f", 64)
	body := `{"FileSize":{"value":"21839"},"ImageHeight":{"value":"75"},"ImageWidth":{"value":"100"},"Format":{"value":"WEBP"}}`
	rpc := &stickerRecorder{}
	if err := registerStickerInfo(context.Background(), rpc, 7, message.CustomStickerKey(id), strings.Repeat("b", 32), strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	got := rpc.saved
	if got == nil || got.Command.StickerId != id || len(got.Command.OriginalMd5S) != 1 || got.Command.OriginalMd5S[0] != strings.Repeat("b", 32) || got.UserId != 7 || got.Format != "webp" || got.Width != 100 || got.Height != 75 || got.Size != 21839 {
		t.Fatalf("wrong recovered metadata: %v", got)
	}
	for _, bad := range []string{"invalid", "{}", strings.Replace(body, "21839", "99999999", 1), strings.Replace(body, "WEBP", "SVG", 1)} {
		rpc.saved = nil
		if err := registerStickerInfo(context.Background(), rpc, 7, message.CustomStickerKey(id), strings.Repeat("b", 32), strings.NewReader(bad)); err == nil || rpc.saved != nil {
			t.Errorf("invalid metadata accepted: %s", bad)
		}
	}
}
