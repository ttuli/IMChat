package stickers

import (
	"context"
	"strings"
	"testing"

	"IM2/internal/apps/File/api/internal/logic/callback"
	"IM2/internal/apps/File/api/svc"
	"IM2/internal/apps/File/api/types"
	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"google.golang.org/grpc"
)

type fakeRPC struct{ requests []*user.UpdateStickersRequest }

func (f *fakeRPC) UpdateStickers(_ context.Context, req *user.UpdateStickersRequest, _ ...grpc.CallOption) (*sticker.StickerLibrary, error) {
	f.requests = append(f.requests, req)
	return &sticker.StickerLibrary{}, nil
}

func validCallback() *types.CallbackData {
	return &types.CallbackData{
		Id: 42, FileType: int32(types.FileType_FileTypeSticker), FileName: message.CustomStickerKey(strings.Repeat("a", 64)),
		Size: 256, Width: 3, Height: 5, MimeType: "image/GIF",
	}
}

func TestStickerCallbackWithoutOSSClient(t *testing.T) {
	for mime, want := range map[string]string{"image/GIF": "gif", "image/JPG": "jpeg", "image/jpeg": "jpeg", "image/png": "png", "image/WebP": "webp"} {
		rpc := &fakeRPC{}
		// 不配置 ImageOss，正常回调只依赖元数据和 User RPC。
		logic := callback.NewUploadCallbackLogic(context.Background(), &svc.ServiceContext{Stickers: rpc})
		req := validCallback()
		req.MimeType = mime
		if err := logic.UploadCallback(req); err != nil {
			t.Fatal(err)
		}
		if len(rpc.requests) != 1 {
			t.Fatal("expected one save")
		}
		reg := rpc.requests[0]
		if reg.UserId != 42 || reg.Command.Action != sticker.StickerAction_SAVE || reg.Command.StickerId != strings.Repeat("a", 64) ||
			reg.Width != 3 || reg.Height != 5 || reg.Size != 256 || reg.Format != want {
			t.Fatalf("registration for %s: %v", mime, reg)
		}
	}
}

func TestOriginalMD5Callback(t *testing.T) {
	rpc := &fakeRPC{}
	logic := callback.NewUploadCallbackLogic(context.Background(), &svc.ServiceContext{Stickers: rpc})
	req := validCallback()
	req.OriginalMd5S = strings.Repeat("A", 32) + "," + strings.Repeat("b", 32)
	if err := logic.UploadCallback(req); err != nil {
		t.Fatal(err)
	}
	if got := rpc.requests[0].Command.OriginalMd5S; len(got) != 2 || got[0] != strings.Repeat("a", 32) {
		t.Fatalf("unexpected original MD5s: %v", got)
	}
}

func TestRejectInvalidStickerCallback(t *testing.T) {
	rpc := &fakeRPC{}
	logic := callback.NewUploadCallbackLogic(context.Background(), &svc.ServiceContext{Stickers: rpc})
	for _, change := range []func(*types.CallbackData){
		func(r *types.CallbackData) { r.Id = 0 },
		func(r *types.CallbackData) { r.OriginalMd5S = "bad&file_type=1" },
		func(r *types.CallbackData) { r.FileName = "../other" },
		func(r *types.CallbackData) { r.FileName += "/extra" },
		func(r *types.CallbackData) { r.FileName = message.CustomStickerKey("bad") },
		func(r *types.CallbackData) { r.Width = -1 },
		func(r *types.CallbackData) { r.Width = message.CustomStickerMaxSide + 1 },
		func(r *types.CallbackData) { r.Height = 0 },
		func(r *types.CallbackData) { r.Height = message.CustomStickerMaxSide + 1 },
		func(r *types.CallbackData) { r.Size = 0 },
		func(r *types.CallbackData) { r.Size = message.CustomStickerMaxBytes + 1 },
		func(r *types.CallbackData) { r.Size = 1<<32 + 1 },
		func(r *types.CallbackData) { r.MimeType = "image/svg+xml" },
		func(r *types.CallbackData) { r.MimeType = "image/" },
	} {
		req := validCallback()
		change(req)
		if err := logic.UploadCallback(req); err == nil {
			t.Fatalf("accepted %v", req)
		}
	}
	if len(rpc.requests) > 0 {
		t.Fatal("unexpected registration")
	}
}
