package stickers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"image"
	"image/color"
	"image/gif"
	"image/png"
	"testing"

	"IM2/internal/apps/File/api/internal/manager"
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

type storedImage []byte

func (data storedImage) ReadSticker(_ context.Context, _ string) ([]byte, error) { return data, nil }
func key(data []byte) string                                                     { return message.CustomStickerKey(fmt.Sprintf("%x", sha256.Sum256(data))) }

func TestRegisterUploadedSticker(t *testing.T) {
	var b bytes.Buffer
	img := image.NewPaletted(image.Rect(0, 0, 3, 5), color.Palette{color.White, color.Black})
	if err := gif.EncodeAll(&b, &gif.GIF{Image: []*image.Paletted{img, img}, Delay: []int{1, 2}}); err != nil {
		t.Fatal(err)
	}
	data := storedImage(b.Bytes())
	rpc := &fakeRPC{}
	if err := manager.RegisterSticker(context.Background(), rpc, data, 42, key(data)); err != nil {
		t.Fatal(err)
	}
	if len(rpc.requests) != 1 {
		t.Fatal("expected one save")
	}
	reg := rpc.requests[0]
	if reg.UserId != 42 || reg.Command.Action != sticker.StickerAction_SAVE || reg.Command.StickerId != fmt.Sprintf("%x", sha256.Sum256(data)) ||
		reg.Width != 3 || reg.Height != 5 || reg.Size != uint32(len(data)) || reg.Format != "gif" {
		t.Fatalf("registration: %v", reg)
	}
}

func TestRejectInvalidUpload(t *testing.T) {
	var large, small bytes.Buffer
	if err := png.Encode(&large, image.NewRGBA(image.Rect(0, 0, message.CustomStickerMaxSide+1, 1))); err != nil {
		t.Fatal(err)
	}
	if err := png.Encode(&small, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	rpc := &fakeRPC{}
	for _, data := range []storedImage{nil, []byte("not image"), large.Bytes(), make([]byte, message.CustomStickerMaxBytes+1)} {
		if err := manager.RegisterSticker(context.Background(), rpc, data, 42, key(data)); err == nil {
			t.Fatal("invalid image accepted")
		}
	}
	for _, bad := range []string{key(large.Bytes()), "../other", key(small.Bytes()) + "/extra"} {
		if err := manager.RegisterSticker(context.Background(), rpc, storedImage(small.Bytes()), 42, bad); err == nil {
			t.Fatal("invalid key accepted")
		}
	}
	if len(rpc.requests) > 0 {
		t.Fatal("unexpected registration")
	}
}
