package stickers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/gif"
	"image/png"
	"testing"

	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"google.golang.org/grpc"
)

type fakeRPC struct {
	requests []*user.UpdateStickersRequest
	exists   bool
	err      error
}

func (c *fakeRPC) UpdateStickers(_ context.Context, req *user.UpdateStickersRequest, _ ...grpc.CallOption) (*sticker.StickerLibrary, error) {
	c.requests = append(c.requests, req)
	if c.err != nil {
		return nil, c.err
	}
	return &sticker.StickerLibrary{UploadRequired: !c.exists && req.Format == ""}, nil
}

type fakeStorage struct {
	keys, types []string
	values      [][]byte
	failAt      int
}

func (s *fakeStorage) PutSticker(_ context.Context, key, mime string, value []byte) error {
	s.keys = append(s.keys, key)
	s.types = append(s.types, mime)
	s.values = append(s.values, value)
	if len(s.keys) == s.failAt {
		return errors.New("storage unavailable")
	}
	return nil
}

func pngImage(t *testing.T, w, h int) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewRGBA(image.Rect(0, 0, w, h))); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestSaveAnimatedSticker(t *testing.T) {
	var b bytes.Buffer
	img := image.NewPaletted(image.Rect(0, 0, 3, 5), color.Palette{color.White, color.Black})
	if err := gif.EncodeAll(&b, &gif.GIF{Image: []*image.Paletted{img, img}, Delay: []int{1, 2}}); err != nil {
		t.Fatal(err)
	}
	req := &sticker.StickerUpload{Image: b.Bytes(), Thumbnail: pngImage(t, 3, 5)}
	rpc, store := &fakeRPC{}, &fakeStorage{}
	if _, err := save(context.Background(), 42, rpc, store, req); err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("%x", sha256.Sum256(req.Image))
	if len(rpc.requests) != 2 || len(store.keys) != 2 {
		t.Fatal("missing upload or registration")
	}
	first, reg := rpc.requests[0], rpc.requests[1]
	if first.Format != "" || reg.UserId != 42 || reg.Command.Action != sticker.StickerAction_SAVE || reg.Command.StickerId != id ||
		reg.Width != 3 || reg.Height != 5 || reg.Size != uint32(len(req.Image)) || reg.Format != "gif" {
		t.Fatalf("registration: %v", reg)
	}
	if store.keys[0] != "stickers/"+id+"/original" || store.types[0] != "image/gif" || !bytes.Equal(store.values[0], req.Image) ||
		store.keys[1] != "stickers/"+id+"/preview.png" || store.types[1] != "image/png" {
		t.Fatal("invalid object keys or altered animation")
	}
	if _, err := png.Decode(bytes.NewReader(store.values[1])); err != nil {
		t.Fatal(err)
	}
}

func TestSaveStickerNoCommitOnFailedUpload(t *testing.T) {
	req := &sticker.StickerUpload{Image: pngImage(t, 32, 32), Thumbnail: pngImage(t, 32, 32)}
	for _, tc := range []struct {
		name           string
		rpc            *fakeRPC
		failAt, writes int
		wantErr        bool
	}{
		{"already stored", &fakeRPC{exists: true}, 0, 0, false},
		{"quota exceeded", &fakeRPC{err: errors.New("full")}, 0, 0, true},
		{"failed original", &fakeRPC{}, 1, 1, true},
		{"failed preview", &fakeRPC{}, 2, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStorage{failAt: tc.failAt}
			_, err := save(context.Background(), 1, tc.rpc, store, req)
			if (err != nil) != tc.wantErr || len(store.keys) != tc.writes || len(tc.rpc.requests) != 1 || tc.rpc.requests[0].Format != "" {
				t.Fatalf("writes=%v, requests=%v, err=%v", store.keys, tc.rpc.requests, err)
			}
		})
	}
}

func TestInvalidStickerRejectedBeforeWrite(t *testing.T) {
	valid := pngImage(t, 16, 16)
	for _, req := range []*sticker.StickerUpload{
		{Image: []byte("not an image"), Thumbnail: valid},
		{Image: make([]byte, message.CustomStickerMaxBytes+1), Thumbnail: valid},
		{Image: pngImage(t, message.CustomStickerMaxSide+1, 1), Thumbnail: valid},
		{Image: valid, Thumbnail: pngImage(t, 1, message.CustomStickerPreviewSide+1)},
		{Image: valid, Thumbnail: valid[:len(valid)/2]},
		{Image: valid},
	} {
		rpc, store := &fakeRPC{}, &fakeStorage{}
		if _, err := save(context.Background(), 1, rpc, store, req); err == nil || len(rpc.requests) != 0 || len(store.keys) != 0 {
			t.Fatal("invalid sticker accepted")
		}
	}
}
