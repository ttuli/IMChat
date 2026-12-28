package service

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"IM2/internal/model"
	"IM2/pkg/proto/message"
	"google.golang.org/protobuf/proto"
)

func TestCustomStickerHistory(t *testing.T) {
	id := strings.Repeat("fe", 32)
	s := message.CustomSticker(id, 73, 112)
	s.Base = &message.BaseMessage{Ext: map[string]string{"reply": "quoted"}}
	dbMsg := &model.Message{Extra: make(map[string]any)}
	raw, err := proto.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	ext, err := applyStickerPayload(dbMsg, raw)
	want := map[string]any{"2": "自定义表情", "10": uint32(73), "11": uint32(112), "60": "custom", "61": id, "62": uint32(1),
		"63": int32(1), "64": s.FileKey, "65": s.ThumbnailKey}
	if err != nil || !reflect.DeepEqual(dbMsg.Extra, want) || dbMsg.Content != "[表情] 自定义表情" || ext["reply"] != "quoted" {
		t.Fatalf("unexpected custom sticker history: %+v ext=%v err=%v", dbMsg, ext, err)
	}
	for _, change := range []func(*message.StickerMessage){
		func(s *message.StickerMessage) { s.Source = message.StickerSource_STICKER_SOURCE_STORE },
		func(s *message.StickerMessage) { s.Source = message.StickerSource_STICKER_SOURCE_BUILTIN },
		func(s *message.StickerMessage) { s.Width = message.CustomStickerMaxSide + 1 },
		func(s *message.StickerMessage) { s.Height = 0 },
		func(s *message.StickerMessage) { s.StickerId = "wrong" },
		func(s *message.StickerMessage) { s.FileKey = "https://invalid.example/test" },
		func(s *message.StickerMessage) { s.ThumbnailKey = "../other" },
	} {
		bad := proto.Clone(s).(*message.StickerMessage)
		change(bad)
		raw, err = proto.Marshal(bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = applyStickerPayload(dbMsg, raw); !errors.Is(err, ErrPoison) {
			t.Fatalf("accepted malformed sticker %v", bad)
		}
	}
}

func TestStickerHistoryMetadata(t *testing.T) {
	dbMsg := &model.Message{Extra: make(map[string]any)}
	raw, err := proto.Marshal(&message.StickerMessage{
		Base:   &message.BaseMessage{Ext: map[string]string{"reply": "quoted"}},
		PackId: "nexus-cat", StickerId: "wave", Version: 1, Name: "你好",
	})
	if err != nil {
		t.Fatal(err)
	}
	ext, err := applyStickerPayload(dbMsg, raw)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"2": "你好", "60": "nexus-cat", "61": "wave", "62": uint32(1)}
	if !reflect.DeepEqual(dbMsg.Extra, want) || dbMsg.Content != "[表情] 你好" || ext["reply"] != "quoted" {
		t.Fatalf("unexpected sticker history: %+v ext=%v", dbMsg, ext)
	}
	for _, raw := range [][]byte{nil, {0xff}} {
		if _, err := applyStickerPayload(dbMsg, raw); !errors.Is(err, ErrPoison) {
			t.Fatalf("want ErrPoison, got %v", err)
		}
	}
}
