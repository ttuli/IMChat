package service

import (
	"errors"
	"reflect"
	"testing"

	"IM2/internal/model"
	"IM2/pkg/proto/message"
	"google.golang.org/protobuf/proto"
)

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
