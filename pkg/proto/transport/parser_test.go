package transport_test

import (
	"bytes"
	"testing"

	"IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"
	"IM2/pkg/proto/util"

	"google.golang.org/protobuf/proto"
)

func TestParseStickerMessage(t *testing.T) {
	for _, typ := range []transport.MessageType{transport.MessageType_CHAT_STICKER, transport.MessageType_GROUP_STICKER} {
		if !util.IsChatMessage(typ) || util.IsPrivateChatMessage(typ) != (typ == transport.MessageType_CHAT_STICKER) {
			t.Fatalf("incorrect chat routing for %s", typ)
		}
		m := &message.StickerMessage{
			Base:   &message.BaseMessage{ClientId: "cid", Target: 2, Ext: map[string]string{"reply": "quoted"}},
			PackId: "nexus-cat", StickerId: "wave", Version: 1, Name: "你好",
		}
		raw, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		base, preview, repack, err := transport.ParseMessage(&transport.WSMessage{Type: typ, Payload: raw})
		if err != nil || preview != "[表情] 你好" || base.GetClientId() != "cid" {
			t.Fatalf("ParseMessage(%s): base=%v preview=%q err=%v", typ, base, preview, err)
		}
		base.FromUserId = 7
		packed, err := repack()
		if err != nil {
			t.Fatal(err)
		}
		var got message.StickerMessage
		m.Base.FromUserId = 7
		if err := proto.Unmarshal(packed.Payload, &got); err != nil || !proto.Equal(m, &got) || packed.Type != typ {
			t.Fatalf("invalid repacked sticker: %v, %v", &got, err)
		}
	}
}

func TestRejectInvalidSticker(t *testing.T) {
	for _, m := range []*message.StickerMessage{
		{},
		{Base: &message.BaseMessage{}, PackId: "../cat", StickerId: "wave", Version: 1, Name: "你好"},
		{Base: &message.BaseMessage{}, PackId: "cat", StickerId: "wave", Name: "你好"},
	} {
		raw, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := transport.ParseMessage(&transport.WSMessage{Type: transport.MessageType_CHAT_STICKER, Payload: raw}); err == nil {
			t.Fatalf("accepted invalid sticker: %v", m)
		}
	}
}

func TestParseForwardMessage(t *testing.T) {
	for _, msgType := range []transport.MessageType{
		transport.MessageType_CHAT_FORWARD,
		transport.MessageType_GROUP_FORWARD,
	} {
		fwd := &message.ForwardMessage{
			Base: &message.BaseMessage{
				ClientId:   "cid-1",
				SessionId:  "sess-1",
				SessionKey: "1_2",
				Target:     2,
			},
			Title:        "聊天记录",
			PreviewLines: []string{"张三: 你好"},
			TotalCount:   1,
			Items: []*message.ForwardItem{
				{
					SenderId:   1,
					SenderName: "张三",
					SendTime:   1700000000000,
					MsgType:    int32(transport.MessageType_CHAT_TEXT),
					Content:    "你好",
				},
			},
		}
		raw, err := proto.Marshal(fwd)
		if err != nil {
			t.Fatalf("marshal failed: %v", err)
		}

		wsMsg := &transport.WSMessage{
			Type:    msgType,
			Payload: raw,
		}
		base, preview, repack, err := transport.ParseMessage(wsMsg)
		if err != nil {
			t.Fatalf("ParseMessage(%v) unexpected err: %v", msgType, err)
		}
		if base == nil || base.ClientId != "cid-1" {
			t.Fatalf("unexpected base: %+v", base)
		}
		if preview != "[聊天记录]" {
			t.Fatalf("unexpected preview: %q", preview)
		}
		if _, err := repack(); err != nil {
			t.Fatalf("repack failed: %v", err)
		}
	}
}

func TestParseForwardMessageRejectsOversizedPayload(t *testing.T) {
	wsMsg := &transport.WSMessage{
		Type:    transport.MessageType_CHAT_FORWARD,
		Payload: bytes.Repeat([]byte("a"), 256*1024+1),
	}
	if _, _, _, err := transport.ParseMessage(wsMsg); err == nil {
		t.Fatal("expected error for oversized forward payload, got nil")
	}
}

func TestIsPrivateChatMessageIncludesForward(t *testing.T) {
	if !util.IsPrivateChatMessage(transport.MessageType_CHAT_FORWARD) {
		t.Fatal("expected CHAT_FORWARD to be private chat message")
	}
	if util.IsPrivateChatMessage(transport.MessageType_GROUP_FORWARD) {
		t.Fatal("expected GROUP_FORWARD not to be private chat message")
	}
	if !util.IsChatMessage(transport.MessageType_CHAT_FORWARD) {
		t.Fatal("expected CHAT_FORWARD to be chat message")
	}
	if !util.IsChatMessage(transport.MessageType_GROUP_FORWARD) {
		t.Fatal("expected GROUP_FORWARD to be chat message")
	}
}
