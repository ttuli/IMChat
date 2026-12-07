package transport_test

import (
	"bytes"
	"testing"

	"IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"
	"IM2/pkg/proto/util"

	"google.golang.org/protobuf/proto"
)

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
