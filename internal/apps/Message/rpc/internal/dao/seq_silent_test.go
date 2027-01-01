package dao

import "testing"

func TestMergeSilentGroupUpdates(t *testing.T) {
	first := SeqUpdate{SessionID: "a", Seq: 1, LastContent: "旧消息", LastSender: 1}
	visible := SeqUpdate{SessionID: "a", Seq: 2, LastContent: "新消息", LastSender: 2}
	silent := SeqUpdate{SessionID: "a", Seq: 3, UpdateTime: 30, LastSender: 3, KeepPreview: true}
	other := SeqUpdate{SessionID: "b", Seq: 5, LastContent: "其他会话"}
	for _, events := range [][]SeqUpdate{
		{first, visible, silent, other},
		{silent, visible, other, first},
	} {
		got := mergeSeqUpdates(events)
		want := visible
		want.Seq, want.UpdateTime = silent.Seq, silent.UpdateTime
		if got["a"] != want || got["b"] != other {
			t.Fatalf("unexpected summaries %#v", got)
		}
	}
	if got := mergeSeqUpdates([]SeqUpdate{silent})["a"]; got != silent {
		t.Fatalf("silent batch must preserve the stored preview: %#v", got)
	}
	visible.Seq = 4
	if got := mergeSeqUpdates([]SeqUpdate{visible, silent})["a"]; got != visible {
		t.Fatalf("newer visible message was replaced: %#v", got)
	}
}
