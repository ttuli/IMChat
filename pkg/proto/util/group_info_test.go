package util

import (
	"testing"

	"IM2/internal/model"
	"IM2/pkg/proto/message"

	"google.golang.org/protobuf/proto"
)

func TestGroupInfoUpdate(t *testing.T) {
	before := model.Group{ID: 12345678, Name: "项目组", Avatar: "a", Notice: "原公告", JoinType: 1}
	for _, tt := range []struct {
		name    string
		edit    func(*model.Group)
		changes *message.GroupInfoChanges
		preview string
	}{
		{"rename", func(g *model.Group) { g.Name = "研发组" }, &message.GroupInfoChanges{Name: true}, "群名已改为「研发组」"},
		{"avatar", func(g *model.Group) { g.Avatar = "b" }, &message.GroupInfoChanges{Avatar: true}, "群头像已更换"},
		{"notice", func(g *model.Group) { g.Notice = "新公告" }, &message.GroupInfoChanges{Notice: true}, "群公告已更新"},
		{"clear", func(g *model.Group) { g.Notice = "" }, &message.GroupInfoChanges{Notice: true}, ""},
		{"verification", func(g *model.Group) { g.JoinType = 2 }, &message.GroupInfoChanges{}, ""},
		{"mixed clear", func(g *model.Group) { g.Notice = ""; g.Name = "新群" }, &message.GroupInfoChanges{Name: true, Notice: true}, "群名已改为「新群」"},
		{"mixed update", func(g *model.Group) { g.Name = "新群"; g.Avatar = "b"; g.Notice = "新公告" }, &message.GroupInfoChanges{Name: true, Avatar: true, Notice: true}, "群名已改为「新群」，群头像已更换，群公告已更新"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			after := before
			tt.edit(&after)
			msg := NewGroupInfoUpdateMsg(42, &before, &after)
			var envelope message.NotifyMessage
			if err := proto.Unmarshal(msg.Payload, &envelope); err != nil {
				t.Fatal(err)
			}
			n := envelope.GetGroupNotify()
			if n.GetOpType() != message.GroupOperationType_GROUP_OP_UPDATE_INFO || n.GetOperatorId() != 42 || !proto.Equal(n.GetInfoChanges(), tt.changes) {
				t.Fatalf("unexpected notification %v", n)
			}
			if n.GroupInfo.Name != after.Name || n.GroupInfo.Notice != after.Notice || n.GroupInfo.Avatar != after.Avatar || int(n.GroupInfo.JoinType) != after.JoinType || msg.Preview != tt.preview {
				t.Fatalf("unexpected snapshot %v, preview %q", n.GroupInfo, msg.Preview)
			}
		})
	}
}
