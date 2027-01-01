package llmlogic

import (
	"IM2/internal/apps/Llm/rpc/internal/media"
	"IM2/internal/apps/Llm/rpc/llm"
	"IM2/internal/apps/Llm/rpc/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"testing"
)

func TestNoticeMedia(t *testing.T) {
	turns := []*llm.ForwardTurn{{Speaker: "A", MediaMsgId: "image", Text: "ignore"}, {Speaker: "B", MediaMsgId: "audio"}}
	rows := map[string]svc.MediaEntry{
		"image": {Status: media.Completed, Result: media.Result{Description: "海报", OCR: "三楼"}},
		"audio": {Status: media.Completed, Result: media.Result{Transcript: "九点开始"}},
	}
	got, err := noticeContent(turns, rows)
	if err != nil || got[0].Text != "[图片] 海报 三楼" || got[1].Text != "[语音] 九点开始" || got[0].MediaMsgId != "" || got[1].MediaMsgId != "" {
		t.Fatal(got, err)
	}
	delete(rows, "image")
	if _, err = noticeContent(turns, rows); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("missing image not reported")
	}
}
