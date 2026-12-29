package fileupload

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"IM2/internal/apps/File/api/types"
)

func TestBatchPostSignatures(t *testing.T) {
	hit, miss, fail := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	req := &types.GetBatchPostSignatureReq{
		FileType:  int32(types.FileType_FileTypeChatImage),
		FileNames: []string{hit, fail, "invalid", hit, miss},
	}
	var calls atomic.Int32
	resp, err := batchPostSignatures(context.Background(), req, func(r *types.GetPostSignatureReq) (*types.GetPostSignatureResp, error) {
		calls.Add(1)
		if r.FileType != req.FileType {
			t.Errorf("unexpected type %d", r.FileType)
		}
		if r.FileName == fail {
			return nil, errors.New("private details")
		}
		return &types.GetPostSignatureResp{IsExits: r.FileName == hit, Policy: &types.PolicyToken{Dir: "image/", Signature: r.FileName}}, nil
	})
	if err != nil || calls.Load() != 3 || len(resp.Items) != 4 {
		t.Fatalf("response %v, error %v, calls %d", resp, err, calls.Load())
	}
	items := resp.Items
	if !items[0].Result.GetIsExits() || items[3].Result.GetIsExits() || items[3].Result.GetPolicy().GetSignature() != miss {
		t.Fatalf("missing hit or upload policy: %v", items)
	}
	for i, name := range []string{fail, "invalid"} {
		item := items[i+1]
		if item.FileName != name || item.Result != nil || item.ErrorMessage == "" || strings.Contains(item.ErrorMessage, "private details") {
			t.Fatalf("bad error item %v", item)
		}
	}
}

func TestBatchPostSignaturesRejectsInvalidRequests(t *testing.T) {
	for _, req := range []*types.GetBatchPostSignatureReq{
		{FileType: int32(types.FileType_FileTypeChatImage)},
		{FileType: int32(types.FileType_FileTypeChatImage), FileNames: make([]string, maxBatchImages+1)},
		{FileType: int32(types.FileType_FileTypeSticker), FileNames: []string{strings.Repeat("a", 64)}},
	} {
		if _, err := batchPostSignatures(context.Background(), req, nil); err == nil {
			t.Errorf("invalid request accepted: %v", req)
		}
	}
}

func TestBatchPostSignaturesLimitsConcurrency(t *testing.T) {
	req := &types.GetBatchPostSignatureReq{FileType: int32(types.FileType_FileTypeChatImage)}
	for i := range maxBatchImages {
		req.FileNames = append(req.FileNames, fmt.Sprintf("%032x", i))
	}
	var running atomic.Int32
	_, err := batchPostSignatures(context.Background(), req, func(r *types.GetPostSignatureReq) (*types.GetPostSignatureResp, error) {
		if running.Add(1) > maxParallelChecks {
			t.Error("exceeded concurrency limit")
		}
		defer running.Add(-1)
		time.Sleep(time.Millisecond)
		return &types.GetPostSignatureResp{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
