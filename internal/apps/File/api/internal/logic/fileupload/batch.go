package fileupload

import (
	"context"
	"regexp"

	"IM2/internal/apps/File/api/types"
	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"

	"github.com/zeromicro/go-zero/core/logx"
	"golang.org/x/sync/errgroup"
)

const (
	maxBatchImages    = 64
	maxParallelChecks = 5
)

var chatImageHash = regexp.MustCompile("^[0-9a-f]{32}$")

func (l *GetPostSignatureLogic) GetBatchPostSignature(req *types.GetBatchPostSignatureReq) (*types.GetBatchPostSignatureResp, error) {
	return batchPostSignatures(l.ctx, req, l.GetPostSignature)
}

// 每个对象沿用单图的查重、精确 key 签名和回调。单项失败不影响其余对象。
func batchPostSignatures(ctx context.Context, req *types.GetBatchPostSignatureReq, sign func(*types.GetPostSignatureReq) (*types.GetPostSignatureResp, error)) (*types.GetBatchPostSignatureResp, error) {
	if req.GetFileType() != int32(types.FileType_FileTypeChatImage) || len(req.FileNames) == 0 || len(req.FileNames) > maxBatchImages {
		return nil, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "聊天图片类型或批量数量无效")
	}

	seen := make(map[string]bool, len(req.FileNames))
	resp := &types.GetBatchPostSignatureResp{}
	var group errgroup.Group
	group.SetLimit(maxParallelChecks)
	for _, name := range req.FileNames {
		if seen[name] {
			continue
		}
		seen[name] = true
		item := &types.BatchPostSignatureItem{FileName: name}
		resp.Items = append(resp.Items, item)
		if !chatImageHash.MatchString(name) {
			item.ErrorMessage = "图片哈希无效"
			continue
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			result, err := sign(&types.GetPostSignatureReq{FileType: req.FileType, FileName: name})
			if err != nil {
				logx.WithContext(ctx).Errorf("批量图片签名失败，文件 %s，原因 %v", name, err)
				item.ErrorMessage = "图片查重或签名失败"
				return nil
			}
			item.Result = result
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return resp, nil
}
