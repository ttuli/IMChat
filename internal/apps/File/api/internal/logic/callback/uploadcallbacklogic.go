package callback

import (
	"context"
	"fmt"
	"time"

	"IM2/internal/apps/File/api/internal/manager"
	"IM2/internal/apps/File/api/svc"
	"IM2/internal/apps/File/api/types"
	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"

	"github.com/zeromicro/go-zero/core/logx"
)

type UploadCallbackLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 上传回调
func NewUploadCallbackLogic(ctx context.Context, svcCtx *svc.ServiceContext) *UploadCallbackLogic {
	return &UploadCallbackLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *UploadCallbackLogic) UploadCallback(req *types.CallbackData) error {
	if req.FileName == "" {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "empty filename")
	}
	if req.Id == 0 {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "empty id")
	}

	switch types.FileType(req.FileType) {
	case types.FileType_FileTypeAvatar:
		region := l.svcCtx.Config.Oss.Avatar.Region
		bucketName := l.svcCtx.Config.Oss.Avatar.BucketName
		avatar := fmt.Sprintf("https://%s.oss-%s.aliyuncs.com/%s", bucketName, region, req.FileName)
		_, err := l.svcCtx.UpdateInfo(l.ctx, &user.UpdateInfoReq{
			UserId: req.Id,
			Avatar: avatar,
		})
		if err != nil {
			return err
		}
	case types.FileType_FileTypeGroupAvatar:
		// 群头像由前端调用 PUT /group/update 落库并校验群主/管理员权限，回调不做用户头像更新
	case types.FileType_FileTypeUserBackground:
		// 用户背景图由前端调用 PUT /user/info 落库（兼容秒传 IsExits=true 跳过回调的场景）
	case types.FileType_FileTypeSticker:
		return manager.RegisterSticker(l.ctx, l.svcCtx.Stickers, req)
	case types.FileType_FileTypeChatImage, types.FileType_FileTypeChatAudio:
		client := l.svcCtx.ImageOss
		if types.FileType(req.FileType) == types.FileType_FileTypeChatAudio {
			client = l.svcCtx.FileOss
		}
		// 回调响应影响客户端上传，投递失败只记日志，后续秒传仍会尝试投递。
		ctx, cancel := context.WithTimeout(l.ctx, time.Second)
		defer cancel()
		if _, err := l.svcCtx.Media.Probe(ctx, client, types.FileType(req.FileType), req.FileName, true); err != nil {
			l.Error("file media: callback metadata lookup failed")
		}
	}

	return nil
}
