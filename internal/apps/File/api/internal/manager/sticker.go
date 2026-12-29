package manager

import (
	"context"
	"encoding/json"
	"io"
	"strings"

	"IM2/internal/apps/File/api/types"
	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
)

// RegisterSticker 仅使用已验签的 OSS 回调或 OSS 图片信息。对象键中的 ID 由客户端计算。
func RegisterSticker(ctx context.Context, client user.StickerServiceClient, req *types.CallbackData) error {
	id := strings.TrimSuffix(strings.TrimPrefix(req.FileName, "stickers/"), "/original")
	if req.Id == 0 || !message.ValidCustomStickerID(id) || req.FileName != message.CustomStickerKey(id) {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情对象键无效")
	}
	if req.Size == 0 || req.Size > message.CustomStickerMaxBytes {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情大小无效")
	}
	if req.Width < 1 || req.Height < 1 || req.Width > message.CustomStickerMaxSide || req.Height > message.CustomStickerMaxSide {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情尺寸无效")
	}
	format := strings.ToLower(strings.TrimSpace(req.MimeType))
	switch format {
	case "image/jpg", "image/jpeg":
		format = "jpeg"
	case "image/png", "image/gif", "image/webp":
		format = strings.TrimPrefix(format, "image/")
	default:
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情格式无效")
	}
	originals, err := sticker.ParseOriginals(req.OriginalMd5S)
	if err != nil {
		return err
	}
	_, err = client.UpdateStickers(ctx, &user.UpdateStickersRequest{
		UserId: req.Id, Command: &sticker.StickerRequest{Action: sticker.StickerAction_SAVE, StickerId: id, OriginalMd5S: originals},
		Width: uint32(req.Width), Height: uint32(req.Height), Format: format, Size: uint32(req.Size),
	})
	return err
}

// RecoverSticker 仅用于上传已完成、收藏登记未完成的重试。指定 image/info 使 OSS 只返回图片信息 JSON。
func (o *OssManager) RecoverSticker(ctx context.Context, client user.StickerServiceClient, uid uint64, id, originalMD5s string) error {
	if uid == 0 || !message.ValidCustomStickerID(id) {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情 ID 无效")
	}
	key := message.CustomStickerKey(id)
	obj, err := o.cli.GetObject(ctx, &oss.GetObjectRequest{
		Bucket: oss.Ptr(o.cfg.BucketName), Key: oss.Ptr(key), Process: oss.Ptr("image/info"),
	})
	if err != nil {
		return xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "获取表情元数据失败")
	}
	defer obj.Body.Close()
	return registerStickerInfo(ctx, client, uid, key, originalMD5s, obj.Body)
}

func registerStickerInfo(ctx context.Context, client user.StickerServiceClient, uid uint64, key, originalMD5s string, body io.Reader) error {
	type dimension struct {
		Value int32 `json:"value,string"`
	}
	var info struct {
		FileSize struct {
			Value uint64 `json:"value,string"`
		}
		Format struct {
			Value string `json:"value"`
		}
		ImageWidth, ImageHeight dimension
	}
	if err := json.NewDecoder(io.LimitReader(body, 1<<20)).Decode(&info); err != nil {
		return xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "解析表情元数据失败")
	}
	return RegisterSticker(ctx, client, &types.CallbackData{
		Id: uid, FileName: key, OriginalMd5S: originalMD5s, Size: info.FileSize.Value, MimeType: "image/" + info.Format.Value,
		Width: info.ImageWidth.Value, Height: info.ImageHeight.Value,
	})
}
