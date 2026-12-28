package manager

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"strings"

	"IM2/internal/apps/User/rpc/user"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	_ "golang.org/x/image/webp"
)

func (o *OssManager) ReadSticker(ctx context.Context, key string) ([]byte, error) {
	obj, err := o.cli.GetObject(ctx, &oss.GetObjectRequest{Bucket: oss.Ptr(o.cfg.BucketName), Key: oss.Ptr(key)})
	if err != nil {
		return nil, err
	}
	defer obj.Body.Close()
	return io.ReadAll(io.LimitReader(obj.Body, message.CustomStickerMaxBytes+1))
}

type StickerReader interface {
	ReadSticker(context.Context, string) ([]byte, error)
}

// OSS 回调与回调失败后的同文件重试共用登记逻辑。只信任实际对象的内容、格式和尺寸。
func RegisterSticker(ctx context.Context, client user.StickerServiceClient, images StickerReader, uid uint64, key string) error {
	id := strings.TrimSuffix(strings.TrimPrefix(key, "stickers/"), "/original")
	if uid == 0 || !message.ValidCustomStickerID(id) || key != message.CustomStickerKey(id) {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情对象键无效")
	}
	data, err := images.ReadSticker(ctx, key)
	if err != nil {
		return xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "读取表情失败")
	}
	if len(data) == 0 || len(data) > message.CustomStickerMaxBytes {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情大小无效")
	}
	hash := sha256.Sum256(data)
	if hex.EncodeToString(hash[:]) != id {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情内容校验失败")
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width < 1 || cfg.Height < 1 || cfg.Width > message.CustomStickerMaxSide || cfg.Height > message.CustomStickerMaxSide {
		return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情格式或尺寸无效")
	}
	_, err = client.UpdateStickers(ctx, &user.UpdateStickersRequest{
		UserId: uid, Command: &sticker.StickerRequest{Action: sticker.StickerAction_SAVE, StickerId: id},
		Width: uint32(cfg.Width), Height: uint32(cfg.Height), Format: format, Size: uint32(len(data)),
	})
	return err
}
