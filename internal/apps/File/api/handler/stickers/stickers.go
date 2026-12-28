package stickers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"net/http"
	"time"

	"IM2/internal/apps/File/api/svc"
	"IM2/internal/apps/User/rpc/user"
	"IM2/internal/middleware"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"IM2/pkg/proto/transport"
	"IM2/pkg/resultx"
	tokenmanager "IM2/pkg/tokenManager"
	"IM2/pkg/xerr"

	"github.com/zeromicro/go-zero/rest"
	_ "golang.org/x/image/webp"
)

const previewLimit = 160 << 10

// 原图与预览走独立的受限路由，避免扩大其他请求的限制。
func Register(server *rest.Server, s *svc.ServiceContext) {
	auth := []rest.Middleware{middleware.WithJwtAuth(s.TokenManager)}
	server.AddRoutes(rest.WithMiddlewares(auth,
		rest.Route{Method: http.MethodPost, Path: "/fileupload/stickers", Handler: library(s)}))
	server.AddRoutes(rest.WithMiddlewares(auth,
		rest.Route{Method: http.MethodPost, Path: "/fileupload/stickers/upload", Handler: upload(s)}),
		rest.WithMaxBytes(message.CustomStickerMaxBytes+previewLimit+1024), rest.WithTimeout(30*time.Second))
}

type storage interface {
	PutSticker(context.Context, string, string, []byte) error
}

func library(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var cmd sticker.StickerRequest
		if err := resultx.ParseProto(r, &cmd); err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, invalid("表情请求格式错误"))
			return
		}
		resp, err := s.Stickers.UpdateStickers(ctx, &user.UpdateStickersRequest{UserId: tokenmanager.ExtractIDFromCtx(ctx), Command: &cmd})
		if err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, err)
			return
		}
		resultx.OkProtoCtx(ctx, w, r, resp)
	}
}

func upload(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var req sticker.StickerUpload
		if err := resultx.ParseProto(r, &req); err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, invalid("图片上传请求格式错误"))
			return
		}
		resp, err := save(ctx, tokenmanager.ExtractIDFromCtx(ctx), s.Stickers, s.ImageOss, &req)
		if err != nil {
			resultx.ErrorProtoCtx(ctx, w, r, err)
			return
		}
		resultx.OkProtoCtx(ctx, w, r, resp)
	}
}

func invalid(msg string) error { return xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, msg) }

func save(ctx context.Context, uid uint64, client user.StickerServiceClient, images storage, req *sticker.StickerUpload) (*sticker.StickerLibrary, error) {
	if uid == 0 || len(req.Image) == 0 || len(req.Image) > message.CustomStickerMaxBytes || len(req.Thumbnail) > previewLimit {
		return nil, invalid("图片大小超出限制")
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(req.Image))
	if err != nil || cfg.Width < 1 || cfg.Height < 1 || cfg.Width > message.CustomStickerMaxSide || cfg.Height > message.CustomStickerMaxSide {
		return nil, invalid("请选择有效图片，宽高不能超过 2048 像素")
	}
	switch format {
	case "png", "jpeg", "gif", "webp":
	default:
		return nil, invalid("不支持的图片格式")
	}
	// 客户端提供静态首帧，避免在服务端解码整段动画。先约束尺寸，再解码和重新编码。
	preview, err := png.DecodeConfig(bytes.NewReader(req.Thumbnail))
	if err != nil || preview.Width > message.CustomStickerPreviewSide || preview.Height > message.CustomStickerPreviewSide {
		return nil, invalid("表情预览尺寸无效")
	}
	img, err := png.Decode(bytes.NewReader(req.Thumbnail))
	if err != nil {
		return nil, invalid("表情预览无效")
	}
	var thumb bytes.Buffer
	if err = png.Encode(&thumb, img); err != nil {
		return nil, invalid("生成表情预览失败")
	}

	hash := sha256.Sum256(req.Image)
	id := hex.EncodeToString(hash[:])
	command := &sticker.StickerRequest{Action: sticker.StickerAction_SAVE, StickerId: id}
	// 再次确认容量和已存在的资源，防止重复请求绕过客户端的检查。
	current, err := client.UpdateStickers(ctx, &user.UpdateStickersRequest{UserId: uid, Command: command})
	if err != nil || !current.UploadRequired {
		return current, err
	}
	asset := message.CustomSticker(id, uint32(cfg.Width), uint32(cfg.Height))
	if err = images.PutSticker(ctx, asset.FileKey, "image/"+format, req.Image); err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "保存表情失败")
	}
	if err = images.PutSticker(ctx, asset.ThumbnailKey, "image/png", thumb.Bytes()); err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "保存表情预览失败")
	}
	return client.UpdateStickers(ctx, &user.UpdateStickersRequest{UserId: uid, Command: command,
		Format: format, Size: uint32(len(req.Image)), Width: asset.Width, Height: asset.Height})
}
