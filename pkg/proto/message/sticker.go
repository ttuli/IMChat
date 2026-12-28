package message

import (
	"errors"
	"regexp"
	"strings"
)

var stickerID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

const (
	CustomStickerMaxSide     = 2048
	CustomStickerMaxBytes    = 4 << 20
	CustomStickerPreviewSide = 160
	CustomStickerPack        = "custom"
)

var customID = regexp.MustCompile("^[0-9a-f]{64}$")

func ValidCustomStickerID(id string) bool {
	return customID.MatchString(id)
}

// 自定义贴纸的对象键完全由内容哈希确定，不接受客户端传来的任意文件地址。
func CustomSticker(id string, width, height uint32) *StickerMessage {
	return &StickerMessage{
		Source: StickerSource_STICKER_SOURCE_CUSTOM, PackId: CustomStickerPack, StickerId: id,
		Version: 1, Name: "自定义表情", Width: width, Height: height,
		FileKey: "stickers/" + id + "/original", ThumbnailKey: "stickers/" + id + "/preview.png",
	}
}

// Validate 在网关和持久化入口校验同一份贴纸载荷。
func (s *StickerMessage) Validate() error {
	if s.GetBase() == nil || !stickerID.MatchString(s.PackId) || !stickerID.MatchString(s.StickerId) ||
		s.Version == 0 || strings.TrimSpace(s.Name) == "" || strings.ContainsAny(s.Name, "\r\n") {
		return errors.New("invalid sticker message")
	}
	switch s.Source {
	case StickerSource_STICKER_SOURCE_BUILTIN:
		if s.FileKey != "" || s.ThumbnailKey != "" || s.Width != 0 || s.Height != 0 {
			return errors.New("unexpected built-in sticker resource")
		}
	case StickerSource_STICKER_SOURCE_CUSTOM:
		canonical := CustomSticker(s.StickerId, s.Width, s.Height)
		if !ValidCustomStickerID(s.StickerId) || s.PackId != canonical.PackId || s.Version != canonical.Version ||
			s.FileKey != canonical.FileKey || s.ThumbnailKey != canonical.ThumbnailKey ||
			s.Width == 0 || s.Width > CustomStickerMaxSide || s.Height == 0 || s.Height > CustomStickerMaxSide {
			return errors.New("invalid custom sticker resource")
		}
	default:
		return errors.New("unsupported sticker source")
	}
	return nil
}

func (s *StickerMessage) Preview() string {
	return "[表情] " + s.Name
}
