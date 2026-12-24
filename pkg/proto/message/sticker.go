package message

import (
	"errors"
	"regexp"
	"strings"
)

var stickerID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

// Validate 在网关和持久化入口校验同一份贴纸载荷。资源由客户端清单解析。
func (s *StickerMessage) Validate() error {
	if s.GetBase() == nil || !stickerID.MatchString(s.PackId) || !stickerID.MatchString(s.StickerId) ||
		s.Version == 0 || strings.TrimSpace(s.Name) == "" || strings.ContainsAny(s.Name, "\r\n") {
		return errors.New("invalid sticker message")
	}
	return nil
}

func (s *StickerMessage) Preview() string {
	return "[表情] " + s.Name
}
