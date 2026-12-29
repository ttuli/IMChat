package sticker

import (
	"regexp"
	"slices"
	"strings"

	"IM2/pkg/proto/transport"
	"IM2/pkg/xerr"
)

var validOriginal = regexp.MustCompile("^[0-9a-f]{32}$")

// NormalizeOriginals 固定大小写和写入顺序，限制签名回调参数及批量查询大小。
func NormalizeOriginals(values []string) ([]string, error) {
	if len(values) > 64 {
		return nil, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "原图数量超限")
	}
	out := make([]string, len(values))
	for i, value := range values {
		value = strings.ToLower(value)
		if !validOriginal.MatchString(value) {
			return nil, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "原图 MD5 无效")
		}
		out[i] = value
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// ParseOriginals 解析上传签名与 OSS 回调中的可选字段，兼容未提供原图信息的旧客户端。
func ParseOriginals(value string) ([]string, error) {
	if value == "" {
		return nil, nil
	}
	if len(value) > 64*33-1 {
		return nil, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "原图参数过长")
	}
	return NormalizeOriginals(strings.Split(value, ","))
}
