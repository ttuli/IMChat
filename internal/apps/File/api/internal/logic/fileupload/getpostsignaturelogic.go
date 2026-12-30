package fileupload

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"strings"
	"time"

	"IM2/internal/apps/File/api/svc"
	"IM2/internal/apps/File/api/types"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/sticker"
	"IM2/pkg/proto/transport"
	tokenmanager "IM2/pkg/tokenManager"
	"IM2/pkg/xerr"

	"github.com/zeromicro/go-zero/core/logx"
)

type GetPostSignatureLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// 获取签名
func NewGetPostSignatureLogic(ctx context.Context, svcCtx *svc.ServiceContext) *GetPostSignatureLogic {
	return &GetPostSignatureLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *GetPostSignatureLogic) GetPostSignature(req *types.GetPostSignatureReq) (resp *types.GetPostSignatureResp, err error) {
	// 直传仅允许单个文件名，对象键由服务端派生并绑定到签名。
	if req.FileName == "" || strings.ContainsAny(req.FileName, "/\\") || req.FileName == "." || req.FileName == ".." {
		return nil, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "文件名不合法")
	}
	id := tokenmanager.ExtractIDFromCtx(l.ctx)

	var region, bucketName, dir, callbackUrl, product string
	var IsExits bool
	isSticker := req.FileType == int32(types.FileType_FileTypeSticker)
	filename := req.FileName
	var originalMD5s string
	if isSticker {
		originals, err := sticker.ParseOriginals(req.OriginalMd5S)
		if err != nil {
			return nil, err
		}
		originalMD5s = strings.Join(originals, ",")
	}

	switch req.FileType {
	case int32(types.FileType_FileTypeAvatar), int32(types.FileType_FileTypeGroupAvatar), int32(types.FileType_FileTypeUserBackground):
		region = l.svcCtx.Config.Oss.Avatar.Region
		bucketName = l.svcCtx.Config.Oss.Avatar.BucketName
		dir = l.svcCtx.Config.Oss.Avatar.Dir
		callbackUrl = l.svcCtx.Config.Oss.Avatar.CallbackURL
		product = l.svcCtx.Config.Oss.Avatar.Product

		IsExits, err = l.svcCtx.AvatarOss.IsObjectExist(l.ctx, dir+req.FileName)
	case int32(types.FileType_FileTypeChatImage), int32(types.FileType_FileTypeSticker):
		region = l.svcCtx.Config.Oss.ChatImage.Region
		bucketName = l.svcCtx.Config.Oss.ChatImage.BucketName
		dir = l.svcCtx.Config.Oss.ChatImage.Dir
		callbackUrl = l.svcCtx.Config.Oss.ChatImage.CallbackURL
		product = l.svcCtx.Config.Oss.ChatImage.Product

		if isSticker {
			if !message.ValidCustomStickerID(req.FileName) {
				return nil, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "表情 ID 无效")
			}
			filename = "original"
			dir = strings.TrimSuffix(message.CustomStickerKey(req.FileName), filename)
		}
		IsExits, err = l.svcCtx.Media.Probe(l.ctx, l.svcCtx.ImageOss, types.FileType(req.FileType), dir+filename, false)
		if err == nil && IsExits && isSticker {
			// OSS 写入完成但首次回调未成功时，也能在重试中恢复收藏。
			if err = l.svcCtx.ImageOss.RecoverSticker(l.ctx, l.svcCtx.Stickers, id, req.FileName, originalMD5s); err != nil {
				return nil, err
			}
		}
	case int32(types.FileType_FileTypeChatFile), int32(types.FileType_FileTypeChatAudio):
		region = l.svcCtx.Config.Oss.ChatFile.Region
		bucketName = l.svcCtx.Config.Oss.ChatFile.BucketName
		dir = l.svcCtx.Config.Oss.ChatFile.Dir
		callbackUrl = l.svcCtx.Config.Oss.ChatFile.CallbackURL
		product = l.svcCtx.Config.Oss.ChatFile.Product

		IsExits, err = l.svcCtx.Media.Probe(l.ctx, l.svcCtx.FileOss, types.FileType(req.FileType), dir+req.FileName, false)
	default:
		return nil, xerr.New(transport.ErrorCode_ERR_INVALID_PARAMS, "文件类型不合法")
	}
	if err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "上传文件失败")
	}
	host := fmt.Sprintf("https://%s.oss-%s.aliyuncs.com", bucketName, region)
	if IsExits {
		return &types.GetPostSignatureResp{
			IsExits: IsExits,
			Policy: &types.PolicyToken{
				Host: host,
				Dir:  dir,
			},
		}, nil
	}

	// 从进程级缓存获取 STS 临时凭证（含后台提前刷新与并发去重）
	cred, err := l.svcCtx.StsProvider.GetCredentials(l.ctx)
	if err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "获取签名失败")
	}

	// 先算 callback，再构建 policy，把 callback 作为精确匹配条件写入 conditions，
	// 客户端一旦替换 callback blob 或篡改 callbackBody 中的 id 都会被 OSS 表单校验拒绝
	var callbackParam types.CallbackParam
	callbackParam.CallbackUrl = callbackUrl
	mimeType := "${mimeType}"
	if isSticker {
		// 贴纸登记使用 OSS 识别出的图片格式，避免依赖上传端声明的 Content-Type。
		mimeType = "image/${imageInfo.format}"
	}
	callbackParam.CallbackBody = fmt.Sprintf("file_name=${object}&size=${size}&mime_type=%s&height=${imageInfo.height}&width=${imageInfo.width}&id=%v&file_type=%v", mimeType, id, req.FileType)
	if originalMD5s != "" {
		// 原图索引和用户 ID 一起绑定到签名策略，客户端不能在提交表单时替换。
		callbackParam.CallbackBody += "&original_md5s=" + originalMD5s
	}
	callbackParam.CallbackBodyType = "application/x-www-form-urlencoded"
	callback_str, err := json.Marshal(&callbackParam)
	if err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "获取签名失败")
	}
	callbackBase64 := base64.StdEncoding.EncodeToString(callback_str)

	// 构建policy
	utcTime := time.Now().UTC()
	date := utcTime.Format("20060102")
	expiration := utcTime.Add(1 * time.Hour)
	policyMap := map[string]any{
		"expiration": expiration.Format("2006-01-02T15:04:05.000Z"),
		"conditions": []any{
			map[string]string{"bucket": bucketName},
			map[string]string{"key": dir + filename},
			map[string]string{"x-oss-signature-version": "OSS4-HMAC-SHA256"},
			map[string]string{"x-oss-credential": fmt.Sprintf("%v/%v/%v/%v/aliyun_v4_request", cred.AccessKeyID, date, region, product)},
			map[string]string{"x-oss-date": utcTime.Format("20060102T150405Z")},
			map[string]string{"x-oss-security-token": cred.SecurityToken},
			map[string]string{"callback": callbackBase64},
		},
	}

	if isSticker {
		policyMap["conditions"] = append(policyMap["conditions"].([]any),
			[]any{"content-length-range", 1, message.CustomStickerMaxBytes},
			map[string]string{"x-oss-forbid-overwrite": "true"})
	}
	// 将policy转换为 JSON 格式
	policy, err := json.Marshal(policyMap)
	if err != nil {
		return nil, xerr.Wrap(err, transport.ErrorCode_ERR_INTERNAL_SERVER, "获取签名失败")
	}

	// 构造待签名字符串（StringToSign）
	stringToSign := base64.StdEncoding.EncodeToString([]byte(policy))

	hmacHash := func() hash.Hash { return sha256.New() }
	// 构建signing key
	signingKey := "aliyun_v4" + cred.AccessKeySecret
	h1 := hmac.New(hmacHash, []byte(signingKey))
	io.WriteString(h1, date)
	h1Key := h1.Sum(nil)

	h2 := hmac.New(hmacHash, h1Key)
	io.WriteString(h2, region)
	h2Key := h2.Sum(nil)

	h3 := hmac.New(hmacHash, h2Key)
	io.WriteString(h3, product)
	h3Key := h3.Sum(nil)

	h4 := hmac.New(hmacHash, h3Key)
	io.WriteString(h4, "aliyun_v4_request")
	h4Key := h4.Sum(nil)
	// 生成签名
	h := hmac.New(hmacHash, h4Key)
	io.WriteString(h, stringToSign)
	signature := hex.EncodeToString(h.Sum(nil))
	// 构建返回给前端的表单
	policyToken := &types.PolicyToken{
		Policy:               stringToSign,
		SecurityToken:        cred.SecurityToken,
		XOssSignatureVersion: "OSS4-HMAC-SHA256",
		XOssCredential:       fmt.Sprintf("%v/%v/%v/%v/aliyun_v4_request", cred.AccessKeyID, date, region, product),
		XOssDate:             utcTime.UTC().Format("20060102T150405Z"),
		Signature:            signature,
		Host:                 host,           // 返回 OSS 上传地址
		Dir:                  dir,            // 返回上传目录
		Callback:             callbackBase64, // 返回上传回调参数
	}
	return &types.GetPostSignatureResp{
		Policy:  policyToken,
		IsExits: false,
	}, nil
}
