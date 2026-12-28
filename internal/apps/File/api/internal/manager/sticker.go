package manager

import (
	"bytes"
	"context"
	"errors"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
)

// PutSticker 按内容寻址。并发上传或失败重试时保留先写入的对象。
func (o *OssManager) PutSticker(ctx context.Context, key, mime string, data []byte) error {
	_, err := o.cli.PutObject(ctx, &oss.PutObjectRequest{
		Bucket: oss.Ptr(o.cfg.BucketName), Key: oss.Ptr(key),
		ContentType: oss.Ptr(mime), Body: bytes.NewReader(data), ForbidOverwrite: oss.Ptr("true"),
	})
	var se *oss.ServiceError
	if errors.As(err, &se) && se.Code == "FileAlreadyExists" {
		return nil
	}
	return err
}
