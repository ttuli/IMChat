package media

import (
	"context"
	"errors"
	"io"
	"net/url"
	"strings"
	"time"

	"IM2/internal/apps/Llm/rpc/config"
	"IM2/pkg/media"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
)

var errSkip = errors.New("unsupported or unavailable media")

type bucket struct {
	config.Bucket
	client *oss.Client
}

func (b bucket) objectKey(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host != b.BucketName+".oss-"+b.Region+".aliyuncs.com" ||
		u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || u.RawPath != "" {
		return "", errSkip
	}
	key := strings.TrimPrefix(u.Path, "/")
	if !media.ValidKey(b.Dir, key) {
		return "", errSkip
	}
	return key, nil
}

type asset struct {
	key, etag, version string
	bucket             bucket
	kind               string
}

func (b bucket) inspect(ctx context.Context, r Record) (asset, error) {
	meta, err := b.client.HeadObject(ctx, &oss.HeadObjectRequest{Bucket: &b.BucketName, Key: &r.Key})
	if err != nil {
		return asset{}, errors.New("oss head failed")
	}
	if meta.ContentLength != r.Size || oss.ToString(meta.ETag) != r.ETag || oss.ToString(meta.VersionId) != r.Version || r.ETag == "" {
		return asset{}, errSkip
	}
	return asset{key: r.Key, etag: r.ETag, version: r.Version, bucket: b, kind: r.Kind}, nil
}

func (a asset) recognize(ctx context.Context, c *cloud) (Result, error) {
	b := a.bucket
	req := &oss.GetObjectRequest{Bucket: &b.BucketName, Key: &a.key}
	if a.version != "" && a.version != "null" {
		req.VersionId = &a.version
	}
	if a.kind == media.Image {
		// Downscale at OSS. Private originals and URL signatures stay out of the queue.
		req.Process = oss.Ptr("image/resize,m_lfit,w_1600,h_1600/format,jpg")
		signed, err := b.client.Presign(ctx, req, oss.PresignExpires(5*time.Minute))
		if err != nil {
			return Result{}, errors.New("oss signing failed")
		}
		r, err := c.image(ctx, signed.URL)
		if err == nil && req.VersionId == nil {
			meta, e := b.client.HeadObject(ctx, &oss.HeadObjectRequest{Bucket: &b.BucketName, Key: &a.key, IfMatch: &a.etag})
			if e != nil || oss.ToString(meta.ETag) != a.etag {
				return Result{}, errors.New("oss object changed")
			}
		}
		return r, err
	}
	req.IfMatch = &a.etag
	res, err := b.client.GetObject(ctx, req)
	if err != nil {
		return Result{}, errors.New("oss audio read failed")
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, (2<<20)+1))
	if err != nil {
		return Result{}, errors.New("oss audio incomplete")
	}
	if len(data) > 2<<20 {
		return Result{}, errSkip
	}
	return c.audio(ctx, data)
}
