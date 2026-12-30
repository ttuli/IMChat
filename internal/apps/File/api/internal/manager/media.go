package manager

import (
	"context"
	"errors"
	"time"

	"IM2/internal/apps/File/api/config"
	"IM2/internal/apps/File/api/types"
	"IM2/pkg/media"
	natsutil "IM2/pkg/nats"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/zeromicro/go-zero/core/logx"
)

type MediaPublisher struct {
	js     media.Publisher
	ready  chan struct{}
	cancel context.CancelFunc
	done   chan struct{}
}

func StartMedia(c config.Media) (*MediaPublisher, error) {
	if !c.Enabled {
		return nil, nil
	}
	if c.NatsURL == "" {
		return nil, errors.New("file media: configure NatsURL")
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &MediaPublisher{ready: make(chan struct{}), cancel: cancel, done: make(chan struct{})}
	go p.run(ctx, c.NatsURL)
	return p, nil
}

// Initial connection failures must not prevent the file service from starting.
// Once connected, the shared NATS client reconnects automatically.
func (p *MediaPublisher) run(ctx context.Context, url string) {
	defer close(p.done)
	for ctx.Err() == nil {
		nc, err := natsutil.NewClient(url)
		if err == nil {
			js := nc.JetStream()
			if media.EnsureStream(js) == nil {
				p.js = js
				close(p.ready)
				<-ctx.Done()
				nc.Close()
				return
			}
			nc.Close()
		}
		logx.Error("file media: JetStream unavailable, reconnecting")
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (p *MediaPublisher) Close() error {
	if p != nil {
		p.cancel()
		<-p.done
	}
	return nil
}

// Wait for a PubAck within a bounded request budget. A lost acknowledgement
// is safe to retry because both attempts carry the same Nats-Msg-Id.
func (p *MediaPublisher) publish(ctx context.Context, t media.Task) error {
	budget, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	select {
	case <-p.ready:
	case <-budget.Done():
		return budget.Err()
	}
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			select {
			case <-budget.Done():
				return budget.Err()
			case <-time.After(25 * time.Millisecond):
			}
		}
		send, stop := context.WithTimeout(budget, 175*time.Millisecond)
		err = t.Publish(send, p.js)
		stop()
		if err == nil {
			return nil
		}
	}
	return err
}

func (p *MediaPublisher) target(t types.FileType) string {
	if p != nil {
		switch t {
		case types.FileType_FileTypeChatImage:
			return media.Image
		case types.FileType_FileTypeChatAudio:
			return media.Audio
		}
	}
	return ""
}

// Probe reuses the metadata HEAD already needed for fast upload. A verified
// callback uses the same lookup so delayed callbacks see the current version.
func (p *MediaPublisher) Probe(ctx context.Context, o *OssManager, t types.FileType, key string, callback bool) (bool, error) {
	kind := p.target(t)
	if kind == "" || !media.ValidKey(o.cfg.Dir, key) {
		if callback {
			return false, nil
		}
		return o.IsObjectExist(ctx, key)
	}
	meta, err := o.cli.GetObjectMeta(ctx, &oss.GetObjectMetaRequest{Bucket: &o.cfg.BucketName, Key: &key})
	if err != nil {
		var se *oss.ServiceError
		if errors.As(err, &se) && (se.Code == "NoSuchKey" || se.StatusCode == 404 && se.Code == "BadErrorResponse") {
			return false, nil
		}
		return false, err
	}
	if !media.Supported(kind, meta.ContentLength) {
		return true, nil
	}
	task := media.Task{Kind: kind, Bucket: o.cfg.BucketName, Key: key, ETag: oss.ToString(meta.ETag), Version: oss.ToString(meta.VersionId), Size: meta.ContentLength}
	if meta.LastModified != nil {
		task.Modified = meta.LastModified.UTC()
	}
	if !task.Valid() {
		logx.Error("file media: missing object metadata")
		return true, nil
	}
	if err := p.publish(ctx, task); err != nil {
		logx.Errorf("file media: %s publication unconfirmed after limited retries, retry on next fast upload", kind)
	}
	return true, nil
}
