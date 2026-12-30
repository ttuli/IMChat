package manager

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"IM2/internal/apps/File/api/config"
	"IM2/internal/apps/File/api/types"
	"IM2/pkg/media"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
	"github.com/nats-io/nats.go"
)

func TestMediaConditions(t *testing.T) {
	p, err := StartMedia(config.Media{})
	if err != nil || p != nil {
		t.Fatal("media must be off by default")
	}
	if _, err = p.Probe(context.Background(), nil, types.FileType_FileTypeChatImage, "chat/"+strings.Repeat("a", 32), true); err != nil {
		t.Fatal(err)
	}
	if _, err = StartMedia(config.Media{Enabled: true}); err == nil {
		t.Fatal("missing NATS URL")
	}
	p = &MediaPublisher{}
	for _, typ := range []types.FileType{types.FileType_FileTypeAvatar, types.FileType_FileTypeChatFile, types.FileType_FileTypeSticker, types.FileType_FileTypeGroupAvatar, types.FileType_FileTypeUserBackground} {
		if p.target(typ) != "" {
			t.Fatalf("must not analyze %v", typ)
		}
	}
	if p.target(types.FileType_FileTypeChatAudio) != media.Audio {
		t.Fatal("audio mapping")
	}
	if p.target(types.FileType_FileTypeChatImage) != media.Image {
		t.Fatal("image mapping")
	}
	if media.Supported(media.Audio, 2<<20+1) || media.Supported(media.Image, 20<<20+1) || media.Supported(media.Audio, 0) {
		t.Fatal("size limit")
	}
}

type testJS struct {
	calls    []media.Task
	failures int
}

func (js *testJS) Publish(subject string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error) {
	var task media.Task
	if err := json.Unmarshal(data, &task); err != nil || subject != media.Subject+task.Kind {
		return nil, errors.New("bad task")
	}
	js.calls = append(js.calls, task)
	if len(js.calls) <= js.failures {
		return nil, nats.ErrTimeout
	}
	return &nats.PubAck{Stream: media.Stream}, nil
}
func TestMediaProbe(t *testing.T) {
	ctx := context.Background()
	js := &testJS{}
	p := &MediaPublisher{ready: make(chan struct{}), js: js}
	close(p.ready)
	const key = "chat/0123456789abcdef0123456789abcdef"
	var probes atomic.Int32
	var missing atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probes.Add(1)
		if r.Method != http.MethodHead || !strings.HasSuffix(r.URL.Path, key) {
			t.Errorf("unexpected OSS request %s %s", r.Method, r.URL.Path)
		}
		if missing.Load() {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Last-Modified", time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).Format(http.TimeFormat))
		w.Header().Set("Content-Length", "400")
		w.Header().Set("ETag", `"sample"`)
		w.Header().Set("x-oss-version-id", "stable")
	}))
	defer server.Close()
	cfg := config.OssConfig{BucketName: "bucket", Region: "cn-hangzhou", Dir: "chat/"}
	o := &OssManager{cfg: cfg, cli: oss.NewClient(oss.LoadDefaultConfig().WithEndpoint(server.URL).WithUsePathStyle(true).WithRegion(cfg.Region).WithCredentialsProvider(credentials.NewStaticCredentialsProvider("fake", "fake")))}
	// First upload has no object yet. No job can exist before the callback.
	missing.Store(true)
	if hit, err := p.Probe(ctx, o, types.FileType_FileTypeChatImage, key, false); hit || err != nil || len(js.calls) != 0 {
		t.Fatal("missing image should follow normal upload path", hit, err)
	}
	missing.Store(false)
	probes.Store(0)
	// A verified callback, a duplicate callback, then a fast upload of the same image.
	for i, callback := range []bool{true, true, false} {
		hit, err := p.Probe(ctx, o, types.FileType_FileTypeChatImage, key, callback)
		if !hit || err != nil || int(probes.Load()) != i+1 || len(js.calls) != i+1 {
			t.Fatal("metadata/publication count", err)
		}
		task := js.calls[i]
		if task.Kind != media.Image || task.Key != key || task.Bucket != cfg.BucketName || task.Size != 400 || task.Version != "stable" || task.MessageID() != js.calls[0].MessageID() {
			t.Fatal("unstable metadata")
		}
	}
	if hit, err := p.Probe(ctx, o, types.FileType_FileTypeChatAudio, key, false); !hit || err != nil || len(js.calls) != 4 || js.calls[3].Kind != media.Audio || js.calls[3].MessageID() == js.calls[0].MessageID() {
		t.Fatal("audio fast-upload", err)
	}
	before := probes.Load()
	_, _ = p.Probe(ctx, o, types.FileType_FileTypeChatImage, "private/image", true)
	_, _ = p.Probe(ctx, o, types.FileType_FileTypeChatFile, key, true)
	if before != probes.Load() || len(js.calls) != 4 {
		t.Fatal("invalid callback touched OSS or queue")
	}
	for _, callback := range []bool{true, false} {
		js.calls = nil
		js.failures = 2
		hit, err := p.Probe(ctx, o, types.FileType_FileTypeChatImage, key, callback)
		if !hit || err != nil || len(js.calls) != 2 || js.calls[0].MessageID() != js.calls[1].MessageID() {
			t.Fatal("NATS failure broke upload or retry budget", err)
		}
	}
	js.calls = nil
	js.failures = 1
	if e := p.publish(ctx, media.Task{Kind: media.Audio, Key: key}); e != nil || len(js.calls) != 2 {
		t.Fatal("retry did not recover", e)
	}
}
