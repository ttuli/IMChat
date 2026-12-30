package media

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"IM2/internal/apps/Llm/internal/bailiantest"
	"IM2/internal/apps/Llm/rpc/config"
	"IM2/internal/apps/Llm/rpc/internal/bailian"
	"IM2/pkg/media"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
	"github.com/nats-io/nats.go"
	"github.com/zeromicro/go-zero/core/conf"
)

const object = "https://test-images.oss-cn-hangzhou.aliyuncs.com/chat/0123456789abcdef0123456789abcdef"

func testBucket() bucket {
	return bucket{Bucket: config.Bucket{BucketName: "test-images", Region: "cn-hangzhou", Dir: "chat/"}}
}

func TestPrivateObjectScope(t *testing.T) {
	b := testBucket()
	if key, err := b.objectKey(object); err != nil || key != "chat/0123456789abcdef0123456789abcdef" {
		t.Fatal(key, err)
	}
	for _, bad := range []string{object + "?signature=secret", object + "#bad", strings.Replace(object, "/chat/", "/chat/../", 1), strings.Replace(object, "https://", "https://example.org@", 1), strings.Replace(object, "test-images", "other", 1), strings.Replace(object, "/chat/", "/stickers/", 1), strings.Replace(object, "https://", "http://", 1), object + "/a"} {
		if _, err := b.objectKey(bad); !errors.Is(err, errSkip) {
			t.Fatalf("accepted %v", bad)
		}
	}
	if assetID("image", "test", "object", "v1") == assetID("image", "test", "object", "v2") {
		t.Fatal("model versions must not collide")
	}
}

func TestConfig(t *testing.T) {
	w, err := setup(config.Media{})
	if w != nil || err != nil {
		t.Fatal("default must not start worker")
	}
	var cfg struct {
		Media config.Media `json:",optional"`
	}
	if err = conf.LoadFromYamlBytes([]byte("{}"), &cfg); err != nil {
		t.Fatal(err)
	}
	raw := "Media:\n  Sessions: ['123']\n  NatsURL: nats://localhost:4222\n  MongoURI: mongodb://localhost\n  Endpoint: https://example.org/chat/completions\n  VisionModel: qwen3.5-flash\n  ImageBucket:\n    BucketName: test-images\n    Region: cn-hangzhou\n    Dir: chat/\n"
	if err = conf.LoadFromYamlBytes([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"MEDIA_OSS_ACCESS_KEY_ID", "MEDIA_OSS_ACCESS_KEY_SECRET", "MEDIA_BAILIAN_API_KEY"} {
		t.Setenv(name, "test")
	}
	w, err = setup(cfg.Media)
	if err != nil || !w.allowed["123"] || len(w.buckets) != 1 {
		t.Fatal("bad config", err)
	}
	cfg.Media.ImageBucket.Dir = ""
	w, err = setup(cfg.Media)
	if err != nil {
		t.Fatal("root bucket configuration", err)
	}
	root := w.buckets[media.Image]
	if _, err := root.objectKey(strings.Replace(object, "/chat/", "/", 1)); err != nil {
		t.Fatal("root object missing", err)
	}
	if _, err := root.objectKey(object); !errors.Is(err, errSkip) {
		t.Fatal("root bucket accepted a subdirectory")
	}
	if !w.allows("123") || w.allows("456") {
		t.Fatal("explicit list ignored")
	}
	for _, ids := range [][]string{{"*"}, {"123", " * "}} {
		cfg.Media.Sessions = ids
		w, err = setup(cfg.Media)
		if err != nil || !w.allows("456") || w.allows("") || w.allows(" ") || w.allows("*") {
			t.Fatal("wildcard must allow concrete sessions only", err)
		}
	}
	for _, bad := range []string{" ", "123*", "**"} {
		cfg.Media.Sessions = []string{bad}
		if _, err = setup(cfg.Media); err == nil {
			t.Fatal("accepted invalid session", bad)
		}
	}
}

func testClient(t *testing.T, handler http.Handler) *bailian.Client {
	t.Helper()
	client, err := bailian.New(bailiantest.Endpoint(t, handler))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestVision(t *testing.T) {
	client := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "image_url") || r.Header.Get("Authorization") != "Bearer dummy" {
			t.Error("request")
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"description\":\"票据\",\"ocr_text\":\"12:00\"}"}}]}`)
	}))
	c := cloud{client: client, vision: "qwen3.5-flash"}
	r, err := c.image(context.Background(), object)
	if err != nil || r.OCR != "12:00" || r.Description != "票据" {
		t.Fatal(err, r)
	}
}

func TestVoiceMessage(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	sample, err := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=48000:cl=mono", "-t", "1", "-c:a", "libopus", "-f", "webm", "pipe:1").Output()
	if err != nil {
		t.Fatal(err)
	}
	client := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model    string
			Messages []struct {
				Content []struct {
					Audio struct{ Data string } `json:"input_audio"`
				}
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) != 1 || len(req.Messages[0].Content) != 1 {
			t.Error("missing audio")
			return
		}
		data, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(req.Messages[0].Content[0].Audio.Data, "data:audio/wav;base64,"))
		if err != nil || len(data) < 32000 || string(data[:4]) != "RIFF" || binary.LittleEndian.Uint32(data[24:]) != 16000 || int(binary.LittleEndian.Uint32(data[40:])) != len(data)-44 {
			t.Error("invalid wav")
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"测试转写"}}]}`)
	}))
	c := cloud{client: client, speech: "qwen3-asr-flash"}
	r, err := c.audio(context.Background(), sample)
	if err != nil || r.Transcript != "测试转写" {
		t.Fatal(r, err)
	}
	if _, err = wav(context.Background(), []byte("not audio")); !errors.Is(err, errSkip) {
		t.Fatal(err)
	}
}

func TestImageSigning(t *testing.T) {
	b := testBucket()
	client := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Content []struct {
					Image struct{ URL string } `json:"image_url"`
				}
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		u, err := url.Parse(req.Messages[0].Content[0].Image.URL)
		if err != nil || u.Query().Get("x-oss-signature") == "" || u.Query().Get("x-oss-expires") != "300" || u.Query().Get("x-oss-process") == "" {
			t.Error("invalid signature fields")
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"description\":\"ok\"}"}}]}`)
	}))
	b.client = oss.NewClient(oss.LoadDefaultConfig().WithRegion(b.Region).WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test")))
	key, _ := b.objectKey(object)
	a := asset{bucket: b, key: key, kind: media.Image, version: "v1"}
	_, err := a.recognize(context.Background(), &cloud{client: client})
	if err != nil {
		t.Fatal(err)
	}
}

// Only run against an isolated, disposable JetStream instance.
func TestStream(t *testing.T) {
	endpoint := os.Getenv("MEDIA_TEST_NATS")
	if endpoint == "" {
		t.Skip("set MEDIA_TEST_NATS to isolated server")
	}
	nc, err := nats.Connect(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = media.EnsureStream(js); err != nil {
			t.Fatal(err)
		}
		if _, err = js.AddConsumer(media.Stream, consumerConfig()); err != nil {
			t.Fatal(err)
		}
	}
	sub, err := js.PullSubscribe(media.Subject+"*", consumerConfig().Durable, nats.Bind(media.Stream, consumerConfig().Durable))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		ack, err := js.Publish(media.Subject+media.Image, []byte("test"), nats.MsgId("dedup-test"), nats.ExpectStream(media.Stream))
		if err != nil || ack.Duplicate != (i == 1) {
			t.Fatal(err, ack)
		}
	}
	m, err := sub.Fetch(1, nats.MaxWait(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err = m[0].NakWithDelay(100 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	m, err = sub.Fetch(1, nats.MaxWait(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := m[0].Metadata()
	if err != nil || meta.NumDelivered != 2 {
		t.Fatal(err)
	}
	if err = m[0].AckSync(); err != nil {
		t.Fatal(err)
	}
}
