// Package media defines the OSS object notification shared by File and Llm.
package media

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	Stream          = "MEDIA_ANALYSIS"
	Subject         = "media.analysis."
	Image           = "image"
	Audio           = "audio"
	DuplicateWindow = time.Minute
)

// Task carries only OSS metadata. Credentials, signed URLs and model selection
// never cross the queue. Both callback and instant upload use the same HEAD.
type Task struct {
	Kind     string    `json:"kind" bson:"kind"`
	Bucket   string    `json:"bucket" bson:"bucket"`
	Key      string    `json:"object_key" bson:"object_key"`
	ETag     string    `json:"etag" bson:"etag"`
	Version  string    `json:"version,omitempty" bson:"version"`
	Modified time.Time `json:"modified_at" bson:"modified_at"`
	Size     int64     `json:"size" bson:"size"`
}

func (t Task) MessageID() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("v1|%q|%q|%q|%q|%q", t.Kind, t.Bucket, t.Key, t.Version, t.ETag))))
}

func (t Task) Valid() bool {
	return t.Bucket != "" && t.Key != "" && t.ETag != "" && !t.Modified.IsZero() && Supported(t.Kind, t.Size)
}

// Allow tests and publishers to use just the synchronous PubAck API.
type Publisher interface {
	Publish(string, []byte, ...nats.PubOpt) (*nats.PubAck, error)
}

func (t Task) Publish(ctx context.Context, js Publisher) error {
	body, err := json.Marshal(t)
	if err != nil {
		return err
	}
	_, err = js.Publish(Subject+t.Kind, body, nats.Context(ctx), nats.ExpectStream(Stream), nats.MsgId(t.MessageID()), nats.RetryAttempts(0))
	return err
}

var filename = regexp.MustCompile("^[0-9a-f]{32}$")

// An empty Dir selects the bucket root. It does not permit subdirectories.
func ValidDir(dir string) bool {
	return dir == "" || (strings.HasSuffix(dir, "/") && !strings.HasPrefix(dir, "/") && !strings.Contains(dir, ".."))
}

func ValidKey(dir, key string) bool {
	return ValidDir(dir) && strings.HasPrefix(key, dir) && filename.MatchString(strings.TrimPrefix(key, dir))
}

func Supported(kind string, size int64) bool {
	return size > 0 && (kind == Image && size <= 20<<20 || kind == Audio && size <= 2<<20)
}

func EnsureStream(js nats.JetStreamContext) error {
	_, err := js.AddStream(&nats.StreamConfig{
		Name: Stream, Subjects: []string{Subject + Image, Subject + Audio},
		Storage: nats.FileStorage, Retention: nats.WorkQueuePolicy, Discard: nats.DiscardNew,
		MaxBytes: 128 << 20, MaxAge: 7 * 24 * time.Hour, Duplicates: DuplicateWindow,
	})
	return err
}
