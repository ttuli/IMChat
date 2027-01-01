package media

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"IM2/pkg/media"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
	"github.com/nats-io/nats.go"
)

func TestBackfillEligibility(t *testing.T) {
	now := time.Now()
	for _, status := range []string{Completed, Pending, Waiting, Processing, Skipped} {
		if (Record{Status: status}).canRequeue(now) {
			t.Fatalf("unexpected backfill for %s", status)
		}
	}
	r := Record{Status: Failed, Updated: now}
	if r.canRequeue(now.Add(retryDelay-time.Second)) || !r.canRequeue(now.Add(retryDelay)) {
		t.Fatal("failed recognition must observe the existing cooldown")
	}
	if !(Record{Status: Unlinked}).canRequeue(now) {
		t.Fatal("formerly unlinked object now has a valid message")
	}
}

func TestBackfillQueue(t *testing.T) {
	w := Worker{backfills: make(chan backfillJob, 1)}
	a := backfillJob{media.Image, "a"}
	b := backfillJob{media.Audio, "b"}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.enqueueBackfill(a)
		}()
	}
	wg.Wait()
	w.enqueueBackfill(b) // full queue, can retry on a later lookup
	if len(w.backfills) != 1 || <-w.backfills != a {
		t.Fatal("duplicate requests filled the queue")
	}
	w.enqueueBackfill(a) // already being probed
	w.enqueueBackfill(b)
	if len(w.backfills) != 1 || <-w.backfills != b {
		t.Fatal("in-flight deduplication or retry failed")
	}
}

type backfillPublisher struct{ tasks []media.Task }

func (p *backfillPublisher) Publish(subject string, data []byte, _ ...nats.PubOpt) (*nats.PubAck, error) {
	var task media.Task
	if err := json.Unmarshal(data, &task); err != nil || subject != media.Subject+task.Kind {
		return nil, errors.New("invalid backfill task")
	}
	p.tasks = append(p.tasks, task)
	return &nats.PubAck{}, nil
}

func TestBackfillMetadata(t *testing.T) {
	b := testBucket()
	key, _ := b.objectKey(object)
	modified := time.Now().UTC().Truncate(time.Second)
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Error("backfill must only request object metadata")
		}
		w.Header().Set("ETag", `"tag"`)
		w.Header().Set("Last-Modified", modified.Format(http.TimeFormat))
		w.Header().Set("x-oss-version-id", "v1")
		w.Header().Set("Content-Length", "123")
		if r.URL.Path != "/"+b.BucketName+"/"+key {
			w.Header().Set("Content-Length", "2097153")
		}
	}))
	defer stub.Close()
	b.client = oss.NewClient(oss.LoadDefaultConfig().WithEndpoint(stub.URL).WithUsePathStyle(true).
		WithRegion(b.Region).WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test")))
	w := Worker{buckets: map[string]bucket{media.Audio: b}}
	p := &backfillPublisher{}
	ctx := context.Background()
	if err := w.publishBackfill(ctx, p, backfillJob{media.Audio, key}); err != nil {
		t.Fatal(err)
	}
	if err := w.publishBackfill(ctx, p, backfillJob{media.Audio, "chat/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}); !errors.Is(err, errSkip) {
		t.Fatal("oversized audio should be skipped", err)
	}
	want := media.Task{Kind: media.Audio, Bucket: b.BucketName, Key: key, Version: "v1", ETag: `"tag"`, Modified: modified, Size: 123}
	if len(p.tasks) != 1 || p.tasks[0] != want {
		t.Fatal("metadata mismatch", p.tasks)
	}
}
