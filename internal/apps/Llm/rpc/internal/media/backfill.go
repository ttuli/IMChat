package media

import (
	"context"
	"time"

	"IM2/pkg/logger"
	"IM2/pkg/media"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
)

// Only server-resolved, allowed objects from Batch are eligible.
type backfillJob struct {
	kind, key string
}

// Lookup omits expired records. A formerly unlinked upload now has a live
// message in an allowed session. Pending retries belong to the consumer.
func (r Record) canRequeue(now time.Time) bool {
	return r.Status == Unlinked || (r.Status == Failed && !r.Updated.Add(retryDelay).After(now))
}

// Never wait for OSS or JetStream on the suggestion path. If the local queue
// is full, the next lookup can retry without a stranded pending record.
func (w *Worker) enqueueBackfill(job backfillJob) {
	if _, loaded := w.queued.LoadOrStore(job, struct{}{}); loaded {
		return
	}
	select {
	case w.backfills <- job:
	default:
		w.queued.Delete(job)
	}
}

func (w *Worker) backfillLoop(ctx context.Context, js media.Publisher) {
	defer w.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-w.backfills:
			probe, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := w.publishBackfill(probe, js, job)
			cancel()
			w.queued.Delete(job)
			if err != nil && ctx.Err() == nil {
				logger.Errorf("media: %s backfill unavailable, retry on next lookup", job.kind)
			}
		}
	}
}

// Use the same object metadata and message ID as File API. The regular
// consumer rechecks authorization and the object version before recognition.
func (w *Worker) publishBackfill(ctx context.Context, js media.Publisher, job backfillJob) error {
	b := w.buckets[job.kind]
	meta, err := b.client.GetObjectMeta(ctx, &oss.GetObjectMetaRequest{Bucket: &b.BucketName, Key: &job.key})
	if err != nil {
		return err
	}
	task := media.Task{
		Kind: job.kind, Bucket: b.BucketName, Key: job.key,
		ETag: oss.ToString(meta.ETag), Version: oss.ToString(meta.VersionId), Size: meta.ContentLength,
	}
	if meta.LastModified != nil {
		task.Modified = meta.LastModified.UTC()
	}
	if !task.Valid() {
		return errSkip
	}
	return task.Publish(ctx, js)
}
