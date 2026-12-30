package media

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"IM2/internal/apps/Llm/rpc/config"
	"IM2/pkg/logger"
	"IM2/pkg/media"
	natsutil "IM2/pkg/nats"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
	"github.com/nats-io/nats.go"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type Worker struct {
	db      *store
	mongo   *mongo.Client
	nc      *natsutil.Client
	cloud   *cloud
	allowed map[string]bool
	buckets map[string]bucket
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func setup(c config.Media) (*Worker, error) {
	if len(c.Sessions) == 0 {
		return nil, nil
	}
	if c.Workers < 0 || c.Workers > 8 || c.NatsURL == "" || c.MongoURI == "" || c.VisionModel == "" && c.SpeechModel == "" {
		return nil, errors.New("media: configure NatsURL, MongoURI, 1-8 workers and at least one model")
	}
	endpoint, err := url.Parse(c.Endpoint)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" || !strings.HasSuffix(endpoint.Path, "/chat/completions") {
		return nil, errors.New("media: invalid HTTPS chat completions endpoint")
	}
	id, secret, apiKey := os.Getenv("MEDIA_OSS_ACCESS_KEY_ID"), os.Getenv("MEDIA_OSS_ACCESS_KEY_SECRET"), os.Getenv("MEDIA_BAILIAN_API_KEY")
	if id == "" || secret == "" || apiKey == "" {
		return nil, errors.New("media: missing read-only OSS credentials or Bailian API key")
	}
	w := &Worker{allowed: map[string]bool{}, buckets: map[string]bucket{}, cloud: &cloud{
		endpoint: c.Endpoint, vision: c.VisionModel, speech: c.SpeechModel, key: apiKey,
		http: &http.Client{Timeout: 45 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}}
	for _, session := range c.Sessions {
		session = strings.TrimSpace(session)
		if session == "" || session != "*" && strings.Contains(session, "*") {
			return nil, errors.New("media: expected a session ID or *")
		}
		w.allowed[session] = true
	}
	for kind, b := range map[string]config.Bucket{media.Image: c.ImageBucket, media.Audio: c.AudioBucket} {
		if kind == media.Image && c.VisionModel == "" || kind == media.Audio && c.SpeechModel == "" {
			continue
		}
		if b.Region == "" || b.BucketName == "" || !media.ValidDir(b.Dir) {
			return nil, errors.New("media: check OSS bucket region, name and directory for " + kind)
		}
		cfg := oss.LoadDefaultConfig().WithRegion(b.Region).WithCredentialsProvider(credentials.NewStaticCredentialsProvider(id, secret))
		w.buckets[kind] = bucket{b, oss.NewClient(cfg)}
	}
	if c.SpeechModel != "" {
		if _, err := exec.LookPath("ffmpeg"); err != nil {
			return nil, errors.New("media: ffmpeg required for speech recognition")
		}
	}
	return w, nil
}

func consumerConfig() *nats.ConsumerConfig {
	return &nats.ConsumerConfig{Durable: "media-recognition-v1", FilterSubject: media.Subject + "*", AckPolicy: nats.AckExplicitPolicy, AckWait: 2 * time.Minute, MaxDeliver: -1}
}

func Start(c config.Media) (*Worker, error) {
	w, err := setup(c)
	if w == nil || err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	w.mongo, err = mongo.Connect(ctx, options.Client().ApplyURI(c.MongoURI))
	if err != nil {
		return nil, errors.New("media: invalid MongoDB configuration")
	}
	ok := false
	defer func() {
		if !ok {
			w.Stop()
		}
	}()
	w.db = newStore(w.mongo.Database("im2"))
	if err = w.db.ensureIndex(ctx); err != nil {
		return nil, errors.New("media: cannot initialize media indexes")
	}
	w.nc, err = natsutil.NewClient(c.NatsURL)
	if err != nil {
		return nil, errors.New("media: NATS unavailable")
	}
	js := w.nc.JetStream()
	if err = media.EnsureStream(js); err != nil {
		return nil, err
	}
	durable := consumerConfig().Durable
	// Bind explicitly so one replica exiting cannot delete a shared consumer.
	_, err = js.AddConsumer(media.Stream, consumerConfig())
	if err != nil {
		return nil, err
	}
	sub, err := js.PullSubscribe(media.Subject+"*", durable, nats.Bind(media.Stream, durable))
	if err != nil {
		return nil, err
	}
	run, stop := context.WithCancel(context.Background())
	w.cancel = stop
	for i := 0; i < max(c.Workers, 1); i++ {
		w.wg.Add(1)
		go w.loop(run, sub)
	}
	ok = true
	return w, nil
}

func (w *Worker) Stop() {
	if w == nil {
		return
	}
	if w.cancel != nil {
		w.cancel()
		w.wg.Wait()
	}
	if w.nc != nil {
		w.nc.Close()
	}
	if w.mongo != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = w.mongo.Disconnect(ctx)
	}
}

func (w *Worker) loop(ctx context.Context, sub *nats.Subscription) {
	defer w.wg.Done()
	for ctx.Err() == nil {
		msgs, err := sub.Fetch(1, nats.MaxWait(time.Second))
		if err != nil {
			if !errors.Is(err, nats.ErrTimeout) {
				logger.Errorf("media: fetch failed")
				time.Sleep(time.Second)
			}
			continue
		}
		for _, msg := range msgs {
			w.receive(ctx, msg)
		}
	}
}

func (w *Worker) receive(ctx context.Context, msg *nats.Msg) {
	var t media.Task
	if json.Unmarshal(msg.Data, &t) != nil || !t.Valid() || msg.Subject != media.Subject+t.Kind {
		_ = msg.Term()
		return
	}
	b, enabled := w.buckets[t.Kind]
	model := w.model(t.Kind)
	if !enabled || model == "" || t.Bucket != b.BucketName || !media.ValidKey(b.Dir, t.Key) {
		_ = msg.Term()
		return
	}
	job, cancel := context.WithTimeout(ctx, 75*time.Second)
	defer cancel()
	r, err := w.db.Claim(job, t, model)
	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		// Duplicate, active lease, failure cooldown, or stale OSS version.
		_ = msg.Ack()
		return
	case err != nil:
		logger.Errorf("media: could not claim %s task", t.Kind)
		_ = msg.NakWithDelay(10 * time.Second)
		return
	}
	result, err := w.process(job, r, b)
	status := Completed
	delay := time.Duration(r.Attempts) * 5 * time.Second
	switch {
	case errors.Is(err, errUnlinked):
		// An upload callback normally precedes the message. Keep the same task,
		// without spending a model attempt or analyzing an unapproved upload.
		status = Waiting
		age := time.Since(r.Requested)
		delay = min(15*time.Second, max(time.Second, age))
		if age >= time.Minute {
			status = Unlinked
		}
	case errors.Is(err, errSkip):
		status = Skipped
	case err != nil:
		status = Pending
		if r.Attempts >= maxAttempts {
			status = Failed
		}
		logger.Errorf("media: %s recognition failed on attempt %d", r.Kind, r.Attempts)
	}
	commit, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	if err := w.db.Finish(commit, r, status, result); err != nil {
		logger.Errorf("media: failed to persist %s result", r.Kind)
		_ = msg.NakWithDelay(15 * time.Second)
		return
	}
	if status == Pending || status == Waiting {
		_ = msg.NakWithDelay(delay)
		return
	}
	_ = msg.Ack()
}

func (w *Worker) model(kind string) string {
	if kind == media.Image {
		return w.cloud.vision
	}
	return w.cloud.speech
}

func (w *Worker) process(ctx context.Context, r Record, b bucket) (Result, error) {
	// The upload itself grants no authority to send data to a model. Require
	// an existing non-recalled reference in an allowed session.
	if err := w.authorized(ctx, r, b); err != nil {
		return Result{}, err
	}
	a, err := b.inspect(ctx, r)
	if err != nil {
		return Result{}, err
	}
	result, err := a.recognize(ctx, w.cloud)
	if err != nil {
		return Result{}, err
	}
	if err := w.authorized(ctx, r, b); err != nil {
		return Result{}, err
	}
	return result, nil
}
