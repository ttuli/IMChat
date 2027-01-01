package media

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"IM2/internal/model"
	"IM2/pkg/media"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Integration test uses only an isolated test database and a disposable NATS
// instance. Both cloud and OSS are loopback, including the credentials.
func TestMediaPipeline(t *testing.T) {
	uri, endpoint := os.Getenv("MEDIA_TEST_MONGO"), os.Getenv("MEDIA_TEST_NATS")
	if uri == "" || endpoint == "" {
		t.Skip("isolated test servers not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background())
	db := client.Database("test_media_" + uuid.NewString())
	defer db.Drop(context.Background())
	s := newStore(db)
	err = s.ensureIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("Content-Length", "123")
			w.Header().Set("ETag", `"test"`)
			return
		}
		if calls.Add(1) == 1 {
			http.Error(w, "retry", http.StatusTooManyRequests)
			return
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"{\"description\":\"receipt\",\"ocr_text\":\"abc\"}"}}]}`)
	}))
	defer stub.Close()
	b := testBucket()
	b.client = oss.NewClient(oss.LoadDefaultConfig().WithEndpoint(stub.URL).WithUsePathStyle(true).WithRegion(b.Region).WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test")))
	w := Worker{db: s, cloud: &cloud{client: testClient(t, stub.Config.Handler), vision: "test"}, allowed: map[string]bool{"s": true}, buckets: map[string]bucket{media.Image: b}}
	nc, err := nats.Connect(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if err = media.EnsureStream(js); err != nil {
		t.Fatal(err)
	}
	cc := consumerConfig()
	if _, err = js.AddConsumer(media.Stream, cc); err != nil {
		t.Fatal(err)
	}
	sub, err := js.PullSubscribe(media.Subject+"*", cc.Durable, nats.Bind(media.Stream, cc.Durable))
	if err != nil {
		t.Fatal(err)
	}

	key, _ := b.objectKey(object)
	src := media.Task{Kind: media.Image, Bucket: b.BucketName, Key: key, ETag: `"test"`, Modified: time.Now().UTC().Truncate(time.Second), Size: 123}
	var group sync.WaitGroup
	for i := 0; i < 100; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if e := src.Publish(ctx, js); e != nil {
				t.Error(e)
			}
		}()
	}
	group.Wait()
	if count, e := s.assets.CountDocuments(ctx, bson.M{}); e != nil || count != 0 {
		t.Fatal("database written before consumption", count, e)
	}
	info, err := js.StreamInfo(media.Stream)
	if err != nil || info.State.Msgs != 1 {
		t.Fatal("queue size", info, err)
	}
	receive := func() {
		msgs, e := sub.Fetch(1, nats.MaxWait(8*time.Second))
		if e != nil {
			t.Fatal(e)
		}
		if strings.Contains(string(msgs[0].Data), "://") || strings.Contains(string(msgs[0].Data), "model") {
			t.Fatal("URL or model leaked into queue")
		}
		w.receive(ctx, msgs[0])
	}
	// A reference in a different session or a recalled message cannot authorize recognition.
	_, err = s.messages.InsertMany(ctx, []any{
		model.MessageBucket{SessionID: "other", Messages: []*model.Message{{SessionID: "other", MsgID: "outside", MsgType: int16(transport.MessageType_CHAT_IMAGE), MediaURL: object}}},
		model.MessageBucket{SessionID: "s", Messages: []*model.Message{{SessionID: "s", MsgID: "old", MsgType: int16(transport.MessageType_CHAT_IMAGE), MediaURL: object, Status: int8(message.MessageStatus_MESSAGE_STATUS_RECALLED)}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	w.allowed["*"] = true
	if err := w.authorized(ctx, Record{Task: src}, b); err != nil {
		t.Fatal("wildcard did not match live reference", err)
	}
	delete(w.allowed, "*")
	receive()
	if calls.Load() != 0 {
		t.Fatal("unapproved data reached model")
	}
	items := []*model.Message{}
	for _, id := range []string{"a", "b", "c", "d"} {
		m := &model.Message{MsgID: id, SessionID: "s", MsgType: int16(transport.MessageType_CHAT_IMAGE), MediaURL: object, Status: int8(message.MessageStatus_MESSAGE_STATUS_DELIVERED)}
		if id == "c" {
			m.Recall()
		}
		if id == "d" {
			m.MsgType = int16(transport.MessageType_GROUP_VIDEO)
		}
		items = append(items, m)
	}
	if _, err = s.messages.InsertOne(ctx, model.MessageBucket{SessionID: "s", Messages: items}); err != nil {
		t.Fatal(err)
	}

	receive() // simulated 429
	receive() // retry
	// Force another notification as if it had arrived after broker deduplication expired.
	payload, e := json.Marshal(src)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = js.Publish(media.Subject+src.Kind, payload); e != nil {
		t.Fatal(e)
	}
	receive()
	if calls.Load() != 2 {
		t.Fatal("completed object analyzed twice")
	}
	w.allowed["forward"] = true
	_, err = s.messages.InsertOne(ctx, model.MessageBucket{SessionID: "forward", Messages: []*model.Message{{SessionID: "forward", MsgID: "fwd", MsgType: int16(transport.MessageType_GROUP_IMAGE), MediaURL: object}}})
	if err != nil {
		t.Fatal(err)
	}
	if rows, e := w.Batch(ctx, "forward", []string{"fwd"}); e != nil || rows["fwd"].Result.OCR != "abc" {
		t.Fatal("forward did not reuse result", e, rows)
	}
	get := func() map[string]Entry {
		rows, e := w.Batch(ctx, "s", []string{"a", "b", "c", "d"})
		if e != nil {
			t.Fatal(e)
		}
		return rows
	}
	if rows := get(); len(rows) != 3 || rows["a"].Result.OCR != "abc" || rows["b"].Status != Completed || rows["d"].Status != Skipped || calls.Load() != 2 {
		t.Fatalf("bad results: %+v, calls=%d", rows, calls.Load())
	}
	if _, err = w.Batch(ctx, "forbidden", []string{"b"}); err == nil {
		t.Fatal("session escaped")
	}
	w.allowed["*"] = true
	if rows, err := w.Batch(ctx, "other", []string{"outside", "a", "old"}); err != nil || len(rows) != 1 || rows["outside"].Status != Completed {
		t.Fatal("wildcard must still isolate batch reads", rows, err)
	}
	delete(w.allowed, "*")
	_, err = s.messages.UpdateOne(ctx, bson.M{"messages.msg_id": "a"}, bson.M{"$set": bson.M{"messages.$.status": int(message.MessageStatus_MESSAGE_STATUS_RECALLED)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := get()["a"]; ok {
		t.Fatal("recalled result returned")
	}
	// Rotate the object version and fence old completions.
	id := assetID(media.Image, src.Bucket, src.Key, "test")
	lookup := func() Record {
		rows, e := s.Lookup(ctx, []string{id})
		if e != nil || len(rows) != 1 {
			t.Fatal("missing asset", e)
		}
		return rows[id]
	}
	first := lookup()
	if first.Expires.IsZero() || first.Attempts != 2 {
		t.Fatal("expiry/retry mismatch", first.Attempts)
	}
	claim := func(task media.Task) Record {
		t.Helper()
		row, e := s.Claim(ctx, task, "test")
		if e != nil {
			t.Fatal(e)
		}
		return row
	}
	skipped := func(task media.Task) {
		t.Helper()
		if _, e := s.Claim(ctx, task, "test"); !errors.Is(e, mongo.ErrNoDocuments) {
			t.Fatal("duplicate claimed", e)
		}
	}
	setAsset := func(fields bson.M) {
		t.Helper()
		if _, e := s.assets.UpdateByID(ctx, id, bson.M{"$set": fields}); e != nil {
			t.Fatal(e)
		}
	}
	finish := func(r Record, status string) {
		t.Helper()
		if e := s.Finish(ctx, r, status, Result{Description: "old"}); e != nil {
			t.Fatal(e)
		}
	}
	skipped(src)
	// Competing consumers for one new generation must acquire a single lease.
	src.Version = "2"
	src.Modified = src.Modified.Add(time.Second)
	var acquired atomic.Int32
	for i := 0; i < 100; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			_, e := s.Claim(ctx, src, "test")
			if e == nil {
				acquired.Add(1)
			} else if !errors.Is(e, mongo.ErrNoDocuments) {
				t.Error(e)
			}
		}()
	}
	group.Wait()
	if acquired.Load() != 1 {
		t.Fatal("concurrent lease count", acquired.Load())
	}
	old := lookup()
	setAsset(bson.M{"until": time.Now().Add(-time.Second)})
	resumed := claim(src)
	if resumed.Lease == old.Lease || resumed.Attempts != 2 {
		t.Fatal("stale lease not recovered")
	}
	finish(old, Completed)
	if lookup().Lease != resumed.Lease {
		t.Fatal("expired lease overwrote active worker")
	}
	newer := src
	newer.Modified = src.Modified.Add(time.Second)
	newer.Version = "3"
	current := claim(newer)
	finish(resumed, Completed)
	skipped(src)
	if row := lookup(); row.Status != Processing || row.Version != "3" || row.Result.Description != "" {
		t.Fatal("stale commit won")
	}
	finish(current, Failed)
	skipped(newer)
	setAsset(bson.M{"updated_at": time.Now().Add(-time.Hour)})
	recovered := claim(newer)
	finish(recovered, Waiting)
	setAsset(bson.M{"requested_at": time.Now().Add(-2 * time.Minute)})
	delete(w.allowed, "s")
	delete(w.allowed, "forward")
	if e := newer.Publish(ctx, js); e != nil {
		t.Fatal(e)
	}
	receive()
	if row := lookup(); row.Status != Unlinked || calls.Load() != 2 {
		t.Fatal("unauthorized task not retired")
	}
	claimed := claim(newer)
	finish(claimed, Completed)
	setAsset(bson.M{"expires_at": time.Now().Add(-time.Minute)})
	if rows, e := s.Lookup(ctx, []string{id}); e != nil || len(rows) != 0 {
		t.Fatal("expired result returned", e)
	}
	if row := claim(newer); row.Result.Description != "" || row.Attempts != 1 {
		t.Fatal("expired result not cleared")
	}

	// No upload notification exists for this historical image. Resolving the
	// same object from multiple messages must enqueue it once, without waiting.
	w.allowed["s"] = true
	w.backfills = make(chan backfillJob, 8)
	history := strings.Replace(object, "01234567", "fedcba98", 1)
	recalled := strings.Replace(object, "01234567", "aaaaaaaa", 1)
	_, err = s.messages.InsertOne(ctx, model.MessageBucket{SessionID: "s", Messages: []*model.Message{
		{SessionID: "s", MsgID: "h1", MsgType: int16(transport.MessageType_CHAT_IMAGE), MediaURL: history},
		{SessionID: "s", MsgID: "h2", MsgType: int16(transport.MessageType_CHAT_IMAGE), MediaURL: history},
		{SessionID: "s", MsgID: "gone", MsgType: int16(transport.MessageType_CHAT_IMAGE), MediaURL: recalled, Status: int8(message.MessageStatus_MESSAGE_STATUS_RECALLED)},
		{SessionID: "s", MsgID: "bad", MsgType: int16(transport.MessageType_CHAT_IMAGE), MediaURL: history + "?token=abc"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"h1", "h2", "gone", "bad", "b"}
	for i := 0; i < 2; i++ {
		rows, err := w.Batch(ctx, "s", ids)
		if err != nil || len(rows) != 4 || rows["bad"].Status != Skipped || rows["b"].Status != Processing ||
			rows["h1"].Status != Unknown || rows["h2"].Status != Unknown || len(w.backfills) != 1 {
			t.Fatal("unexpected historical lookup", rows, err, len(w.backfills))
		}
	}
	run, stop := context.WithCancel(ctx)
	w.wg.Add(1)
	go w.backfillLoop(run, js)
	defer func() { stop(); w.wg.Wait() }()
	receive()
	rows, err := w.Batch(ctx, "s", ids)
	if err != nil || rows["h1"].Result.OCR != "abc" || rows["h2"].Status != Completed || calls.Load() != 3 {
		t.Fatal("next lookup did not use backfilled result", rows, err)
	}
	stop()
	w.wg.Wait()
	setAsset(bson.M{"expires_at": time.Now().Add(-time.Minute)})
	if rows := get(); rows["b"].Status != Unknown || len(w.backfills) != 1 {
		t.Fatal("expired image not requeued", rows)
	}
}
