package media

import (
	"context"
	"errors"
	"strings"
	"time"

	"IM2/internal/model"
	"IM2/pkg/media"
	"IM2/pkg/proto/message"
	"IM2/pkg/proto/transport"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var errUnlinked = errors.New("no live reference in approved session")

type store struct {
	messages *mongo.Collection
	assets   *mongo.Collection
}

func newStore(db *mongo.Database) *store {
	return &store{messages: db.Collection("message_bucket"), assets: db.Collection("media_assets")}
}

func (s *store) ensureIndex(ctx context.Context) error {
	if _, err := s.assets.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "expires_at", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(0),
	}); err != nil {
		return err
	}
	_, err := s.messages.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "messages.media_url", Value: 1}}, Options: options.Index().SetSparse(true)})
	return err
}

func kindOf(t int16) string {
	switch transport.MessageType(t) {
	case transport.MessageType_CHAT_IMAGE, transport.MessageType_GROUP_IMAGE:
		return media.Image
	case transport.MessageType_CHAT_AUDIO, transport.MessageType_GROUP_AUDIO:
		return media.Audio
	}
	return ""
}

func (w *Worker) allows(session string) bool {
	return strings.TrimSpace(session) != "" && !strings.Contains(session, "*") && (w.allowed["*"] || w.allowed[session])
}

func (w *Worker) authorized(ctx context.Context, r Record, b bucket) error {
	scope := bson.M{"$type": "string", "$regex": `^[^*\s]+$`}
	if !w.allowed["*"] {
		sessions := make([]string, 0, len(w.allowed))
		for id, allowed := range w.allowed {
			if allowed {
				sessions = append(sessions, id)
			}
		}
		if len(sessions) == 0 {
			return errUnlinked
		}
		scope = bson.M{"$in": sessions}
	}
	kinds := []transport.MessageType{transport.MessageType_CHAT_IMAGE, transport.MessageType_GROUP_IMAGE}
	if r.Kind == media.Audio {
		kinds = []transport.MessageType{transport.MessageType_CHAT_AUDIO, transport.MessageType_GROUP_AUDIO}
	}
	raw := "https://" + b.BucketName + ".oss-" + b.Region + ".aliyuncs.com/" + r.Key
	// Match all fields on one element, not unrelated messages in the same bucket.
	filter := bson.M{
		"session_id": scope, "messages.media_url": raw,
		"$expr": bson.M{"$anyElementTrue": bson.A{bson.M{"$map": bson.M{
			"input": "$messages", "as": "m", "in": bson.M{"$and": bson.A{
				bson.M{"$eq": bson.A{"$$m.session_id", "$session_id"}},
				bson.M{"$eq": bson.A{"$$m.media_url", raw}},
				bson.M{"$in": bson.A{"$$m.msg_type", kinds}},
				bson.M{"$ne": bson.A{"$$m.status", int(message.MessageStatus_MESSAGE_STATUS_RECALLED)}},
			}},
		}}}},
	}
	err := w.db.messages.FindOne(ctx, filter, options.FindOne().SetProjection(bson.M{"_id": 1})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return errUnlinked
	}
	return err
}

// Load only matching messages; never forward a URL from a queue payload.
func (s *store) sources(ctx context.Context, session string, ids []string) (map[string]model.Message, error) {
	filter := bson.M{"session_id": session, "messages.msg_id": bson.M{"$in": ids}}
	projection := bson.M{"_id": 0, "messages": bson.M{"$filter": bson.M{"input": "$messages", "as": "m", "cond": bson.M{"$in": bson.A{"$$m.msg_id", bson.M{"$literal": ids}}}}}}
	cur, err := s.messages.Aggregate(ctx, mongo.Pipeline{bson.D{{Key: "$match", Value: filter}}, bson.D{{Key: "$project", Value: projection}}})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	out := make(map[string]model.Message)
	for cur.Next(ctx) {
		var bucket model.MessageBucket
		if err = cur.Decode(&bucket); err != nil {
			return nil, err
		}
		for _, m := range bucket.Messages {
			if m != nil && m.SessionID == session && !m.IsRecalled() {
				out[m.MsgID] = *m
			}
		}
	}
	return out, cur.Err()
}

type Entry struct {
	Kind, Status string
	Result       Result
}

// Batch resolves stored messages after the caller verifies membership.
// Only approved sessions and non-recalled messages can expose a result.
func (w *Worker) Batch(ctx context.Context, session string, ids []string) (map[string]Entry, error) {
	if len(ids) == 0 || len(ids) > 100 || !w.allows(session) {
		return nil, errors.New("invalid media scope")
	}
	messages, err := w.db.sources(ctx, session, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]Entry, len(messages))
	type batchObject struct {
		job backfillJob
		ids []string
	}
	byObject := map[string]*batchObject{}
	var keys []string
	for id, m := range messages {
		kind := kindOf(m.MsgType)
		out[id] = Entry{Kind: kind, Status: Skipped}
		b, ok := w.buckets[kind]
		if !ok {
			continue
		}
		key, err := b.objectKey(m.MediaURL)
		if err != nil {
			continue
		}
		ref := assetID(kind, b.BucketName, key, w.model(kind))
		if byObject[ref] == nil {
			keys = append(keys, ref)
			byObject[ref] = &batchObject{job: backfillJob{kind: kind, key: key}}
		}
		byObject[ref].ids = append(byObject[ref].ids, id)
		out[id] = Entry{Kind: kind, Status: Unknown}
	}
	rows, err := w.db.Lookup(ctx, keys)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	for ref, obj := range byObject {
		row, found := rows[ref]
		if !found || row.canRequeue(now) {
			w.enqueueBackfill(obj.job)
		}
		if !found {
			continue
		}
		entry := Entry{Kind: row.Kind, Status: row.Status}
		if row.Status == Completed {
			entry.Result = row.Result
		}
		for _, id := range obj.ids {
			out[id] = entry
		}
	}
	return out, nil
}
