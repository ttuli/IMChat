package media

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"IM2/pkg/media"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	Pending     = "pending"
	Waiting     = "waiting"
	Unlinked    = "unlinked"
	Processing  = "processing"
	Completed   = "completed"
	Failed      = "failed"
	Skipped     = "skipped"
	Unknown     = "unknown"
	maxAttempts = 3
	retryDelay  = 30 * time.Minute
	retention   = 30 * 24 * time.Hour
)

type Result struct {
	Description string `json:"description" bson:"description,omitempty"`
	OCR         string `json:"ocr_text" bson:"ocr_text,omitempty"`
	Transcript  string `json:"transcript" bson:"transcript,omitempty"`
}

type Record struct {
	media.Task `bson:",inline"`
	ID         string    `bson:"_id"`
	Model      string    `bson:"model"`
	Status     string    `bson:"status"`
	Result     Result    `bson:"result,omitempty"`
	Requested  time.Time `bson:"requested_at"`
	Updated    time.Time `bson:"updated_at"`
	Expires    time.Time `bson:"expires_at"`
	Attempts   int       `bson:"attempts"`
	Lease      string    `bson:"lease,omitempty"`
	Until      time.Time `bson:"until,omitempty"`
}

// A model change creates a separate result. A new OSS version replaces the
// previous record in this slot and invalidates the previous lease.
func assetID(kind, bucket, key, model string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("v1|%q|%q|%q|%q", kind, bucket, key, model))))
}

// Claim atomically installs a fresh lease for a new version or resumes a
// retry. Returning mongo.ErrNoDocuments means the notification is redundant.
func (s *store) Claim(ctx context.Context, t media.Task, model string) (Record, error) {
	now := time.Now().UTC()
	lease := uuid.NewString()
	id := assetID(t.Kind, t.Bucket, t.Key, model)
	fresh := Record{ID: id, Task: t, Model: model, Status: Processing, Requested: now, Updated: now,
		Attempts: 1, Lease: lease, Until: now.Add(90 * time.Second), Expires: now.Add(retention)}
	changed := bson.M{"$or": bson.A{
		bson.M{"$ne": bson.A{"$etag", bson.M{"$literal": t.ETag}}},
		bson.M{"$ne": bson.A{"$version", bson.M{"$literal": t.Version}}},
	}}
	cooledDown := bson.M{"$and": bson.A{
		bson.M{"$eq": bson.A{"$status", Failed}},
		bson.M{"$lte": bson.A{"$updated_at", now.Add(-retryDelay)}},
	}}
	reset := bson.M{"$or": bson.A{
		bson.M{"$eq": bson.A{bson.M{"$type": "$status"}, "missing"}},
		changed, cooledDown,
		bson.M{"$eq": bson.A{"$status", Unlinked}},
		bson.M{"$lte": bson.A{"$expires_at", now}},
	}}
	resume := bson.M{"$or": bson.A{
		bson.M{"$eq": bson.A{"$status", Pending}},
		bson.M{"$and": bson.A{
			bson.M{"$eq": bson.A{"$status", Processing}},
			bson.M{"$lte": bson.A{"$until", now}},
		}},
	}}
	retry := bson.M{"$mergeObjects": bson.A{"$$ROOT", bson.M{
		"lease": lease, "until": fresh.Until, "status": Processing, "updated_at": now,
		"attempts": bson.M{"$add": bson.A{"$attempts", 1}},
	}}}
	choose := bson.M{"$switch": bson.M{
		"branches": bson.A{
			bson.M{"case": bson.M{"$gt": bson.A{"$modified_at", t.Modified}}, "then": "$$ROOT"},
			bson.M{"case": reset, "then": bson.M{"$literal": fresh}},
			bson.M{"case": resume, "then": retry},
		},
		"default": "$$ROOT",
	}}
	update := mongo.Pipeline{bson.D{{Key: "$replaceWith", Value: choose}}}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	var r Record
	err := s.assets.FindOneAndUpdate(ctx, bson.M{"_id": id}, update, opts).Decode(&r)
	if mongo.IsDuplicateKeyError(err) {
		// A concurrent first insert won. Check again in case it was an older version.
		err = s.assets.FindOneAndUpdate(ctx, bson.M{"_id": id}, update, opts).Decode(&r)
	}
	if err == nil && r.Lease != lease {
		return Record{}, mongo.ErrNoDocuments
	}
	return r, err
}

func (s *store) Finish(ctx context.Context, r Record, status string, result Result) error {
	filter := bson.M{"_id": r.ID, "lease": r.Lease}
	now := time.Now().UTC()
	set := bson.M{"status": status, "updated_at": now, "expires_at": now.Add(retention)}
	if status == Waiting {
		set["status"] = Pending
		set["attempts"] = r.Attempts - 1
	}
	if status == Completed {
		set["result"] = result
	}
	_, err := s.assets.UpdateOne(ctx, filter, bson.M{"$set": set, "$unset": bson.M{"lease": 1, "until": 1}})
	return err
}

func (s *store) Lookup(ctx context.Context, ids []string) (map[string]Record, error) {
	rows := make(map[string]Record, len(ids))
	if len(ids) == 0 {
		return rows, nil
	}
	cur, err := s.assets.Find(ctx, bson.M{"_id": bson.M{"$in": ids}})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var r Record
		if err = cur.Decode(&r); err != nil {
			return nil, err
		}
		if r.Expires.IsZero() || r.Expires.After(time.Now()) {
			rows[r.ID] = r
		}
	}
	return rows, cur.Err()
}
