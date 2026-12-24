//go:build integration

package mongodb

import (
	"context"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/test/harness"
)

// What a real server sends, rather than what a marshalled fixture says it
// sends. The whole fix rests on wallTime being present on every event.
func TestARealChangeStreamEventCarriesAWallTime(t *testing.T) {
	client := connect(t, harness.MongoSource)
	database := harness.UniqueName("walltime")
	collection := "changes"
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	t.Cleanup(func() { _ = client.Database(database).Drop(context.Background()) })

	// The collection has to exist before the stream opens on it.
	coll := client.Database(database).Collection(collection)
	if _, err := coll.InsertOne(ctx, bson.M{"_id": 0}); err != nil {
		t.Fatalf("create the collection: %v", err)
	}

	// Observe the same collection independently so the assertion compares the
	// reader's timestamps with the actual BSON values MongoDB emitted.
	observed, err := coll.Watch(ctx, mongo.Pipeline{})
	if err != nil {
		t.Fatalf("open reference stream: %v", err)
	}
	defer observed.Close(context.Background())

	quiet := logrus.New()
	quiet.SetLevel(logrus.ErrorLevel)
	reader := &Reader{
		Client: client,
		Config: config.SyncConfig{
			ID: 9501, Type: "mongodb",
			SourceConnection: "mongodb://" + harness.MongoSource + "/" + database,
			Mappings: []config.DatabaseMapping{{
				SourceDatabase: database,
				Tables:         []config.TableMapping{{SourceTable: collection}},
			}},
		},
		Logger: quiet,
		Labels: metrics.Labels{"task": "9501"},
	}
	if err := reader.Open(ctx, domain.Position{}); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer reader.Close()

	// Both streams are open before any writes. Insert synchronously so errors
	// are reported and no writer can outlive the test's cleanup.
	const writes = 12
	for i := 1; i <= writes; i++ {
		if _, err := coll.InsertOne(ctx, bson.M{"_id": i}); err != nil {
			t.Fatalf("insert event %d: %v", i, err)
		}
	}

	var seen, withWall int
	var worst time.Duration
	for seen < writes {
		event, err := reader.Next(ctx)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if event == nil || event.Heartbeat {
			continue
		}
		seen++
		if !observed.Next(ctx) {
			t.Fatalf("reference stream ended at event %d: %v", seen, observed.Err())
		}
		raw := observed.Current
		if event.Key != keyOf(raw) {
			t.Fatalf("reader and reference stream disagree on event %d", seen)
		}
		milliseconds, ok := raw.Lookup("wallTime").DateTimeOK()
		if !ok || milliseconds == 0 {
			t.Fatalf("reference event %d has no wallTime", seen)
		}
		if !event.WallTime.Equal(time.UnixMilli(milliseconds)) {
			t.Errorf("event %d wallTime = %v, want server timestamp %v", seen, event.WallTime, time.UnixMilli(milliseconds))
		}
		withWall++
		if age := time.Since(event.WallTime); age > worst {
			worst = age
		}
		// The ordering clock is still whole seconds, which is what makes it
		// unusable for this measurement and fine for ordering.
		if event.SourceTime.Nanosecond() != 0 {
			t.Errorf("the ordering clock carries a sub-second part: %v", event.SourceTime)
		}
	}

	if withWall != writes {
		t.Fatalf("%d of %d events carried a wallTime; the lag fix depends on all "+
			"of them doing so", withWall, writes)
	}
	// Age is diagnostic only. CI runs this alongside every other database
	// with race detection and coverage, so scheduler latency is not a property
	// of timestamp decoding. Precision is checked against the raw server event.
	t.Logf("%d events, all with wallTime, worst measured age %v", writes, worst)
}
