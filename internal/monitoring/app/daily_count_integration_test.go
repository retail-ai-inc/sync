//go:build integration

package app

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/retail-ai-inc/sync/internal/monitoring/infra"
	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/test/harness"
)

// entryHook keeps what was logged, with its fields.
type entryHook struct{ entries []*logrus.Entry }

func (h *entryHook) Levels() []logrus.Level { return logrus.AllLevels }
func (h *entryHook) Fire(entry *logrus.Entry) error {
	h.entries = append(h.entries, entry)
	return nil
}

// dailyPair makes a table and its collection, counted by the given column.
func dailyPair(t *testing.T, field string) (config.SyncConfig, func(query string), *mongo.Collection) {
	t.Helper()
	useMonitoringDB(t)

	table := harness.UniqueName("daily")
	source := openMySQL(t, harness.MySQLSource, sourceDB)
	exec := func(query string) {
		t.Helper()
		if _, err := source.Exec(strings.ReplaceAll(query, "$t", table)); err != nil {
			t.Fatalf("exec %q: %v", query, err)
		}
	}
	exec("CREATE TABLE $t (Id int AUTO_INCREMENT PRIMARY KEY, BookedOn date, CreatedAt datetime(6), Memo varchar(10))")
	t.Cleanup(func() { _, _ = source.Exec("DROP TABLE IF EXISTS " + table) })

	collection := openMongo(t, harness.MongoTarget).Database(targetDB).Collection(table)
	t.Cleanup(func() { _ = collection.Drop(context.Background()) })

	host, port := harness.SplitHostPort(t, harness.MongoTarget)
	return config.SyncConfig{
		ID: harness.UniqueTaskID(), Enable: true, Type: dsn.MySQLToMongoDB,
		SourceConnection: mysqlDSN(t, harness.MySQLSource, sourceDB),
		TargetConnection: dsn.BuildDSNByType("mongodb", map[string]string{
			"host": host, "port": port, "database": targetDB, dsn.KeyDirect: "true"}),
		Mappings: []config.DatabaseMapping{{Tables: []config.TableMapping{{
			SourceTable: table, TargetTable: table,
			CountQuery: map[string]interface{}{"conditions": []interface{}{map[string]interface{}{
				"table": table, "field": field, "operator": "dateRange", "value": "daily"}}},
		}}}},
	}, exec, collection
}

func archive(t *testing.T, collection *mongo.Collection, field string, times ...time.Time) {
	t.Helper()
	for _, at := range times {
		if _, err := collection.InsertOne(context.Background(), bson.D{{Key: field, Value: at}}); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
}

// summarise counts 9 March in Japan and returns "source/target", or "" when no
// summary was written, with everything that was logged and what the report is given.
func summarise(t *testing.T, sc config.SyncConfig) (counts, logged string, reported []infra.DailyCount) {
	t.Helper()

	jst := time.FixedZone("JST", 9*60*60)
	log := logrus.New()
	log.SetOutput(io.Discard)
	hook := &entryHook{}
	log.AddHook(hook)
	reported = infra.LogYesterdayMySQLToMongoDBVolume(context.Background(), sc, log,
		time.Date(2026, 3, 9, 0, 0, 0, 0, jst), time.Date(2026, 3, 9, 23, 59, 59, 999999999, jst))

	for _, entry := range hook.entries {
		logged += fmt.Sprintln(entry.Message, entry.Data)
		if entry.Data["monitor_action"] == "daily_sync_summary" {
			counts = fmt.Sprintf("%v/%v", entry.Data["src_yesterday_count"], entry.Data["tgt_yesterday_count"])
		}
	}
	return counts, logged, reported
}

func TestADateIsCountedForYesterdayAlone(t *testing.T) {
	sc, exec, collection := dailyPair(t, "BookedOn")
	exec("INSERT INTO $t (BookedOn) VALUES ('2026-03-08'),('2026-03-09'),('2026-03-09'),('2026-03-09'),('2026-03-10')")
	day := func(d int) time.Time { return time.Date(2026, 3, d, 0, 0, 0, 0, time.UTC) }
	archive(t, collection, "BookedOn", day(8), day(9), day(9), day(10))

	got, logged, reported := summarise(t, sc)
	if got != "3/2" {
		t.Errorf("counted %q, want 3/2\n%s", got, logged)
	}
	if len(reported) != 1 || reported[0].SourceCount != 3 || reported[0].TargetCount != 2 {
		t.Errorf("reported %+v, want one table with 3 and 2", reported)
	}
}

// A mapping may leave out the target's name when it is the source's, and the
// tasks copy such a table. The summary counted a collection without a name.
func TestATableWithoutATargetNameIsCountedUnderItsOwn(t *testing.T) {
	sc, exec, collection := dailyPair(t, "BookedOn")
	table := sc.Mappings[0].Tables[0].SourceTable
	sc.Mappings[0].Tables[0].TargetTable = ""
	exec("INSERT INTO $t (BookedOn) VALUES ('2026-03-09'),('2026-03-09')")
	at := time.Date(2026, 3, 9, 0, 0, 0, 0, time.UTC)
	archive(t, collection, "BookedOn", at, at)

	got, logged, reported := summarise(t, sc)
	if got != "2/2" {
		t.Errorf("counted %q, want 2/2\n%s", got, logged)
	}
	if len(reported) != 1 || reported[0].Target != targetDB+"."+table {
		t.Errorf("reported %+v, want the collection named %s", reported, table)
	}
}

// Midnight in Japan is 15:00 UTC, which is how both sides store it.
func TestATimeIsCountedInTheDayItFellOnInJapan(t *testing.T) {
	sc, exec, collection := dailyPair(t, "CreatedAt")
	exec(`INSERT INTO $t (CreatedAt) VALUES ('2026-03-08 14:59:59.999999'),('2026-03-08 15:00:00'),
		('2026-03-09 14:59:59.999999'),('2026-03-09 15:00:00')`)
	archive(t, collection, "CreatedAt",
		time.Date(2026, 3, 8, 14, 59, 59, 999000000, time.UTC), time.Date(2026, 3, 8, 15, 0, 0, 0, time.UTC),
		time.Date(2026, 3, 9, 14, 59, 59, 999000000, time.UTC), time.Date(2026, 3, 9, 15, 0, 0, 0, time.UTC))

	if got, logged, _ := summarise(t, sc); got != "2/2" {
		t.Errorf("counted %q, want 2/2\n%s", got, logged)
	}
}

func TestACountThatCannotBeMadeIsLoggedAndNotSummarised(t *testing.T) {
	for field, want := range map[string]string{"Nowhere": "no column", "Memo": "not a date"} {
		t.Run(field, func(t *testing.T) {
			sc, _, _ := dailyPair(t, field)
			got, logged, reported := summarise(t, sc)
			if got != "" || !strings.Contains(logged, want) {
				t.Errorf("counted %q and logged %q, want only %q", got, logged, want)
			}
			if len(reported) != 1 || reported[0].SourceCount != -1 || reported[0].TargetCount != -1 {
				t.Errorf("reported %+v, want the table as one that could not be counted", reported)
			}
		})
	}
}

func TestATableWithNoDateColumnIsNotSummarised(t *testing.T) {
	sc, _, _ := dailyPair(t, "BookedOn")
	sc.Mappings[0].Tables[0].CountQuery = nil
	if got, logged, reported := summarise(t, sc); got != "" || logged != "" || len(reported) != 0 {
		t.Errorf("counted %q, logged %q and reported %+v, want nothing", got, logged, reported)
	}
}

func TestTheDailySummaryCoversAMySQLToMongoDBTask(t *testing.T) {
	sc, _, _ := dailyPair(t, "BookedOn")
	log := logrus.New()
	log.SetOutput(io.Discard)
	hook := &entryHook{}
	log.AddHook(hook)

	logYesterdayDataVolume(context.Background(), time.Now(), []config.SyncConfig{sc}, log)

	summaries := 0
	for _, entry := range hook.entries {
		if entry.Data["monitor_action"] == "daily_sync_summary" {
			summaries++
		}
		if strings.Contains(entry.Message, "no implementation") {
			t.Errorf("the task was reported as skipped: %s", entry.Message)
		}
	}
	if summaries != 1 {
		t.Errorf("%d summaries, want 1", summaries)
	}
}
