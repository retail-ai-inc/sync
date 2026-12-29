//go:build integration

package infra

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/test/harness"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
)

// seedSQLTable creates a table with a known number of rows, so the counter has
// a number to be right or wrong about.
func seedSQLTable(t *testing.T, driver, dataSource, table string, rows int) {
	t.Helper()
	db, err := sql.Open(driver, dataSource)
	if err != nil {
		t.Fatalf("open %s: %v", driver, err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec("DROP TABLE IF EXISTS " + table)
		_ = db.Close()
	})
	if _, err := db.Exec("DROP TABLE IF EXISTS " + table); err != nil {
		t.Fatalf("drop %s: %v", table, err)
	}
	if _, err := db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create %s: %v", table, err)
	}
	for i := 0; i < rows; i++ {
		statement := "INSERT INTO " + table + " (id) VALUES (?)"
		if driver == "postgres" {
			statement = "INSERT INTO " + table + " (id) VALUES ($1)"
		}
		if _, err := db.Exec(statement, i); err != nil {
			t.Fatalf("seed %s: %v", table, err)
		}
	}
}

// mongoTestURI is the address a task would be configured with.
func mongoTestURI(t *testing.T, endpoint, database string) string {
	t.Helper()
	host, port := harness.SplitHostPort(t, endpoint)
	return "mongodb://" + host + ":" + port + "/" + database + "?directConnection=true"
}

func seedMongoCollection(t *testing.T, endpoint, database, collection string, documents int) {
	t.Helper()
	ctx := context.Background()
	client, err := mongo.Connect(options.Client().ApplyURI(mongoTestURI(t, endpoint, database)))
	if err != nil {
		t.Fatalf("connect to %s: %v", endpoint, err)
	}
	t.Cleanup(func() {
		_ = client.Database(database).Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	coll := client.Database(database).Collection(collection)
	for i := 0; i < documents; i++ {
		if _, err := coll.InsertOne(ctx, bson.M{"_id": i, "n": i}); err != nil {
			t.Fatalf("seed %s.%s: %v", database, collection, err)
		}
	}
}

func standaloneAddr(t *testing.T, variable string) string {
	t.Helper()
	value := os.Getenv(variable)
	if value == "" {
		t.Skipf("set %s to the address of a Redis server", variable)
	}
	return strings.Split(value, ",")[0]
}

func clusterAddrs(t *testing.T, variable string) []string {
	t.Helper()
	value := os.Getenv(variable)
	if value == "" {
		t.Skipf("set %s to the addresses of a Redis cluster", variable)
	}
	return strings.Split(value, ",")
}

// The counters report by logging and by publishing the pair to the scraper, so
// both are checked: a counter that logged the comparison and published nothing
// left the dashboard empty while the log said it had run.

type countedRow struct {
	Object         string
	Source, Target int64
}

// publishedRows reads back what one task published, one row per object. The
// registry is process-wide and each of these tests uses a task id of its own,
// which is what keeps them from reading each other's.
func publishedRows(t *testing.T, taskID int) []countedRow {
	t.Helper()

	task := strconv.Itoa(taskID)
	targets := map[string]int64{}
	for _, sample := range metrics.RowCounts.Snapshot(metrics.TargetRows) {
		if sample.Labels["task"] == task {
			targets[sample.Labels["object"]] = int64(sample.Value)
		}
	}

	var out []countedRow
	for _, sample := range metrics.RowCounts.Snapshot(metrics.SourceRows) {
		if sample.Labels["task"] != task {
			continue
		}
		object := sample.Labels["object"]
		out = append(out, countedRow{
			Object: object,
			Source: int64(sample.Value),
			Target: targets[object],
		})
	}
	slices.SortFunc(out, func(a, b countedRow) int { return strings.Compare(a.Object, b.Object) })
	return out
}

func TestTheRedisCounterComparesTheTwoDatabaseSizes(t *testing.T) {
	useMonitoringDB(t)
	logger, out := captureLog()

	source := goredis.NewClient(&goredis.Options{Addr: harness.RedisSource})
	defer source.Close()
	ctx := context.Background()
	if err := source.Set(ctx, "counter:probe", "1", 0).Err(); err != nil {
		t.Fatalf("seed the source: %v", err)
	}
	defer source.Del(ctx, "counter:probe")

	CountAndLogRedis(ctx, config.SyncConfig{
		ID: 9201, Type: "redis",
		SourceConnection: "redis://" + harness.RedisSource + "/0",
		TargetConnection: "redis://" + harness.RedisTarget + "/0",
	}, logger)

	rows := publishedRows(t, 9201)
	// One row whatever the mappings say, because what is measured is the size
	// of each database rather than any one mapping.
	if len(rows) != 1 {
		t.Fatalf("the counter wrote %d monitoring_log rows, want 1", len(rows))
	}
	if rows[0].Source < 1 {
		t.Errorf("the source counted %d keys after one was written", rows[0].Source)
	}
	if rows[0].Source == -1 || rows[0].Target == -1 {
		t.Errorf("a side could not be counted: %+v", rows[0])
	}
	if !strings.Contains(out.String(), "src_row_count") {
		t.Error("the comparison was not logged")
	}
}

// A side that cannot be reached is recorded as -1 rather than not recorded at
// all. Writing no row left the dashboard showing the last successful
// comparison, so an unreachable target looked the same as a matching one.
func TestAnUnreachableTargetIsRecordedAsMinusOne(t *testing.T) {
	useMonitoringDB(t)
	logger, out := captureLog()

	CountAndLogRedis(briefCtx(t), config.SyncConfig{
		ID: 9202, Type: "redis",
		SourceConnection: "redis://" + harness.RedisSource + "/0",
		TargetConnection: "redis://127.0.0.1:1/0",
	}, logger)

	rows := publishedRows(t, 9202)
	if len(rows) != 1 {
		t.Fatalf("an unreachable target wrote %d rows, want 1", len(rows))
	}
	if rows[0].Target != -1 {
		t.Errorf("the unreachable target was recorded as %d, want -1", rows[0].Target)
	}
	// The source was reachable, so its count is real -- the row says which side
	// failed rather than blanking both.
	if rows[0].Source < 0 {
		t.Errorf("the reachable source was recorded as %d", rows[0].Source)
	}
	if !strings.Contains(out.String(), actionCountFailed) {
		t.Errorf("the comparison is not logged as %q: %s", actionCountFailed, out.String())
	}
	if !strings.Contains(out.String(), "Fail to connect to target Redis") {
		t.Error("nothing in the log says the target could not be reached")
	}
}

// Both ends gone is still one row, so a task whose whole comparison stopped
// working is visible rather than absent.
func TestBothEndsUnreachableStillWritesARow(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	CountAndLogRedis(briefCtx(t), config.SyncConfig{
		ID: 9205, Type: "redis",
		SourceConnection: "redis://127.0.0.1:1/0",
		TargetConnection: "redis://127.0.0.1:2/0",
	}, logger)

	rows := publishedRows(t, 9205)
	if len(rows) != 1 {
		t.Fatalf("two unreachable ends wrote %d rows, want 1", len(rows))
	}
	if rows[0].Source != -1 || rows[0].Target != -1 {
		t.Errorf("counted %d/%d, want -1/-1", rows[0].Source, rows[0].Target)
	}
}

func TestTheMySQLCounterComparesRealTables(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	table := strings.ReplaceAll(harness.UniqueName("counted"), "-", "_")
	sourceDSN := fmt.Sprintf("root:root@tcp(%s)/source_db", harness.MySQLSource)
	targetDSN := fmt.Sprintf("root:root@tcp(%s)/target_db", harness.MySQLTarget)
	seedSQLTable(t, "mysql", sourceDSN, table, 4)
	seedSQLTable(t, "mysql", targetDSN, table, 2)

	CountAndLogMySQLOrMariaDB(context.Background(), config.SyncConfig{
		ID: 9203, Type: "mysql",
		SourceConnection: sourceDSN, TargetConnection: targetDSN,
		Mappings: []config.DatabaseMapping{{
			SourceDatabase: "source_db", TargetDatabase: "target_db",
			Tables: []config.TableMapping{{SourceTable: table, TargetTable: table}},
		}},
	}, logger)

	rows := publishedRows(t, 9203)
	if len(rows) != 1 {
		t.Fatalf("the counter wrote %d rows, want 1", len(rows))
	}
	if rows[0].Source != 4 || rows[0].Target != 2 {
		t.Errorf("counted %d/%d, want 4/2", rows[0].Source, rows[0].Target)
	}
}

func TestThePostgresCounterComparesRealTables(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	table := strings.ReplaceAll(harness.UniqueName("counted"), "-", "_")
	sourceDSN := fmt.Sprintf("postgres://root:root@%s/source_db?sslmode=disable", harness.PostgresSource)
	targetDSN := fmt.Sprintf("postgres://root:root@%s/target_db?sslmode=disable", harness.PostgresTarget)
	seedSQLTable(t, "postgres", sourceDSN, table, 3)
	seedSQLTable(t, "postgres", targetDSN, table, 3)

	CountAndLogPostgreSQL(context.Background(), config.SyncConfig{
		ID: 9204, Type: "postgresql",
		SourceConnection: sourceDSN, TargetConnection: targetDSN,
		Mappings: []config.DatabaseMapping{{
			SourceDatabase: "source_db", TargetDatabase: "target_db",
			Tables: []config.TableMapping{{SourceTable: table, TargetTable: table}},
		}},
	}, logger)

	rows := publishedRows(t, 9204)
	if len(rows) != 1 {
		t.Fatalf("the counter wrote %d rows, want 1", len(rows))
	}
	if rows[0].Source != 3 || rows[0].Target != 3 {
		t.Errorf("counted %d/%d, want 3/3", rows[0].Source, rows[0].Target)
	}
}

func TestKeyCountAddsUpEveryMasterOfACluster(t *testing.T) {
	addrs := clusterAddrs(t, "SYNC_REDIS_SOURCE_CLUSTER")
	cluster := goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: addrs})
	defer cluster.Close()
	ctx := context.Background()

	before, _, err := keyCount(ctx, cluster)
	if err != nil {
		t.Fatalf("keyCount: %v", err)
	}

	// Spread over the slot space, so more than one master holds some of them.
	// DBSize asked of one node answers for that node alone.
	const written = 50
	for i := 0; i < written; i++ {
		if err := cluster.Set(ctx, fmt.Sprintf("keycount:%d", i), i, 0).Err(); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	defer func() {
		for i := 0; i < written; i++ {
			cluster.Del(ctx, fmt.Sprintf("keycount:%d", i))
		}
	}()

	after, _, err := keyCount(ctx, cluster)
	if err != nil {
		t.Fatalf("keyCount: %v", err)
	}
	if after-before != written {
		t.Errorf("the cluster counted %d more keys after %d were written, which is "+
			"one node's share rather than the whole cluster", after-before, written)
	}
}

// The bug this had for as long as it existed: DBSize answers for the database
// the connection is on, so a source keeping its data anywhere else read as
// empty. Staging has one, and for a fortnight the comparison reported a source
// of one key against a target of five thousand and called it a difference.
func TestKeyCountAddsUpEveryDatabaseOfAStandaloneServer(t *testing.T) {
	addr := standaloneAddr(t, "SYNC_REDIS_SOURCE")

	zero := goredis.NewClient(&goredis.Options{Addr: addr, DB: 0})
	defer zero.Close()
	third := goredis.NewClient(&goredis.Options{Addr: addr, DB: 3})
	defer third.Close()
	ctx := context.Background()

	before, _, err := keyCount(ctx, zero)
	if err != nil {
		t.Fatalf("keyCount: %v", err)
	}

	// Written to database 3, which the connection is not on.
	const written = 7
	for i := 0; i < written; i++ {
		if err := third.Set(ctx, fmt.Sprintf("elsewhere:%d", i), i, 0).Err(); err != nil {
			t.Fatalf("seed database 3: %v", err)
		}
	}
	defer func() {
		for i := 0; i < written; i++ {
			third.Del(ctx, fmt.Sprintf("elsewhere:%d", i))
		}
	}()

	after, databases, err := keyCount(ctx, zero)
	if err != nil {
		t.Fatalf("keyCount: %v", err)
	}
	if after-before != written {
		t.Errorf("counted %d more keys after %d were written to another database, "+
			"which is the connection's own database rather than the server",
			after-before, written)
	}
	if !slices.Contains(databases, 3) {
		t.Errorf("the databases counted are %v, want database 3 named among them so "+
			"the row says what it counted", databases)
	}
}

// Every task in production replicates a whole database, and the counters looped
// over the configured mappings -- so they compared nothing and wrote no row at
// all. The row-count panel was empty for those tasks since they were created.
func TestAWholeDatabaseMySQLTaskIsStillCounted(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	first := strings.ReplaceAll(harness.UniqueName("whole_a"), "-", "_")
	second := strings.ReplaceAll(harness.UniqueName("whole_b"), "-", "_")
	sourceDSN := fmt.Sprintf("root:root@tcp(%s)/source_db", harness.MySQLSource)
	targetDSN := fmt.Sprintf("root:root@tcp(%s)/target_db", harness.MySQLTarget)
	seedSQLTable(t, "mysql", sourceDSN, first, 3)
	seedSQLTable(t, "mysql", targetDSN, first, 3)
	seedSQLTable(t, "mysql", sourceDSN, second, 5)

	// No Mappings at all, which is what "replicate the whole database" looks
	// like in the stored configuration.
	CountAndLogMySQLOrMariaDB(context.Background(), config.SyncConfig{
		ID: 9206, Type: "mysql",
		SourceConnection: sourceDSN, TargetConnection: targetDSN,
	}, logger)

	rows := publishedRows(t, 9206)
	if len(rows) == 0 {
		t.Fatal("a whole-database task wrote no rows at all")
	}
	byCount := map[int64]int64{}
	for _, row := range rows {
		byCount[row.Source] = row.Target
	}
	if target, ok := byCount[3]; !ok || target != 3 {
		t.Errorf("the matching table was not counted as 3/3: %+v", rows)
	}
	// The second table is only on the source. The count has to say so rather
	// than leave it out.
	if target, ok := byCount[5]; !ok || target != -1 {
		t.Errorf("a table the target lacks was recorded as %v, want -1", target)
	}
}

func TestAWholeDatabaseMongoTaskIsStillCounted(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	database := harness.UniqueName("wholedb")
	seedMongoCollection(t, harness.MongoSource, database, "alpha", 4)
	seedMongoCollection(t, harness.MongoTarget, database, "alpha", 4)
	seedMongoCollection(t, harness.MongoSource, database, "beta", 2)
	seedMongoCollection(t, harness.MongoTarget, database, "beta", 2)

	CountAndLogMongoDB(context.Background(), config.SyncConfig{
		ID: 9207, Type: "mongodb",
		SourceConnection: mongoTestURI(t, harness.MongoSource, database),
		TargetConnection: mongoTestURI(t, harness.MongoTarget, database),
	}, logger)

	rows := publishedRows(t, 9207)
	if len(rows) < 2 {
		t.Fatalf("a whole-database task wrote %d rows, want one per collection", len(rows))
	}
	for _, row := range rows {
		if row.Source != row.Target {
			t.Errorf("a collection seeded identically counted %d/%d", row.Source, row.Target)
		}
	}
}

func TestAWholeSchemaPostgresTaskIsStillCounted(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	table := strings.ReplaceAll(harness.UniqueName("whole_pg"), "-", "_")
	sourceDSN := fmt.Sprintf("postgres://root:root@%s/source_db?sslmode=disable", harness.PostgresSource)
	targetDSN := fmt.Sprintf("postgres://root:root@%s/target_db?sslmode=disable", harness.PostgresTarget)
	seedSQLTable(t, "postgres", sourceDSN, table, 6)
	seedSQLTable(t, "postgres", targetDSN, table, 6)

	CountAndLogPostgreSQL(context.Background(), config.SyncConfig{
		ID: 9208, Type: "postgresql",
		SourceConnection: sourceDSN, TargetConnection: targetDSN,
	}, logger)

	rows := publishedRows(t, 9208)
	if len(rows) == 0 {
		t.Fatal("a whole-schema task wrote no rows at all")
	}
	var found bool
	for _, row := range rows {
		if row.Source == 6 && row.Target == 6 {
			found = true
		}
	}
	if !found {
		t.Errorf("the seeded table was not counted as 6/6: %+v", rows)
	}
}

// Each mapping names a schema, so pairing every configured table with every
// schema would count each one twice.
func TestPostgresPairsStayWithTheirOwnMapping(t *testing.T) {
	mapping := config.DatabaseMapping{
		SourceSchema: "public",
		Tables:       []config.TableMapping{{SourceTable: "orders"}},
	}
	pairs, err := postgresPairs(context.Background(), mapping, nil, "public")
	if err != nil {
		t.Fatalf("postgresPairs: %v", err)
	}
	if len(pairs) != 1 || pairs[0].Source != "orders" || pairs[0].Target != "orders" {
		t.Errorf("configured pairs came back as %+v", pairs)
	}
}

// Every table in a pass is reported, not just the first: a task replicating a
// whole database compares every table it holds.
func TestEveryTableOfAPassIsReported(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	first := strings.ReplaceAll(harness.UniqueName("once_a"), "-", "_")
	second := strings.ReplaceAll(harness.UniqueName("once_b"), "-", "_")
	sourceDSN := fmt.Sprintf("root:root@tcp(%s)/source_db", harness.MySQLSource)
	targetDSN := fmt.Sprintf("root:root@tcp(%s)/target_db", harness.MySQLTarget)
	for _, table := range []string{first, second} {
		seedSQLTable(t, "mysql", sourceDSN, table, 2)
		seedSQLTable(t, "mysql", targetDSN, table, 2)
	}

	CountAndLogMySQLOrMariaDB(context.Background(), config.SyncConfig{
		ID: 9209, Type: "mysql",
		SourceConnection: sourceDSN, TargetConnection: targetDSN,
		Mappings: []config.DatabaseMapping{{Tables: []config.TableMapping{
			{SourceTable: first}, {SourceTable: second},
		}}},
	}, logger)

	rows := publishedRows(t, 9209)
	if len(rows) != 2 {
		t.Fatalf("a two-table pass wrote %d rows, want 2", len(rows))
	}
	for _, row := range rows {
		if row.Source != 2 || row.Target != 2 {
			t.Errorf("counted %d/%d, want 2/2", row.Source, row.Target)
		}
	}
}

// A control database that cannot be opened must not stop the comparison: the
// numbers still reach the log, they are simply not kept.
func TestAPassStillMeasuresWhenItCannotRecord(t *testing.T) {
	emptyDB(t)
	logger, out := captureLog()

	table := strings.ReplaceAll(harness.UniqueName("norecord"), "-", "_")
	sourceDSN := fmt.Sprintf("root:root@tcp(%s)/source_db", harness.MySQLSource)
	targetDSN := fmt.Sprintf("root:root@tcp(%s)/target_db", harness.MySQLTarget)
	seedSQLTable(t, "mysql", sourceDSN, table, 3)
	seedSQLTable(t, "mysql", targetDSN, table, 3)

	CountAndLogMySQLOrMariaDB(context.Background(), config.SyncConfig{
		ID: 9210, Type: "mysql",
		SourceConnection: sourceDSN, TargetConnection: targetDSN,
		Mappings: []config.DatabaseMapping{{Tables: []config.TableMapping{{SourceTable: table}}}},
	}, logger)

	if !strings.Contains(out.String(), "src_row_count=3") {
		t.Errorf("the comparison was not logged: %s", out.String())
	}
}

// What sync keeps on a target is not replicated data: a slot marker per slot
// the task has written and a position key per shard. Counted as data they
// showed as a difference for ever -- fifteen thousand keys on a task whose two
// ends held exactly the same twenty thousand.
func TestTheToolsOwnKeysAreNotCountedAsData(t *testing.T) {
	addr := standaloneAddr(t, "SYNC_REDIS_TARGET")
	client := goredis.NewClient(&goredis.Options{Addr: addr, DB: 11})
	defer client.Close()
	ctx := context.Background()

	// The whole server: keyCount counts every database that holds keys, which
	// is what the comparison compares, so one database's worth is not the
	// number under test.
	if err := client.FlushAll(ctx).Err(); err != nil {
		t.Fatalf("empty the test server: %v", err)
	}
	t.Cleanup(func() { _ = client.FlushAll(context.Background()).Err() })

	for i := 0; i < 5; i++ {
		if err := client.Set(ctx, fmt.Sprintf("data:%d", i), i, 0).Err(); err != nil {
			t.Fatalf("seed data: %v", err)
		}
	}
	// A marker and a position key, named as the replication side names them.
	for _, own := range []string{"{aaa}:__off:42", "__sync:pos:42:0-5460"} {
		if err := client.Set(ctx, own, "x", 0).Err(); err != nil {
			t.Fatalf("seed bookkeeping: %v", err)
		}
	}

	own, err := countOwnKeys(ctx, client)
	if err != nil {
		t.Fatalf("countOwnKeys: %v", err)
	}
	if own != 2 {
		t.Errorf("counted %d of this tool's own keys, want 2", own)
	}

	total, _, err := keyCount(ctx, client)
	if err != nil {
		t.Fatalf("keyCount: %v", err)
	}
	if total-own != 5 {
		t.Errorf("the target holds %d keys of which %d are this tool's, leaving %d; "+
			"want the 5 that were replicated", total, own, total-own)
	}
}

// seedCompanies writes three documents of company 1 and two of company 2, each
// created inside the given day.
func seedCompanies(t *testing.T, endpoint, database, collection string, day time.Time) {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(mongoTestURI(t, endpoint, database)))
	if err != nil {
		t.Fatalf("connect to %s: %v", endpoint, err)
	}
	t.Cleanup(func() {
		_ = client.Database(database).Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	var docs []interface{}
	for i, company := range []int{1, 1, 1, 2, 2} {
		docs = append(docs, bson.M{"_id": i, "companyId": company,
			"created_at": day.Add(time.Duration(i+1) * time.Hour)})
	}
	if _, err := client.Database(database).Collection(collection).InsertMany(t.Context(), docs); err != nil {
		t.Fatalf("seed %s.%s: %v", database, collection, err)
	}
}

// A renamed target counted without its query is the whole collection, published
// as an exact count beside the source's filtered one.
func TestARenamedCollectionIsCountedWithItsQuery(t *testing.T) {
	useMonitoringDB(t)
	logger, out := captureLog()

	database := harness.UniqueName("renamed")
	seedCompanies(t, harness.MongoSource, database, "orders", time.Now())
	seedCompanies(t, harness.MongoTarget, database, "orders_dr", time.Now())

	id := harness.UniqueTaskID()
	CountAndLogMongoDB(context.Background(), config.SyncConfig{
		ID: id, Type: "mongodb",
		SourceConnection: mongoTestURI(t, harness.MongoSource, database),
		TargetConnection: mongoTestURI(t, harness.MongoTarget, database),
		Mappings: []config.DatabaseMapping{{Tables: []config.TableMapping{{
			SourceTable: "orders", TargetTable: "orders_dr",
			CountQuery: map[string]interface{}{"conditions": []map[string]interface{}{
				{"table": "orders", "field": "companyId", "operator": "=", "value": "1"},
				{"table": "orders", "field": "mail", "operator": "!=", "value": "someone@example.com"},
			}},
		}}}},
	}, logger)

	if strings.Contains(out.String(), "someone@") {
		t.Errorf("the log holds a text that is counted by: %s", out.String())
	}
	rows := publishedRows(t, id)
	if len(rows) != 1 || rows[0].Source != 3 || rows[0].Target != 3 {
		t.Errorf("counted %+v, want orders at 3/3", rows)
	}
}

// What a server is doing is what every client asks of it, values and all.
func TestTheListOfChangeStreamsDoesNotRepeatWhatClientsAskFor(t *testing.T) {
	database := harness.UniqueName("streams")
	seedMongoCollection(t, harness.MongoSource, database, "orders", 1)
	client, err := mongo.Connect(options.Client().ApplyURI(mongoTestURI(t, harness.MongoSource, database)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	t.Cleanup(func() { cancel(); <-ended; _ = client.Disconnect(context.Background()) })
	stream, err := client.Database(database).Collection("orders").Watch(ctx,
		bson.A{bson.M{"$match": bson.M{"fullDocument.mail": "someone@example.com"}}})
	if err != nil {
		t.Fatal(err)
	}
	go func() { defer close(ended); stream.Next(ctx) }()

	var logged bytes.Buffer
	previous, level := logrus.StandardLogger().Out, logrus.GetLevel()
	logrus.SetOutput(&logged)
	logrus.SetLevel(logrus.DebugLevel)
	t.Cleanup(func() { logrus.SetOutput(previous); logrus.SetLevel(level) })
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		doing, err := client.Database("admin").RunCommand(context.Background(),
			bson.D{{Key: "currentOp", Value: 1}, {Key: "active", Value: true}}).Raw()
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(doing.String(), "someone@example.com") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the server does not say what the stream asks for: %s", doing)
		}
	}
	if _, _, err := getMongoDBActiveChangeStreams(context.Background(), client); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logged.String(), "someone@example.com") {
		t.Errorf("the log holds what a client asked for: %s", logged.String())
	}
}

// The daily summary compares a renamed target on the same terms as its source,
// and one whose name was left out under the name of its source.
func TestTheDailySummaryCountsBothCollectionsWithTheirQuery(t *testing.T) {
	for _, target := range []string{"orders_dr", ""} {
		t.Run("target "+target, func(t *testing.T) { dailySummaryCounts(t, target) })
	}
}

func dailySummaryCounts(t *testing.T, target string) {
	useMonitoringDB(t)
	logger, out := captureLog()

	jst, err := time.LoadLocation("Asia/Tokyo")
	if err != nil {
		t.Fatalf("load JST: %v", err)
	}
	start := time.Date(2026, 1, 10, 0, 0, 0, 0, jst)
	end := time.Date(2026, 1, 10, 23, 59, 59, 999999999, jst)
	database := harness.UniqueName("renamed_daily")
	seedCompanies(t, harness.MongoSource, database, "orders", start)
	seedCompanies(t, harness.MongoTarget, database, cmp.Or(target, "orders"), start)

	LogYesterdayMongoDBVolume(context.Background(), config.SyncConfig{
		ID: harness.UniqueTaskID(), Type: "mongodb",
		SourceConnection: mongoTestURI(t, harness.MongoSource, database),
		TargetConnection: mongoTestURI(t, harness.MongoTarget, database),
		Mappings: []config.DatabaseMapping{{Tables: []config.TableMapping{{
			SourceTable: "orders", TargetTable: target,
			CountQuery: map[string]interface{}{"conditions": []map[string]interface{}{
				{"table": "orders", "field": "companyId", "operator": "=", "value": "1"},
				{"table": "orders", "field": "mail", "operator": "!=", "value": "someone@example.com"},
				{"table": "orders", "field": "created_at", "operator": "dateRange", "value": "daily"},
			}},
		}}}},
	}, logger, start, end)

	text := out.String()
	if strings.Contains(text, "someone@") || !strings.Contains(text, "mail != ") {
		t.Errorf("the log holds a text that is counted by, or not the field: %s", text)
	}
	if !strings.Contains(text, "src_yesterday_count=3") || !strings.Contains(text, "tgt_yesterday_count=3") {
		t.Errorf("the summary did not count 3 on both ends: %s", text)
	}
}

// pgSchema creates a schema of its own on one end and drops it afterwards.
func pgSchema(t *testing.T, dataSource, schema string, statements ...string) {
	t.Helper()
	db, err := sql.Open("postgres", dataSource)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(`DROP SCHEMA IF EXISTS "` + schema + `" CASCADE`)
		_ = db.Close()
	})
	for _, statement := range append([]string{`CREATE SCHEMA "` + schema + `"`}, statements...) {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

// PostgreSQL folds an unquoted name, so a table created as "Orders" -- as an ORM
// creates it -- could not be counted while replication copied it.
func TestAMixedCaseTableIsCounted(t *testing.T) {
	useMonitoringDB(t)
	logger, _ := captureLog()

	schema := harness.UniqueName("mixed")
	sourceDSN := fmt.Sprintf("postgres://root:root@%s/source_db?sslmode=disable", harness.PostgresSource)
	targetDSN := fmt.Sprintf("postgres://root:root@%s/target_db?sslmode=disable", harness.PostgresTarget)
	pgSchema(t, sourceDSN, schema, `CREATE TABLE "`+schema+`"."Orders" (id INT PRIMARY KEY)`,
		`INSERT INTO "`+schema+`"."Orders" VALUES (1), (2), (3)`)
	pgSchema(t, targetDSN, schema, `CREATE TABLE "`+schema+`"."Orders" (id INT PRIMARY KEY)`,
		`INSERT INTO "`+schema+`"."Orders" VALUES (1), (2)`)

	id := harness.UniqueTaskID()
	CountAndLogPostgreSQL(context.Background(), config.SyncConfig{
		ID: id, Type: "postgresql",
		SourceConnection: sourceDSN, TargetConnection: targetDSN,
		Mappings: []config.DatabaseMapping{{SourceSchema: schema, TargetSchema: schema}},
	}, logger)

	rows := publishedRows(t, id)
	if len(rows) != 1 || rows[0].Object != "Orders" || rows[0].Source != 3 || rows[0].Target != 2 {
		t.Errorf("counted %+v, want Orders at 3/2", rows)
	}
}
