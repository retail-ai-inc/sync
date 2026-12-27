package infra

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/sqlite"
	"github.com/retail-ai-inc/sync/internal/platform/sqlite/sqlitetest"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/mattn/go-sqlite3"
	"github.com/retail-ai-inc/sync/internal/monitoring/domain"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
)

// useMonitoringDB points the package at a throwaway SQLite file carrying the
// changestream_statistics schema, so the writers can be exercised without
// touching the database tracked in this repository.
func useMonitoringDB(t *testing.T) *sql.DB {
	t.Helper()

	path := filepath.Join(t.TempDir(), "sync.db")
	t.Setenv("SYNC_DB_PATH", path)

	// Through the real opener, which carries the whole schema and creates it
	// only when it is missing — rather than a copy kept here that can drift from
	// it, and that a background goroutine racing to the same path turns into
	// "table already exists".
	conn, err := sqlite.OpenSQLiteDB()
	if err != nil {
		t.Fatalf("open temp sqlite: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// emptyDB points the package at a SQLite file with no tables, so the writers
// hit a missing-table error.
func emptyDB(t *testing.T) {
	t.Helper()
	sqlitetest.Tableless(t)
}

type statsRow struct {
	Received, Executed, Pending, Errors int
	Inserted, Updated, Deleted          int
	LastUpdated                         string
}

func readStats(t *testing.T, conn *sql.DB, taskID int, collection string) (statsRow, bool) {
	t.Helper()

	var r statsRow
	err := conn.QueryRow(`
		SELECT received, executed, pending, errors, inserted, updated, deleted, last_updated
		FROM changestream_statistics WHERE task_id = ? AND collection_name = ?`,
		taskID, collection).Scan(&r.Received, &r.Executed, &r.Pending, &r.Errors,
		&r.Inserted, &r.Updated, &r.Deleted, &r.LastUpdated)
	if err == sql.ErrNoRows {
		return r, false
	}
	if err != nil {
		t.Fatalf("read stats: %v", err)
	}
	return r, true
}

func countRows(t *testing.T, conn *sql.DB, table string) int {
	t.Helper()

	var n int
	if err := conn.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func TestGetRowCountWithContext(t *testing.T) {
	conn := useMonitoringDB(t)
	if _, err := conn.Exec(`INSERT INTO changestream_statistics (task_id, collection_name)
		VALUES (1, 'db.orders'), (1, 'db.items')`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	got, err := getRowCountWithContext(t.Context(), conn, "changestream_statistics")
	if err != nil {
		t.Fatalf("getRowCountWithContext: %v", err)
	}
	if got != 2 {
		t.Errorf("getRowCountWithContext = %d, want 2", got)
	}

	got, err = getRowCountWithContext(t.Context(), conn, "audit_log")
	if err != nil {
		t.Fatalf("getRowCountWithContext: %v", err)
	}
	if got != 0 {
		t.Errorf("getRowCountWithContext on an empty table = %d, want 0", got)
	}
}

// Every failure used to be flattened into -1 and returned as a count, so a
// missing table, a permission that was not granted, a dropped connection and a
// cancelled context were indistinguishable from each other and, once stored,
// from real data.
func TestAFailureToCountIsNotACount(t *testing.T) {
	conn := useMonitoringDB(t)

	if _, err := getRowCountWithContext(t.Context(), conn, "no_such_table"); err == nil {
		t.Error("counting a missing table reported no error")
	}

	cancelled, cancelNow := context.WithCancel(t.Context())
	cancelNow()
	if _, err := getRowCountWithContext(cancelled, conn, "changestream_statistics"); err == nil {
		t.Error("counting with a cancelled context reported no error")
	}
}

// A failed measurement is reported under an action of its own — the counts are
// still published, so the dashboard does not go on showing the last good
// figures as though they were current, but -1 is no longer something a reader
// has to guess about.
func TestAFailedMeasurementIsMarkedAsOne(t *testing.T) {
	if got := rowCountAction(true, true); got != actionRowCount {
		t.Errorf("action for two good counts = %q, want %q", got, actionRowCount)
	}
	for name, args := range map[string][2]bool{
		"source failed": {false, true},
		"target failed": {true, false},
		"both failed":   {false, false},
	} {
		if got := rowCountAction(args[0], args[1]); got != actionCountFailed {
			t.Errorf("action when the %s = %q, want %q", name, got, actionCountFailed)
		}
	}

	labels := metrics.Labels{"task": "7", "engine": "mysql", "object": "orders", "method": methodExact}
	t.Cleanup(func() { metrics.ForgetRowCounts(labels) })
	publishRowCounts(7, "mysql", "src", "orders", -1, -1, actionCountFailed, methodExact)

	if !published(t, labels) {
		t.Error("a failed measurement was not published, so the last good figures " +
			"stay on the dashboard looking current")
	}
}

// The name was interpolated straight into the SQL text, unquoted and
// unchecked, and it runs against both the source and the target.
func TestATableNameThatIsNotOneIsRefused(t *testing.T) {
	conn := useMonitoringDB(t)
	if _, err := conn.Exec(`INSERT INTO changestream_statistics (task_id, collection_name)
		VALUES (1, 'a'), (1, 'b'), (1, 'c')`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	for _, name := range []string{
		"changestream_statistics WHERE task_id = 1",
		"changestream_statistics; DROP TABLE changestream_statistics",
		`changestream_statistics"`,
		"",
		"a.b.c",
	} {
		if got, err := getRowCountWithContext(t.Context(), conn, name); err == nil {
			t.Errorf("the table name %q was accepted and counted %d", name, got)
		}
	}

	// A qualified name is still a name.
	if _, err := getRowCountWithContext(t.Context(), conn, "main.changestream_statistics"); err != nil {
		t.Errorf("a schema-qualified name was refused: %v", err)
	}
}

func TestStoreChangeStreamStatisticsUpserts(t *testing.T) {
	conn := useMonitoringDB(t)

	streams := map[string]*domain.ChangeStreamInfo{
		"source_db.orders": {
			SyncTaskID: 1, Active: true,
			ReceivedEvents: 100, ExecutedEvents: 90, ErrorCount: 2,
			InsertedCount: 50, UpdatedCount: 30, DeletedCount: 10,
		},
	}

	if err := StoreChangeStreamStatistics(1, streams); err != nil {
		t.Fatalf("StoreChangeStreamStatistics: %v", err)
	}

	got, ok := readStats(t, conn, 1, "source_db.orders")
	if !ok {
		t.Fatal("no row was written")
	}
	want := statsRow{Received: 100, Executed: 90, Pending: 10, Errors: 2, Inserted: 50, Updated: 30, Deleted: 10}
	if got.Received != want.Received || got.Executed != want.Executed || got.Pending != want.Pending ||
		got.Errors != want.Errors || got.Inserted != want.Inserted || got.Updated != want.Updated ||
		got.Deleted != want.Deleted {
		t.Errorf("row = %+v, want %+v", got, want)
	}

	// A second call for the same collection updates in place.
	streams["source_db.orders"].ReceivedEvents = 200
	streams["source_db.orders"].ExecutedEvents = 200
	if err := StoreChangeStreamStatistics(1, streams); err != nil {
		t.Fatalf("second store: %v", err)
	}

	if n := countRows(t, conn, "changestream_statistics"); n != 1 {
		t.Errorf("changestream_statistics holds %d rows, want 1 after an upsert", n)
	}
	got, _ = readStats(t, conn, 1, "source_db.orders")
	if got.Received != 200 || got.Executed != 200 || got.Pending != 0 {
		t.Errorf("after the upsert row = %+v, want received/executed 200 and pending 0", got)
	}
}

func TestStoreChangeStreamStatisticsClampsPendingAtZero(t *testing.T) {
	conn := useMonitoringDB(t)

	// More executed than received: the syncer counts these independently, so
	// the difference can go negative.
	streams := map[string]*domain.ChangeStreamInfo{
		"db.coll": {SyncTaskID: 1, Active: true, ReceivedEvents: 5, ExecutedEvents: 9},
	}
	if err := StoreChangeStreamStatistics(1, streams); err != nil {
		t.Fatalf("StoreChangeStreamStatistics: %v", err)
	}

	got, _ := readStats(t, conn, 1, "db.coll")
	if got.Pending != 0 {
		t.Errorf("pending = %d, want 0", got.Pending)
	}
}

// An inactive stream was skipped rather than written, so a collection whose
// change stream had died kept its last numbers forever and the table could not
// distinguish "no events since the last cycle" from "this stopped and nobody
// noticed".
func TestAStreamThatStoppedIsStillRecorded(t *testing.T) {
	conn := useMonitoringDB(t)

	stream := &domain.ChangeStreamInfo{SyncTaskID: 1, Active: true, ReceivedEvents: 100, ExecutedEvents: 100}
	streams := map[string]*domain.ChangeStreamInfo{"db.coll": stream}

	if err := StoreChangeStreamStatistics(1, streams); err != nil {
		t.Fatalf("first store: %v", err)
	}

	stream.Active = false
	stream.ReceivedEvents = 500
	if err := StoreChangeStreamStatistics(1, streams); err != nil {
		t.Fatalf("second store: %v", err)
	}

	got, ok := readStats(t, conn, 1, "db.coll")
	if !ok {
		t.Fatal("the row was removed")
	}
	if got.Received != 500 {
		t.Errorf("received = %d, want the figures the stream last reported", got.Received)
	}
}

// TestTheFiguresComeFromTheReplicationCounters covers where the statistics are
// built from.
func TestTheFiguresComeFromTheReplicationCounters(t *testing.T) {
	conn := useMonitoringDB(t)

	labels := metrics.Labels{
		"task": "1", "engine": "mongodb", "collection": "orders", "source": "tokyo:27017",
	}
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	metrics.Applied(labels, 12)
	metrics.Failed(labels, 3)

	streams := changeStreamActivity(1)
	if len(streams) != 1 {
		t.Fatalf("%d streams were reported, want the one the counters name: %v", len(streams), streams)
	}

	if err := StoreChangeStreamStatistics(1, streams); err != nil {
		t.Fatalf("StoreChangeStreamStatistics: %v", err)
	}

	got, ok := readStats(t, conn, 1, "tokyo:27017.orders")
	if !ok {
		t.Fatalf("no row was written for the collection: %v", streams)
	}
	if got.Executed != 12 {
		t.Errorf("executed = %d, want 12", got.Executed)
	}
	if got.Errors != 3 {
		t.Errorf("errors = %d, want 3", got.Errors)
	}
}

// A task that was of another kind before left the word of that kind behind that
// it is not running.
func TestAStreamIsActiveByWhatItsTaskSaysNow(t *testing.T) {
	now := metrics.Labels{"task": "9201", "engine": "mongodb"}
	before := metrics.Labels{"task": "9201", "engine": "mysql-mongodb"}
	orders := metrics.Labels{"task": "9201", "engine": "mongodb", "collection": "orders", "source": "shop"}
	t.Cleanup(func() {
		for _, labels := range []metrics.Labels{now, before, orders} {
			metrics.Default.Forget(labels)
		}
	})
	metrics.Applied(orders, 5)
	for _, running := range []bool{true, false} {
		metrics.SetTaskUp(now, running)
		metrics.SetTaskUp(before, !running)
		if stream := changeStreamActivity(9201)["shop.orders"]; stream == nil || stream.Active != running {
			t.Errorf("the stream is shown as %+v, want active to be %v", stream, running)
		}
	}
}

// TestATaskWithNoActivityWritesNothing is the other half: a task whose syncers
// have recorded nothing has no streams to report, and inventing rows of zeroes
// for it is what made the old table so misleading.
func TestATaskWithNoActivityWritesNothing(t *testing.T) {
	conn := useMonitoringDB(t)

	empty := changeStreamActivity(4242)
	if len(empty) != 0 {
		t.Fatalf("%d streams were reported for a task with no counters", len(empty))
	}
	if err := StoreChangeStreamStatistics(4242, empty); err != nil {
		t.Fatalf("StoreChangeStreamStatistics: %v", err)
	}
	if n := countRows(t, conn, "changestream_statistics"); n != 0 {
		t.Errorf("%d rows were written for a task with no activity", n)
	}
}

func TestStoreChangeStreamStatisticsReportsAMissingTable(t *testing.T) {
	emptyDB(t)

	streams := map[string]*domain.ChangeStreamInfo{
		"db.coll": {SyncTaskID: 1, Active: true, ReceivedEvents: 1, ExecutedEvents: 1},
	}
	err := StoreChangeStreamStatistics(1, streams)

	if err == nil {
		t.Fatal("StoreChangeStreamStatistics() = nil with no changestream_statistics table")
	}
}

func TestStoreChangeStreamStatisticsSeparatesTasks(t *testing.T) {
	conn := useMonitoringDB(t)

	for _, taskID := range []int{1, 2} {
		streams := map[string]*domain.ChangeStreamInfo{
			"db.coll": {SyncTaskID: taskID, Active: true, ReceivedEvents: taskID * 10, ExecutedEvents: taskID * 10},
		}
		if err := StoreChangeStreamStatistics(taskID, streams); err != nil {
			t.Fatalf("store for task %d: %v", taskID, err)
		}
	}

	if n := countRows(t, conn, "changestream_statistics"); n != 2 {
		t.Errorf("changestream_statistics holds %d rows, want one per task", n)
	}
	for _, taskID := range []int{1, 2} {
		got, ok := readStats(t, conn, taskID, "db.coll")
		if !ok {
			t.Fatalf("no row for task %d", taskID)
		}
		if got.Received != taskID*10 {
			t.Errorf("task %d received = %d, want %d", taskID, got.Received, taskID*10)
		}
	}
}

func TestResetDailyStatisticsIsANoOpWithNoRecords(t *testing.T) {
	conn := useMonitoringDB(t)

	tx, err := conn.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := resetDailyStatisticsIfNeeded(tx, 1); err != nil {
		t.Errorf("resetDailyStatisticsIfNeeded on an empty table = %v", err)
	}
}

func TestResetDailyStatisticsClearsYesterdaysCounters(t *testing.T) {
	conn := useMonitoringDB(t)

	// A row last updated two days ago, in the CURRENT_TIMESTAMP (UTC) format
	// the writer uses.
	twoDaysAgo := time.Now().UTC().AddDate(0, 0, -2).Format("2006-01-02 15:04:05")
	if _, err := conn.Exec(`
		INSERT INTO changestream_statistics
			(task_id, collection_name, received, executed, pending, errors, inserted, updated, deleted, last_updated)
		VALUES (1, 'db.coll', 500, 480, 20, 3, 200, 200, 80, ?)`, twoDaysAgo); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := conn.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := resetDailyStatisticsIfNeeded(tx, 1); err != nil {
		t.Fatalf("resetDailyStatisticsIfNeeded: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	got, ok := readStats(t, conn, 1, "db.coll")
	if !ok {
		t.Fatal("the row was deleted rather than reset")
	}
	if got.Received != 0 || got.Executed != 0 || got.Pending != 0 || got.Errors != 0 ||
		got.Inserted != 0 || got.Updated != 0 || got.Deleted != 0 {
		t.Errorf("row = %+v, want every counter zeroed", got)
	}
}

func TestResetDailyStatisticsLeavesTodaysCountersAlone(t *testing.T) {
	conn := useMonitoringDB(t)

	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	if _, err := conn.Exec(`
		INSERT INTO changestream_statistics
			(task_id, collection_name, received, executed, last_updated)
		VALUES (1, 'db.coll', 77, 70, ?)`, now); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx, err := conn.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := resetDailyStatisticsIfNeeded(tx, 1); err != nil {
		t.Fatalf("resetDailyStatisticsIfNeeded: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	got, _ := readStats(t, conn, 1, "db.coll")
	if got.Received != 77 || got.Executed != 70 {
		t.Errorf("row = %+v, want the counters untouched", got)
	}
}

func TestResetDailyStatisticsOnlyTouchesItsOwnTask(t *testing.T) {
	conn := useMonitoringDB(t)

	twoDaysAgo := time.Now().UTC().AddDate(0, 0, -2).Format("2006-01-02 15:04:05")
	for _, taskID := range []int{1, 2} {
		if _, err := conn.Exec(`
			INSERT INTO changestream_statistics
				(task_id, collection_name, received, executed, last_updated)
			VALUES (?, 'db.coll', 100, 100, ?)`, taskID, twoDaysAgo); err != nil {
			t.Fatalf("seed task %d: %v", taskID, err)
		}
	}

	tx, err := conn.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := resetDailyStatisticsIfNeeded(tx, 1); err != nil {
		t.Fatalf("resetDailyStatisticsIfNeeded: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	if got, _ := readStats(t, conn, 1, "db.coll"); got.Received != 0 {
		t.Errorf("task 1 received = %d, want 0", got.Received)
	}
	if got, _ := readStats(t, conn, 2, "db.coll"); got.Received != 100 {
		t.Errorf("task 2 received = %d, want it left alone", got.Received)
	}
}

// TestATimestampInAnotherLayoutDoesNotStopTheStatistics covers a stored value
// the writer does not produce — a hand edit, or a row from an older schema.
func TestATimestampInAnotherLayoutDoesNotStopTheStatistics(t *testing.T) {
	conn := useMonitoringDB(t)

	if _, err := conn.Exec(`
		INSERT INTO changestream_statistics
			(task_id, collection_name, received, last_updated)
		VALUES (1, 'db.coll', 5, '2026-08-19T00:00:00Z')`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	streams := map[string]*domain.ChangeStreamInfo{
		"db.coll": {SyncTaskID: 1, Active: true, ReceivedEvents: 999, ExecutedEvents: 999},
	}
	if err := StoreChangeStreamStatistics(1, streams); err != nil {
		t.Fatalf("StoreChangeStreamStatistics: %v", err)
	}

	got, _ := readStats(t, conn, 1, "db.coll")
	if got.Received != 999 {
		t.Errorf("received = %d, want the figures just reported", got.Received)
	}
}

// TestAnUnreadableTimestampIsStillNotSilent is the other half: it is written
// down, because a timestamp nothing here wrote means somebody or something has
// been editing the table.
func TestAnUnreadableTimestampIsStillNotSilent(t *testing.T) {
	if _, err := parseStoredTime("not a time at all"); err == nil {
		t.Error("parseStoredTime accepted a value that is not a timestamp")
	}
	for _, layout := range []string{
		"2026-08-19 00:00:00",
		"2026-08-19T00:00:00Z",
		"2026-08-19 00:00:00.123456",
	} {
		if _, err := parseStoredTime(layout); err != nil {
			t.Errorf("parseStoredTime(%q) = %v", layout, err)
		}
	}
}
