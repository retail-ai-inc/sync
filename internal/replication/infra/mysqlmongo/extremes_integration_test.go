//go:build integration

package mysqlmongo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
	"github.com/retail-ai-inc/sync/internal/replication/infra/ddlack"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mongodb"
	"github.com/retail-ai-inc/sync/test/harness"
)

// What can happen on the source, or to this process, that would leave the two
// sides apart with nothing to say so. Each of these did.

func (p *pair) store() *checkpoint.MongoStore {
	return &checkpoint.MongoStore{Database: p.target, TaskID: p.cfg.ID}
}

// started runs the task until it is past its first copy.
func (p *pair) started(t *testing.T) (said *lines, stop func()) {
	t.Helper()

	said, stop = p.keepRunning(t)
	p.eventuallyMatches(t)
	harness.Eventually(t, converges, func() error {
		position, err := p.store().Load(context.Background(), "")
		if err == nil && position == "" {
			err = errors.New("no position is recorded yet")
		}
		return err
	})
	return said, stop
}

// once runs the task a single time, and reports what it says and how it ends.
func (p *pair) once(t *testing.T) (said *lines, ended <-chan error) {
	t.Helper()

	said = &lines{}
	logger := logrus.New()
	logger.SetOutput(said)
	ctx, cancel := context.WithCancel(context.Background())
	result, over := make(chan error, 1), make(chan struct{})
	go func() {
		defer close(over)
		result <- NewSyncer(p.cfg, logger).Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-over
	})
	return said, result
}

// recorded is what is stored for the task under a key.
func (p *pair) recorded(t *testing.T, key string) string {
	t.Helper()

	payload, err := p.store().Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// endsReplaced waits for a run to end because another one has taken its task.
func endsReplaced(t *testing.T, ended <-chan error) {
	t.Helper()

	select {
	case err := <-ended:
		if !errors.Is(err, errReplaced) {
			t.Errorf("err = %v, want it to say it was replaced", err)
		}
	case <-time.After(converges):
		t.Fatal("the run that was replaced goes on")
	}
}

// session runs statements on one connection of their own.
func (p *pair) session(t *testing.T, statements ...string) {
	t.Helper()

	db := openSource(t) // closed with the settings made on it
	db.SetMaxOpenConns(1)
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

// Rows written under three shapes of the table wait for a task that was down.
func TestRowsAreReadInTheShapeTheyWereWrittenIn(t *testing.T) {
	p := newPair(t, ledger, nil)
	p.insert(t, "2026-01-01", 1, 10)
	_, stop := p.started(t)
	stop()

	p.insert(t, "2026-01-01", 11, 5)
	p.exec(t, "ALTER TABLE "+p.table+" MODIFY Direction enum('CREDIT','DEBIT') NOT NULL")
	p.insert(t, "2026-01-01", 21, 5)
	p.exec(t, "ALTER TABLE "+p.table+" ADD COLUMN Shard tinyint unsigned NOT NULL DEFAULT 200 FIRST")
	p.settle(t, "Id IN (3, 12, 17)")
	p.exec(t, "ALTER TABLE "+p.table+" ADD COLUMN Memo varchar(20) AFTER Id, MODIFY Direction enum('X','DEBIT','CREDIT') NOT NULL")
	p.insert(t, "2026-01-02", 31, 5)

	_, stop = p.keepRunning(t)
	p.eventuallyMatches(t)
	var doc bson.M
	if err := p.collection.FindOne(context.Background(), bson.M{"Id": int64(12)}).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if doc["Shard"] != int64(200) {
		t.Errorf("Shard = %v, want what the row was given with the column", doc["Shard"])
	}

	// And once more from the position that was stored with the last shape.
	stop()
	p.insert(t, "2026-01-02", 41, 5)
	p.keepRunning(t)
	p.eventuallyMatches(t)
}

func TestRowsDeletedBeforeTheCopyReachesThemAreKept(t *testing.T) {
	smallCopies(t, 20)
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 2000)
	p.insert(t, "2026-01-02", 2001, 1000)
	want := p.sourceText(t)

	_, stop := p.keepRunning(t)
	p.reaches(t, 100)
	p.exec(t, "DELETE FROM "+p.table+" WHERE BookedOn = '2026-01-02'")
	stop()
	if n := p.count(t); n > 2000 {
		t.Fatalf("%d rows were copied before the delete, so nothing was tested", n)
	}

	p.keepRunning(t)
	harness.Eventually(t, converges, func() error {
		got, err := p.targetText(t)
		if err != nil {
			return err
		}
		return differs(want, got)
	})
}

func (p *pair) reaches(t *testing.T, n int) {
	t.Helper()

	harness.Eventually(t, converges, func() error {
		if have := p.count(t); have < n {
			return fmt.Errorf("%d documents so far", have)
		}
		return nil
	})
}

func TestPartitionsReorganizedDuringTheCopyLoseNothing(t *testing.T) {
	smallCopies(t, 20)
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 300)
	p.insert(t, "2026-01-02", 301, 2000)
	p.keepRunning(t)
	p.reaches(t, 400)
	p.exec(t, "ALTER TABLE "+p.table+" REORGANIZE PARTITION p01_01, p01_02 INTO (PARTITION p01_01 VALUES IN (101,102))")
	if n := p.count(t); n >= 2300 {
		t.Fatal("the copy finished first, so nothing was tested")
	}
	p.eventuallyMatches(t)
}

func TestASourceTransactionLargerThanOneOnTheTargetArrivesWhole(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 10)
	p.started(t)
	p.insert(t, "2026-01-02", 11, 2*writesPerTransaction+500)
	p.settle(t, "Id > 5")
	p.eventuallyMatches(t)
}

func TestAProcessThatWasReplacedStopsWriting(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 10)
	_, ended := p.once(t)
	p.eventuallyMatches(t)
	time.Sleep(time.Second)

	p.keepRunning(t)
	time.Sleep(2 * time.Second)
	p.insert(t, "2026-01-02", 11, 10)
	endsReplaced(t, ended)
	p.settle(t, "Id > 0")
	p.eventuallyMatches(t)
}

// How far a run has got is recorded where the next one looks for it. A run that
// has been replaced must not write there either, and finds out by trying to.
func TestOnlyTheRunThatHasTheTaskRecordsItsProgress(t *testing.T) {
	ctx := context.Background()
	p := newPair(t, ledger, nil)
	alive, replaced, err := takeOver(ctx, p.store())
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"", copyKey, copiedKey}
	for _, key := range keys {
		if err := replaced.Save(alive, key, "of the first"); err != nil {
			t.Fatalf("the run that has the task could not record %q: %v", key, err)
		}
		if got := p.recorded(t, key); got != "of the first" {
			t.Errorf("%q reads %q, want what was recorded", key, got)
		}
	}

	_, next, err := takeOver(ctx, p.store())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if err := next.Save(ctx, key, "of the next"); err != nil {
			t.Fatal(err)
		}
		// Without the cancellation its context has from the first refusal on.
		if err := replaced.Save(ctx, key, "of the first, later"); !errors.Is(err, errReplaced) {
			t.Errorf("recording %q gave %v, want the run told that it was replaced", key, err)
		}
		if got := p.recorded(t, key); got != "of the next" {
			t.Errorf("%q reads %q, want what the next run recorded", key, got)
		}
	}
	if !errors.Is(replaced.why(alive.Err()), errReplaced) {
		t.Errorf("the replaced run ended with %v", context.Cause(alive))
	}
}

// A run that takes a task over waits for what the one before is writing, and finds
// all of it. From then on the one before writes nothing.
func TestATakeOverWaitsForWhatIsBeingWritten(t *testing.T) {
	ctx := context.Background()
	type writer func(p *pair, table sourceTable, rows [][]interface{}, fence func(context.Context) error) error
	copied := func(again bool) writer {
		return func(p *pair, table sourceTable, rows [][]interface{}, fence func(context.Context) error) error {
			return (&Snapshotter{Target: p.target, Fence: fence, overwriting: again}).write(ctx, table, rows)
		}
	}
	streamed := func(position string) writer {
		return func(p *pair, table sourceTable, rows [][]interface{}, fence func(context.Context) error) error {
			ns := domain.Namespace{DB: sourceDB, Object: p.table}
			events := make([]*domain.Event, len(rows))
			for i, row := range rows {
				var err error
				if events[i], err = table.shape.replace(ns, domain.OpInsert, row); err != nil {
					return err
				}
			}
			_, err := (&mongodb.Applier{Client: p.target.Client(), TargetDatabase: p.target.Name(),
				Mappings: p.cfg.Mappings, Checkpoints: p.store(), Fence: fence}).
				Apply(ctx, [][]*domain.Event{events}, domain.Position{Payload: position})
			return err
		}
	}
	for name, tt := range map[string]struct {
		write    writer
		position string
	}{
		"the first copy":                 {copied(false), ""},
		"a copy over the same rows":      {copied(true), ""},
		"changes and the first position": {streamed("further on"), "further on"},
		"a part of a large transaction":  {streamed(""), ""},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPair(t, ledger, nil)
			p.insert(t, "2026-01-01", 1, 10)
			tables, err := describeTables(ctx, p.source, sourceDB, p.cfg.Mappings)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := readBatch(ctx, p.source, tables[0].table, "", nil, 100)
			if err != nil || len(rows) != 10 {
				t.Fatalf("read %d rows (%v)", len(rows), err)
			}
			_, before, err := takeOver(ctx, p.store())
			if err != nil {
				t.Fatal(err)
			}
			if err := before.mine(ctx); err != nil { // so that the next is not the first
				t.Fatal(err)
			}

			type finding struct {
				rows     int64
				position string
				err      error
			}
			found := make(chan finding, 1)
			another := sync.OnceFunc(func() {
				go func() {
					var f finding
					var next *run
					if _, next, f.err = takeOver(ctx, p.store()); f.err == nil {
						if f.position, f.err = next.Load(ctx, ""); f.err == nil {
							f.rows, f.err = p.collection.CountDocuments(ctx, bson.D{})
						}
					}
					found <- f
				}()
				time.Sleep(300 * time.Millisecond) // it would have begun by then
			})
			asked := false
			if err := tt.write(p, tables[0], rows, func(sc context.Context) error {
				if err := before.mine(sc); err != nil {
					return err
				}
				asked = true
				another()
				return nil
			}); err != nil || !asked {
				t.Fatalf("asked whether it may write: %v, and the write gave %v", asked, err)
			}
			if got, want := <-found, (finding{rows: 10, position: tt.position}); got != want {
				t.Errorf("the next run found %+v, want %+v", got, want)
			}
			if err := tt.write(p, tables[0], rows, before.mine); !errors.Is(err, errReplaced) {
				t.Errorf("writing after that gave %v, want the run told that it was replaced", err)
			}
		})
	}
}

// In one transaction these would not fit into the cache of a small server. Nor
// would the second round end: the driver sends that much in several messages, and
// then takes the refusal of a row that is there for an error that passes.
func TestLongRowsAreCopiedInSeveralTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := newPair(t, "CREATE TABLE %s (Id int NOT NULL AUTO_INCREMENT PRIMARY KEY, Body longtext NOT NULL)", nil)
	tables, err := describeTables(ctx, p.source, sourceDB, p.cfg.Mappings)
	if err != nil {
		t.Fatal(err)
	}
	rows, body := make([][]interface{}, 60), []byte(strings.Repeat("x", 1<<20))
	for i := range rows {
		rows[i] = []interface{}{int64(i + 1), body}
	}

	transactions := 0
	snapshotter := &Snapshotter{Target: p.target, Fence: func(context.Context) error { transactions++; return nil }}
	for _, round := range []string{"new rows", "the same again"} {
		if err := snapshotter.write(ctx, tables[0], rows); err != nil {
			t.Fatalf("%s: %v", round, err)
		}
		if n, err := p.collection.CountDocuments(ctx, bson.D{}); err != nil || n != int64(len(rows)) {
			t.Errorf("%s: %d documents (%v), want %d", round, n, err, len(rows))
		}
	}
	// Four each time, and one that found the first row there.
	if transactions != 9 {
		t.Errorf("%d transactions, want 9", transactions)
	}
}

// Neither has rows to write, whose transaction would tell it: a source where
// only other tables change, and a first copy of a table that is empty.
func TestAProcessThatWasReplacedEndsWithoutARowToWrite(t *testing.T) {
	t.Run("following the source", func(t *testing.T) {
		p := newPair(t, ledger, ledgerValidator)
		other := p.table + "_other"
		p.exec(t, "CREATE TABLE "+other+" (Id int PRIMARY KEY)")
		t.Cleanup(func() { _, _ = p.source.Exec("DROP TABLE IF EXISTS " + other) })
		p.insert(t, "2026-01-01", 1, 10)
		_, ended := p.once(t)
		p.eventuallyMatches(t)

		first := p.recorded(t, runKey)
		p.keepRunning(t)
		harness.Eventually(t, converges, func() error {
			if p.recorded(t, runKey) == first {
				return errors.New("no other run has taken the task over yet")
			}
			return nil
		})
		p.exec(t, "INSERT INTO "+other+" VALUES (1)")
		endsReplaced(t, ended)
	})

	t.Run("copying", func(t *testing.T) {
		ctx := context.Background()
		p := newPair(t, ledger, nil)
		lock, err := p.source.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if _, err := lock.ExecContext(ctx, "LOCK TABLES "+p.table+" WRITE"); err != nil {
			t.Fatal(err)
		}
		said, ended := p.once(t)
		harness.Eventually(t, converges, func() error {
			var waiting int
			err := p.source.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE state = " +
				"'Waiting for table metadata lock' AND info LIKE '%FROM%" + p.table + "%LIMIT%'").Scan(&waiting)
			if err == nil && waiting == 0 {
				err = errors.New("the copy has not come to the table yet")
			}
			return err
		})
		before := p.recorded(t, copyKey)
		if before == "" {
			t.Fatal("the copy began without recording it")
		}

		if _, _, err := takeOver(ctx, p.store()); err != nil {
			t.Fatal(err)
		}
		if _, err := lock.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
			t.Fatal(err)
		}
		endsReplaced(t, ended)
		for key, want := range map[string]string{"": "", copyKey: before, copiedKey: ""} {
			if got := p.recorded(t, key); got != want {
				t.Errorf("%q reads %q, want %q, as the next run found it", key, got, want)
			}
		}
		if said.has("Copied") {
			t.Error("a run that was replaced said that the table is copied")
		}
	})
}

// Each of these is refused with the documents as they were.
func TestChangesThatCannotBeReadStopTheTask(t *testing.T) {
	insert := "INSERT INTO %s (AccountId, Direction, Amount, Currency, BookedOn) VALUES ('ghost', 'DEBIT', 1, 'JPY', '2026-01-02')"
	tests := []struct {
		name, reason string
		statements   []string
	}{
		{"an update that logs only what changed", "logged only part of the row", []string{
			"SET SESSION binlog_row_image = MINIMAL", "UPDATE %s SET Balance = 9 WHERE Id = 3"}},
		{"an update logged as a statement", "logged as a statement", []string{
			"SET SESSION binlog_format = STATEMENT", "UPDATE %s SET Balance = 9 WHERE Id = 3"}},
		{"an XA transaction, rolled back", "XA transaction", []string{
			"XA START 'x%[1]s'", insert, "XA END 'x%[1]s'", "XA PREPARE 'x%[1]s'", "XA ROLLBACK 'x%[1]s'"}},
		{"an XA transaction that ends with a savepoint, rolled back", "XA transaction", []string{
			"XA START 'x%[1]s'", insert, "SAVEPOINT a", "XA END 'x%[1]s'", "XA PREPARE 'x%[1]s'", "XA ROLLBACK 'x%[1]s'"}},
		{"an XA transaction between savepoints, rolled back", "XA transaction", []string{
			"XA START 'x%[1]s'", "SAVEPOINT a", insert, "SAVEPOINT b", "XA END 'x%[1]s'", "XA PREPARE 'x%[1]s'",
			"XA ROLLBACK 'x%[1]s'"}},
		{"an XA transaction logged as a statement", "logged as a statement", []string{
			"SET SESSION binlog_format = STATEMENT", "XA START 'x%[1]s'", "UPDATE %[1]s SET Balance = 9 WHERE Id = 3",
			"XA END 'x%[1]s'", "XA PREPARE 'x%[1]s'", "XA COMMIT 'x%[1]s'"}},
		{"a renamed column", "renames a column", []string{
			"ALTER TABLE %s RENAME COLUMN Currency TO Ccy"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newPair(t, ledger, nil)
			p.insert(t, "2026-01-01", 1, 10)
			_, stop := p.started(t)
			stop()
			before, err := p.targetText(t)
			if err != nil {
				t.Fatal(err)
			}

			for i, statement := range tt.statements {
				if strings.Contains(statement, "%") {
					tt.statements[i] = fmt.Sprintf(statement, p.table)
				}
			}
			p.session(t, tt.statements...)
			if err := p.refusal(t); !strings.Contains(err.Error(), tt.reason) {
				t.Errorf("err = %v, want it to say %q", err, tt.reason)
			}
			after, err := p.targetText(t)
			if err != nil {
				t.Fatal(err)
			}
			if err := differs(before, after); err != nil {
				t.Errorf("the documents changed: %v", err)
			}
		})
	}
}

// A savepoint looks like a statement that was logged in place of its rows.
func TestATransactionWithSavepointsArrivesWhole(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 10)
	p.started(t)
	p.session(t, "START TRANSACTION", "SAVEPOINT a",
		"UPDATE "+p.table+" SET Balance = 1 WHERE Id = 1", "SAVEPOINT b",
		"UPDATE "+p.table+" SET Balance = 2 WHERE Id = 2", "ROLLBACK TO SAVEPOINT b",
		"UPDATE "+p.table+" SET Balance = 3 WHERE Id = 3", "COMMIT")
	p.eventuallyMatches(t)
}

func TestATableItsForeignKeyChangesIsRefused(t *testing.T) {
	db := openSource(t)
	parent := harness.UniqueName("parent")
	if _, err := db.Exec("CREATE TABLE " + parent + " (Id bigint PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = openSource(t).Exec("DROP TABLE IF EXISTS " + parent) })
	p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, ParentId bigint, "+
		"FOREIGN KEY (ParentId) REFERENCES "+parent+" (Id) ON DELETE SET NULL)", nil)
	if err := p.refusal(t); !strings.Contains(err.Error(), "ON DELETE SET NULL") {
		t.Errorf("err = %v, want the foreign key named", err)
	}
}

func TestTwoRowsWithinAMillisecondAreRefusedAsAKey(t *testing.T) {
	p := newPair(t, "CREATE TABLE %s (ReadAt datetime(6) PRIMARY KEY, Reading int)", nil)
	if _, err := p.collection.Indexes().CreateOne(context.Background(), mongo.IndexModel{
		Keys: bson.D{{Key: "ReadAt", Value: 1}}, Options: options.Index().SetUnique(true)}); err != nil {
		t.Fatal(err)
	}
	p.exec(t, "INSERT INTO "+p.table+" VALUES ('2026-01-02 03:04:05.000001', 1), ('2026-01-02 03:04:05.000002', 2)")
	if err := p.refusal(t); !strings.Contains(err.Error(), "ReadAt is a datetime(6)") {
		t.Errorf("err = %v, want the column and its precision named", err)
	}
	if n, err := p.collection.CountDocuments(context.Background(), bson.M{}); err != nil || n != 0 {
		t.Errorf("%d documents (%v), want nothing written", n, err)
	}
}

// The same foreign key, added once the task is running.
func TestAForeignKeyAddedWhileTheTaskRunsStopsItBeforeThePosition(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	db := openSource(t)
	parent := harness.UniqueName("parent")
	if _, err := db.Exec("CREATE TABLE " + parent + " (Id bigint PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = openSource(t).Exec("DROP TABLE IF EXISTS " + parent) })
	p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, ParentId bigint)", nil)
	p.exec(t, "INSERT INTO "+parent+" VALUES (1), (2)")
	p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 1)")
	documents := func(filter bson.M, want int64) {
		t.Helper()
		harness.Eventually(t, converges, func() error {
			if n, err := p.collection.CountDocuments(context.Background(), filter); err != nil || n != want {
				return fmt.Errorf("%d documents (%v), want %d", n, err, want)
			}
			return nil
		})
	}
	run := func() (ended chan error, stop func()) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		ended = make(chan error, 1)
		logger := logrus.New()
		logger.SetOutput(io.Discard)
		go func() { ended <- NewSyncer(p.cfg, logger).Start(ctx) }()
		return ended, cancel
	}

	ended, _ := run()
	documents(bson.M{}, 1)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (2, 1)")
	documents(bson.M{}, 2)
	add := "ALTER TABLE " + p.table + " ADD CONSTRAINT " + p.table + "_fk FOREIGN KEY (ParentId) REFERENCES " +
		parent + " (Id) ON DELETE SET NULL"
	p.exec(t, add)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 2)")
	select {
	case err := <-ended:
		if !domain.IsUnrecoverable(err) || !strings.Contains(err.Error(), "ON DELETE SET NULL") {
			t.Fatalf("err = %v, want the task stopped for the foreign key", err)
		}
	case <-time.After(converges):
		t.Fatal("the task went on past the foreign key")
	}

	// It is still there, so no restart gets past the check at the start.
	if err := p.refusal(t); !strings.Contains(err.Error(), "ON DELETE SET NULL") {
		t.Errorf("err = %v, want the foreign key named", err)
	}
	// Gone from the source, it is still ahead in the binlog.
	p.exec(t, "ALTER TABLE "+p.table+" DROP FOREIGN KEY "+p.table+"_fk")
	if err := p.refusal(t); !strings.Contains(err.Error(), "refusing to replicate") {
		t.Errorf("err = %v, want the position still before the statement", err)
	}
	documents(bson.M{}, 2)

	if _, err := ddlack.Add(context.Background(), p.cfg.ID, add, "an operator"); err != nil {
		t.Fatal(err)
	}
	ended, stop := run()
	documents(bson.M{"Id": int64(3), "ParentId": int64(2)}, 1)
	stop()
	<-ended
}

// One the stream does not show is found by asking the source while the task runs.
func TestAForeignKeyTheStreamMissedStopsTheTask(t *testing.T) {
	db := openSource(t)
	parent := harness.UniqueName("parent")
	if _, err := db.Exec("CREATE TABLE " + parent + " (Id bigint PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = openSource(t).Exec("DROP TABLE IF EXISTS " + parent) })
	p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, ParentId bigint)", nil)
	tables, err := describeTables(context.Background(), p.source, sourceDB, p.cfg.Mappings)
	if err != nil {
		t.Fatal(err)
	}
	p.exec(t, "ALTER TABLE "+p.table+" ADD FOREIGN KEY (ParentId) REFERENCES "+parent+" (Id) ON UPDATE CASCADE")

	ctx, cancel := context.WithTimeout(context.Background(), converges)
	defer cancel()
	ctx, r, err := takeOver(ctx, p.store())
	if err != nil {
		t.Fatal(err)
	}
	r.tables = tables
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	r.watchSource(ctx, p.source, logger, 10*time.Millisecond)
	if err := r.why(ctx.Err()); !domain.IsUnrecoverable(err) || !strings.Contains(err.Error(), "ON UPDATE CASCADE") {
		t.Errorf("err = %v, want the task stopped for the foreign key", err)
	}
}

// ofTwo is a table whose rows are found by two columns, until one of them gets
// an AUTO_INCREMENT.
func ofTwo(t *testing.T) (p *pair, uniqueOver func(columns ...string)) {
	t.Helper()
	p = newPair(t, "CREATE TABLE %s (Id bigint, Day int, N int, PRIMARY KEY (Id, Day))", nil)
	if err := p.collection.Indexes().DropOne(context.Background(), "Id_1"); err != nil {
		t.Fatal(err)
	}
	uniqueOver = func(columns ...string) {
		t.Helper()
		keys := bson.D{}
		for _, c := range columns {
			keys = append(keys, bson.E{Key: c, Value: 1})
		}
		if _, err := p.collection.Indexes().CreateOne(context.Background(),
			mongo.IndexModel{Keys: keys, Options: options.Index().SetUnique(true)}); err != nil {
			t.Fatal(err)
		}
	}
	uniqueOver("Id", "Day")
	return p, uniqueOver
}

// run starts the task once, and waits until these documents are there and a
// position is.
func (p *pair) run(t *testing.T, want ...bson.M) (ended chan error, stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	ended = make(chan error, 1)
	go func() { ended <- NewSyncer(p.cfg, logger).Start(ctx) }()
	p.holds(t, want...)
	harness.Eventually(t, converges, func() error {
		position, err := p.store().Load(context.Background(), "")
		if err == nil && position == "" {
			err = errors.New("no position is recorded yet")
		}
		return err
	})
	return ended, cancel
}

// holds waits until the collection has these documents and no others.
func (p *pair) holds(t *testing.T, want ...bson.M) {
	t.Helper()
	harness.Eventually(t, converges, func() error {
		all, err := p.collection.CountDocuments(context.Background(), bson.M{})
		if err != nil || all != int64(len(want)) {
			return fmt.Errorf("%d documents (%v), want %d", all, err, len(want))
		}
		for _, one := range want {
			if n, err := p.collection.CountDocuments(context.Background(), one); err != nil || n != 1 {
				return fmt.Errorf("%d documents with %v (%v), want one", n, one, err)
			}
		}
		return nil
	})
}

// No row of the table comes between the start and the statement, so nothing but
// the statement itself tells of it.
func TestAKeyThatChangesStopsTheTaskBeforeARowIsWrittenOver(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	p, _ := ofTwo(t)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 1, 1)")
	ended, _ := p.run(t, bson.M{"Id": 3, "Day": 1})

	p.exec(t, "ALTER TABLE "+p.table+" MODIFY Id bigint AUTO_INCREMENT")
	p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 2, 2)")
	select {
	case err := <-ended:
		if !domain.IsUnrecoverable(err) || !strings.Contains(err.Error(), "what a row's document is found by") {
			t.Fatalf("err = %v, want the task stopped for the key", err)
		}
	case <-time.After(converges):
		t.Fatal("the task went on")
	}
	p.holds(t, bson.M{"Id": 3, "Day": 1, "N": 1})
	if err := p.refusal(t); !strings.Contains(err.Error(), "unique index on (Id)") {
		t.Errorf("err = %v, want the missing index named", err)
	}
}

// The source is two changes ahead, with rows before, between and after them.
// Once the target is ready and the statement acknowledged, one start is enough.
func TestAChangedKeyIsFollowedOnceItIsAcknowledged(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	p, uniqueOver := ofTwo(t)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 1, 1)")
	ended, stop := p.run(t, bson.M{"Id": 1})
	stop()
	<-ended

	p.exec(t, "INSERT INTO "+p.table+" VALUES (2, 1, 2)")
	p.exec(t, "ALTER TABLE "+p.table+" ADD COLUMN Note varchar(9)")
	p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 1, 3, 'a')")
	change := "ALTER TABLE " + p.table + " MODIFY Id bigint AUTO_INCREMENT"
	p.exec(t, change)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (4, 1, 4, 'b')")
	uniqueOver("Id")
	if err := p.refusal(t); !strings.Contains(err.Error(), "what a row's document is found by") {
		t.Fatalf("err = %v, want the task stopped at the second statement", err)
	}
	if n, err := p.collection.CountDocuments(context.Background(), bson.M{"Id": 4}); err != nil || n != 0 {
		t.Fatalf("%d documents of the row after the statement (%v), want none", n, err)
	}

	if _, err := ddlack.Add(context.Background(), p.cfg.ID, change, "an operator"); err != nil {
		t.Fatal(err)
	}
	ended, stop = p.run(t, bson.M{"Id": 1}, bson.M{"Id": 2}, bson.M{"Id": 3, "Note": "a"}, bson.M{"Id": 4, "Note": "b"})
	stop()
	if err := <-ended; domain.IsUnrecoverable(err) {
		t.Errorf("err = %v, want no other stop", err)
	}
}

// The statement between the two does not touch the table's shape. Taking the
// source's answer there, which is of now, would hide the one that follows.
func TestAnIndexMadeBeforeAnotherChangeDoesNotHideIt(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	t.Run("of the key", func(t *testing.T) {
		p, uniqueOver := ofTwo(t)
		p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 1, 1)")
		ended, stop := p.run(t, bson.M{"Id": 1})
		stop()
		<-ended
		p.exec(t, "CREATE INDEX n ON "+p.table+" (N)")
		p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 1, 3)")
		p.exec(t, "ALTER TABLE "+p.table+" MODIFY Id bigint AUTO_INCREMENT")
		uniqueOver("Id")
		if err := p.refusal(t); !strings.Contains(err.Error(), "what a row's document is found by") {
			t.Errorf("err = %v, want the task stopped for the key", err)
		}
	})
	t.Run("of an ENUM", func(t *testing.T) {
		p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, Side enum('DEBIT','CREDIT'))", nil)
		p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 'DEBIT')")
		ended, stop := p.run(t, bson.M{"Id": 1})
		stop()
		<-ended
		p.exec(t, "CREATE INDEX s ON "+p.table+" (Side)")
		p.exec(t, "CREATE TABLE IF NOT EXISTS "+p.table+" (Id bigint PRIMARY KEY)")
		p.exec(t, "INSERT INTO "+p.table+" VALUES (2, 'DEBIT')")
		p.exec(t, "ALTER TABLE "+p.table+" MODIFY Side enum('CREDIT','DEBIT')")
		p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 'DEBIT')")
		ended, stop = p.run(t, bson.M{"Id": 1, "Side": "DEBIT"}, bson.M{"Id": 2, "Side": "DEBIT"}, bson.M{"Id": 3, "Side": "DEBIT"})
		stop()
		<-ended
	})
}

// The source has changed the table made again once more before the stream gets to
// it, so its answer is of neither shape the rows in between have.
func TestATableMadeAgainIsReadByTheShapeItWasMadeWith(t *testing.T) {
	for name, away := range map[string]struct{ run, logged string }{
		// MySQL writes its own text of this one to the binlog, and the refusal shows it.
		"dropped": {"DROP TABLE %s", "DROP TABLE `%s` /* generated by server */"},
		"renamed": {"ALTER TABLE %[1]s RENAME TO %[1]s_old", "ALTER TABLE %[1]s RENAME TO %[1]s_old"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
			p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, Side enum('DEBIT','CREDIT'))", nil)
			t.Cleanup(func() { _, _ = openSource(t).Exec("DROP TABLE IF EXISTS " + p.table + "_old") })
			p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 'DEBIT')")
			ended, stop := p.run(t, bson.M{"Id": 1})
			stop()
			<-ended

			p.exec(t, fmt.Sprintf(away.run, p.table))
			p.exec(t, "CREATE TABLE IF NOT EXISTS "+p.table+
				" (Id bigint AUTO_INCREMENT PRIMARY KEY, Side enum('CREDIT','DEBIT'))")
			p.exec(t, "INSERT INTO "+p.table+" VALUES (2, 'DEBIT')")
			p.exec(t, "ALTER TABLE "+p.table+" MODIFY Side enum('NONE','CREDIT','DEBIT')")
			p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 'DEBIT')")

			logged := fmt.Sprintf(away.logged, p.table)
			if err := p.refusal(t); name == "dropped" && !strings.Contains(err.Error(), strconv.Quote(logged)) {
				t.Fatalf("err = %v, want the text to acknowledge", err)
			}
			if _, err := ddlack.Add(context.Background(), p.cfg.ID, logged, "an operator"); err != nil {
				t.Fatal(err)
			}
			ended, stop = p.run(t, bson.M{"Id": 1, "Side": "DEBIT"}, bson.M{"Id": 2, "Side": "DEBIT"},
				bson.M{"Id": 3, "Side": "DEBIT"})
			stop()
			<-ended
		})
	}
}

// Such a change cannot be let past: the copy went on by the new primary key from
// where it was in the old one, left out most of the rows and called itself done.
func TestAChangeDuringTheFirstCopyMakesItStartOver(t *testing.T) {
	const rows = 600
	fill := func(t *testing.T) *pair {
		t.Helper()
		t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
		smallCopies(t, 5)
		p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT, Seq int NOT NULL, Note int, PRIMARY KEY (Id, Seq))", nil)
		p.exec(t, "INSERT INTO "+p.table+" (Seq) WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL "+
			"SELECT i+1 FROM n WHERE i < "+strconv.Itoa(rows)+") SELECT 1 FROM n")
		return p
	}
	refused := func(t *testing.T, p *pair, err error) {
		t.Helper()
		if !domain.IsUnrecoverable(err) || !strings.Contains(err.Error(), "create the task again") {
			t.Errorf("err = %v, want the copy to be started over", err)
		}
		if n := p.count(t); n >= rows {
			t.Error("the copy went on to its end")
		}
		if position, err := p.store().Load(context.Background(), ""); err != nil || position != "" {
			t.Errorf("position = %q (%v), want none for a copy that is not finished", position, err)
		}
	}
	for name, change := range map[string]string{
		"another order of the key": "ALTER TABLE %s ADD KEY (Id), DROP PRIMARY KEY, ADD PRIMARY KEY (Seq, Id)",
		"no AUTO_INCREMENT":        "ALTER TABLE %s MODIFY Id bigint NOT NULL",
		"another type in the key":  "ALTER TABLE %s MODIFY Seq varchar(9) NOT NULL",
		"a dropped column":         "ALTER TABLE %s DROP COLUMN Note",
	} {
		t.Run(name, func(t *testing.T) {
			p := fill(t)
			statement := fmt.Sprintf(change, p.table)
			// Even one acknowledged beforehand.
			if _, err := ddlack.Add(context.Background(), p.cfg.ID, statement, "an operator"); err != nil {
				t.Fatal(err)
			}
			_, ended := p.once(t)
			p.reaches(t, 20)
			p.exec(t, statement)
			select {
			case err := <-ended:
				// The copy may ask for the dropped column before the stream gets to it. It is
				// tried again then, and has to be refused below.
				if name != "a dropped column" || domain.IsUnrecoverable(err) {
					refused(t, p, err)
				}
			case <-time.After(converges):
				t.Fatal("the task went on")
			}
			if name == "no AUTO_INCREMENT" {
				return // its missing index is found before
			}
			refused(t, p, p.refusal(t))
		})
	}
	t.Run("the key, while the task was down", func(t *testing.T) {
		p := fill(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		logger := logrus.New()
		logger.SetOutput(io.Discard)
		ended := make(chan error, 1)
		go func() { ended <- NewSyncer(p.cfg, logger).Start(ctx) }()
		p.reaches(t, 20)
		cancel()
		<-ended
		p.exec(t, "ALTER TABLE "+p.table+" ADD KEY (Id), DROP PRIMARY KEY, ADD PRIMARY KEY (Seq, Id)")

		// Asked by itself: started, the task may or may not reach the statement before
		// the copy ends.
		tables, err := describeTables(context.Background(), p.source, sourceDB, p.cfg.Mappings)
		if err != nil {
			t.Fatal(err)
		}
		_, err = (&Snapshotter{Source: p.source, Target: p.target, Tables: tables, Progress: p.store(), Logger: logger}).
			Pin(context.Background())
		refused(t, p, err)
	})
	t.Run("recorded, so that no later start goes on", func(t *testing.T) {
		p := fill(t)
		_, ended := p.once(t)
		p.reaches(t, 20)
		p.exec(t, "ALTER TABLE "+p.table+" MODIFY Id bigint NOT NULL")
		<-ended
		kept, err := p.store().Load(context.Background(), refusedKey)
		if err != nil || !strings.Contains(kept, "found by") {
			t.Fatalf("recorded %q (%v), want the statement", kept, err)
		}

		// On a task whose stream has no such statement, the record alone has to do.
		other := fill(t)
		if err := other.store().Save(context.Background(), refusedKey, kept); err != nil {
			t.Fatal(err)
		}
		refused(t, other, other.refusal(t))
		if n := other.count(t); n != 0 {
			t.Errorf("%d rows were copied, want none", n)
		}
	})
	t.Run("deleted and created again", func(t *testing.T) {
		p := fill(t)
		_, ended := p.once(t)
		p.reaches(t, 20)
		p.exec(t, "ALTER TABLE "+p.table+" ADD KEY (Id), DROP PRIMARY KEY, ADD PRIMARY KEY (Seq, Id)")
		<-ended
		if err := PurgeCheckpoints(context.Background(), p.cfg); err != nil {
			t.Fatal(err)
		}
		p.keepRunning(t)
		p.reaches(t, rows)
	})
}

// The stream begins after it and does not show it.
func TestATableChangedWhileTheTaskStartsMakesItStartOver(t *testing.T) {
	const again = "was changed while the task was starting"
	for name, tt := range map[string]struct {
		change, want string
		forGood      bool
	}{
		"nothing":            {},
		"an index":           {change: "ADD KEY (N)"},
		"the key":            {change: "MODIFY Id bigint AUTO_INCREMENT", want: again},
		"the key's order":    {change: "DROP PRIMARY KEY, ADD PRIMARY KEY (Day, Id)", want: again},
		"a column added":     {change: "ADD COLUMN Note int", want: again},
		"a column's type":    {change: "MODIFY N varchar(9)", want: again},
		"a cascade was made": {change: "ADD COLUMN Up int, ADD FOREIGN KEY (Up) REFERENCES %s (Id) ON UPDATE CASCADE", want: "changes its rows", forGood: true},
	} {
		t.Run(name, func(t *testing.T) {
			db := openSource(t)
			parent := harness.UniqueName("parent")
			if _, err := db.Exec("CREATE TABLE " + parent + " (Id int PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = openSource(t).Exec("DROP TABLE IF EXISTS " + parent) })
			p, _ := ofTwo(t)
			tables, err := describeTables(context.Background(), p.source, sourceDB, p.cfg.Mappings)
			if err != nil {
				t.Fatal(err)
			}
			if tt.change != "" {
				p.exec(t, "ALTER TABLE "+p.table+" "+strings.Replace(tt.change, "%s", parent, 1))
			}

			ctx, r, err := takeOver(context.Background(), p.store())
			if err != nil {
				t.Fatal(err)
			}
			asSource := p.cfg
			asSource.Type = "mysql"
			logger := logrus.New()
			logger.SetOutput(io.Discard)
			s := &Snapshotter{Config: asSource, Source: p.source, Target: p.target, Tables: tables, Progress: r, Logger: logger}
			_, err = s.Pin(ctx)
			if tt.want == "" {
				if err != nil {
					t.Errorf("err = %v, want the task started", err)
				}
				return
			}
			if err == nil || domain.IsUnrecoverable(err) != tt.forGood || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want %q", err, tt.want)
			}
			if saved, err := r.Load(ctx, copyKey); err != nil || saved != "" {
				t.Errorf("recorded %q (%v), want nothing", saved, err)
			}
		})
	}
}

// What a source restored from a backup looks like from here.
func TestASourceThatLostTransactionsIsRefused(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 10)
	_, stop := p.started(t)
	stop()

	ctx := context.Background()
	position, err := p.store().Load(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	ahead := strings.Replace(position, `"gtid":"`, `"gtid":"11111111-1111-1111-1111-111111111111:1-5,`, 1)
	if err := p.store().Save(ctx, "", ahead); err != nil {
		t.Fatal(err)
	}
	if err := p.refusal(t); !strings.Contains(err.Error(), "11111111-1111-1111-1111-111111111111:1-5") {
		t.Errorf("err = %v, want the lost transactions named", err)
	}
}

// It has no transaction to end, so a COMMIT is logged after its rows instead.
func TestATableWithoutTransactionsArrivesWhole(t *testing.T) {
	p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, Amount decimal(20,4)) ENGINE=MyISAM", nil)
	p.exec(t, "INSERT INTO "+p.table+" (Amount) VALUES (1),(2)")
	p.keepRunning(t)
	p.reaches(t, 2)
	p.exec(t, "INSERT INTO "+p.table+" (Amount) VALUES (3),(4)")
	p.exec(t, "INSERT INTO "+p.table+" (Amount) VALUES (5)")
	// The last one is handed over when the next change begins.
	p.exec(t, "INSERT INTO "+p.table+" (Amount) VALUES (6)")
	p.reaches(t, 5)
}

// Only the text is left out, and it may be NULL, so nothing in the row says so.
func TestAColumnLeftOutOfTheLogIsNotTakenForNull(t *testing.T) {
	const create = "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, Amount decimal(20,4) NOT NULL, Note text NULL)"
	p := newPair(t, create, nil)
	p.exec(t, "INSERT INTO "+p.table+" (Amount, Note) VALUES (1,'kept'),(2,NULL)")
	_, stop := p.keepRunning(t)
	p.reaches(t, 2)

	// NULL in a row that is logged whole is NULL.
	p.exec(t, "UPDATE "+p.table+" SET Amount = 3 WHERE Id = 2")
	p.exec(t, "INSERT INTO "+p.table+" (Amount) VALUES (4)")
	p.reaches(t, 3)
	stop()

	p.session(t, "SET SESSION binlog_row_image = NOBLOB", "UPDATE "+p.table+" SET Amount = 9 WHERE Id = 1")
	if err := p.refusal(t); !strings.Contains(err.Error(), "without a value for Note") {
		t.Errorf("err = %v, want the column named", err)
	}
	var doc bson.M
	if err := p.collection.FindOne(context.Background(), bson.M{"Id": 1}).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if doc["Note"] != "kept" {
		t.Errorf("Note = %v, want what the source still holds", doc["Note"])
	}
}

// Some of these are never logged with a value of their own, whoever logs them.
func TestGeneratedColumnsAreNotTakenForLeftOut(t *testing.T) {
	p := newPair(t, "CREATE TABLE %s (Id bigint AUTO_INCREMENT PRIMARY KEY, Amount decimal(20,4) NOT NULL, "+
		"Twice decimal(20,4) GENERATED ALWAYS AS (Amount * 2) VIRTUAL, "+
		"Thrice decimal(20,4) GENERATED ALWAYS AS (Amount * 3) STORED, "+
		"Hidden text INVISIBLE, Data json, KEY (Twice))", nil)
	p.exec(t, "INSERT INTO "+p.table+" (Amount) VALUES (1)")
	p.keepRunning(t)
	p.reaches(t, 1)
	p.exec(t, "UPDATE "+p.table+" SET Amount = 5 WHERE Id = 1")
	p.exec(t, "DELETE FROM "+p.table+" WHERE Id = 1")
	p.exec(t, "INSERT INTO "+p.table+" (Amount) VALUES (2)")
	p.reaches(t, 2)
	var doc bson.M
	if err := p.collection.FindOne(context.Background(), bson.M{"Id": 1}).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(doc["Amount"]); got != "5.0000" {
		t.Errorf("Amount = %s, want the update to have arrived: %v", got, doc)
	}
}

// canal says nothing of the statement, and the binlog holds no other for the
// tables in it.
func TestADroppedDatabaseStopsTheTask(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	p := newPair(t, "CREATE TABLE %s (Id bigint PRIMARY KEY)", nil)
	database := p.table + "_db"
	made := []string{"CREATE DATABASE " + database, "CREATE TABLE " + database + "." + p.table + " (Id bigint PRIMARY KEY, N int)"}
	for _, statement := range made {
		p.exec(t, statement)
	}
	t.Cleanup(func() { _, _ = openSource(t).Exec("DROP DATABASE IF EXISTS " + database) })
	p.cfg.SourceConnection = strings.Replace(p.cfg.SourceConnection, "/"+sourceDB, "/"+database, 1)
	insert := "INSERT INTO " + database + "." + p.table + " VALUES "

	p.exec(t, insert+"(1, 1)")
	ended, _ := p.run(t, bson.M{"Id": 1})
	drop := "DROP DATABASE " + database
	// Whatever is asked from here on may be over a new connection.
	var open []string
	rows, err := p.source.Query("SELECT id FROM information_schema.processlist WHERE db = ? AND command = 'Sleep'", database)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		open = append(open, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for _, id := range open {
		_, _ = p.source.Exec("KILL " + id)
	}
	p.exec(t, drop)
	select {
	case err := <-ended:
		if !domain.IsUnrecoverable(err) || !strings.Contains(err.Error(), "drops a database") {
			t.Fatalf("err = %v, want the task stopped", err)
		}
	case <-time.After(converges):
		t.Fatal("the task went on")
	}

	for _, statement := range append(made, insert+"(2, 2)") {
		p.exec(t, statement)
	}
	if err := p.refusal(t); !strings.Contains(err.Error(), "drops a database") {
		t.Errorf("err = %v, want the position still before the statement", err)
	}
	if _, err := ddlack.Add(context.Background(), p.cfg.ID, drop, "an operator"); err != nil {
		t.Fatal(err)
	}
	_, _ = p.run(t, bson.M{"Id": 1}, bson.M{"Id": 2, "N": 2})

	// Nothing comes after this one, and an acknowledgement counts once.
	if _, err := ddlack.Add(context.Background(), p.cfg.ID, drop, "an operator"); err != nil {
		t.Fatal(err)
	}
	before := p.recorded(t, "")
	p.exec(t, drop)
	harness.Eventually(t, converges, func() error {
		if p.recorded(t, "") == before {
			return errors.New("the position is still before the statement")
		}
		return nil
	})
}

func TestATableMadeAgainWithAnotherKeyStopsTheTask(t *testing.T) {
	for name, again := range map[string]string{
		"written out":         "CREATE TABLE %[1]s (Id bigint, Day int, N int, PRIMARY KEY (Id))",
		"in other letters":    "CREATE TABLE %[1]s (id bigint, Day int, N int, PRIMARY KEY (id, Day))",
		"like another":        "CREATE TABLE %[1]s LIKE %[1]s_spare",
		"filled from another": "CREATE TABLE %[1]s (PRIMARY KEY (Id)) SELECT * FROM %[1]s_spare",
		"and altered":         "CREATE TABLE %[1]s (PRIMARY KEY (Id)) SELECT * FROM %[1]s_spare; ALTER TABLE %[1]s ADD KEY (N)",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
			p, _ := ofTwo(t)
			spare := p.table + "_spare"
			p.exec(t, "CREATE TABLE "+spare+" (Id bigint, Day int, N int, PRIMARY KEY (Id))")
			t.Cleanup(func() { _, _ = openSource(t).Exec("DROP TABLE IF EXISTS " + spare) })
			p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 1, 1)")
			drop := "DROP TABLE `" + p.table + "` /* generated by server */"
			if _, err := ddlack.Add(context.Background(), p.cfg.ID, drop, "an operator"); err != nil {
				t.Fatal(err)
			}
			ended, _ := p.run(t, bson.M{"Id": 1, "Day": 1})
			p.exec(t, "DROP TABLE "+p.table)
			for _, statement := range strings.Split(fmt.Sprintf(again, p.table), "; ") {
				p.exec(t, statement)
			}
			p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 2, 2)")
			select {
			case err := <-ended:
				if !domain.IsUnrecoverable(err) || !strings.Contains(err.Error(), "what a row's document is found by") {
					t.Fatalf("err = %v, want the task stopped for the key", err)
				}
			case <-time.After(converges):
				t.Fatal("the task went on")
			}
			p.holds(t, bson.M{"Id": 1, "Day": 1, "N": 1})
		})
	}
}

// MySQL takes the name as the statement writes it, and a document would get a
// second field.
func TestAColumnWrittenInOtherLettersStopsTheTask(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	p := newPair(t, "CREATE TABLE %s (Id bigint PRIMARY KEY, Note int)", nil)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 1)")
	ended, stop := p.run(t, bson.M{"Id": 1})
	stop()
	<-ended
	// The first leaves the name alone, and must not take the second one's.
	p.exec(t, "ALTER TABLE "+p.table+" MODIFY Note bigint")
	p.exec(t, "INSERT INTO "+p.table+" VALUES (2, 2)")
	change := "ALTER TABLE " + p.table + " MODIFY note bigint"
	p.exec(t, change)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 3)")
	if err := p.refusal(t); !strings.Contains(err.Error(), "renames a column") {
		t.Fatalf("err = %v, want the task stopped for the name", err)
	}
	if _, err := ddlack.Add(context.Background(), p.cfg.ID, change, "an operator"); err != nil {
		t.Fatal(err)
	}
	_, _ = p.run(t, bson.M{"Id": 1, "Note": 1}, bson.M{"Id": 2, "Note": 2}, bson.M{"Id": 3, "note": 3})
}

// The source has the later type when the stream comes to the first statement.
func TestATextThatBecameBytesIsATextUntilThen(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	p := newPair(t, "CREATE TABLE %s (Id bigint PRIMARY KEY, Note varchar(9))", nil)
	p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 'a')")
	ended, stop := p.run(t, bson.M{"Id": 1})
	stop()
	<-ended
	p.exec(t, "ALTER TABLE "+p.table+" MODIFY Note varchar(99)")
	p.exec(t, "INSERT INTO "+p.table+" VALUES (2, 'b')")
	p.exec(t, "ALTER TABLE "+p.table+" MODIFY Note blob")
	p.exec(t, "INSERT INTO "+p.table+" VALUES (3, 'c')")
	_, _ = p.run(t, bson.M{"Id": 1, "Note": "a"}, bson.M{"Id": 2, "Note": "b"},
		bson.M{"Id": 3, "Note": bson.Binary{Data: []byte("c")}})
}

// The CREATE TABLE cannot be read, and no row comes before the next statement.
func TestATableMadeAgainUnreadIsNotReadByItsOldShape(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	p := newPair(t, "CREATE TABLE %s (Id bigint PRIMARY KEY, A int, B int)", nil)
	spare := p.table + "_spare"
	p.exec(t, "CREATE TABLE "+spare+" (Id bigint PRIMARY KEY, B int, A int)")
	t.Cleanup(func() { _, _ = openSource(t).Exec("DROP TABLE IF EXISTS " + spare) })
	if _, err := ddlack.Add(context.Background(), p.cfg.ID,
		"DROP TABLE `"+p.table+"` /* generated by server */", "an operator"); err != nil {
		t.Fatal(err)
	}
	p.exec(t, "INSERT INTO "+p.table+" VALUES (1, 1, 2)")
	_, _ = p.run(t, bson.M{"Id": 1, "A": 1, "B": 2})
	p.exec(t, "DROP TABLE "+p.table)
	p.exec(t, "CREATE TABLE "+p.table+" (PRIMARY KEY (Id)) SELECT * FROM "+spare)
	p.exec(t, "ALTER TABLE "+p.table+" ADD KEY (A)")
	p.exec(t, "INSERT INTO "+p.table+" (Id, A, B) VALUES (2, 3, 4)")
	p.holds(t, bson.M{"Id": 1, "A": 1, "B": 2}, bson.M{"Id": 2, "A": 3, "B": 4})
}
