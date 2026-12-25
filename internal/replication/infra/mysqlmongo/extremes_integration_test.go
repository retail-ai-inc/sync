//go:build integration

package mysqlmongo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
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
	quiet := logrus.New()
	quiet.SetOutput(io.Discard)
	ended := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { ended <- NewSyncer(p.cfg, quiet).Start(ctx) }()
	p.eventuallyMatches(t)
	time.Sleep(time.Second)

	p.keepRunning(t)
	time.Sleep(2 * time.Second)
	p.insert(t, "2026-01-02", 11, 10)
	select {
	case err := <-ended:
		if !errors.Is(err, errReplaced) {
			t.Errorf("err = %v, want it to say it was replaced", err)
		}
	case <-time.After(converges):
		t.Fatal("both are still writing")
	}
	p.settle(t, "Id > 0")
	p.eventuallyMatches(t)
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
