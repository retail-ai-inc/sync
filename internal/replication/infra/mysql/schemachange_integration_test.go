//go:build integration

package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
	"github.com/retail-ai-inc/sync/test/harness"
)

// alteration is a schema change on its way to a real target.
type alteration struct {
	db      *sql.DB
	applier *Applier
	table   string
	batch   [][]*domain.Event
	query   string
}

func newAlteration(t *testing.T, statementOnTable string) *alteration {
	t.Helper()

	a := &alteration{db: open(t, harness.MySQLTarget, targetDB), table: harness.UniqueName("altered")}
	mustExec(t, a.db, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(20))", a.table))
	store := &checkpoint.SQLStore{DB: a.db, Schema: targetDB, TaskID: int(time.Now().UnixNano() % 1e9)}
	t.Cleanup(func() {
		_, _ = a.db.Exec("DROP TABLE IF EXISTS " + a.table + ", " + a.table + "_new")
		_ = store.Purge(context.Background())
	})
	if err := store.Ensure(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.applier = &Applier{DB: a.db, Checkpoints: store, Logger: quietLogger()}

	h := newHandler(t, nil, mapTable(a.table, a.table))
	h.mappings[0].Tables = append(h.mappings[0].Tables, mapTable(a.table+"_new", a.table+"_new")[0].Tables...)
	h.TargetConnection = "u:p@tcp(h:3306)/" + targetDB
	decision := plan(t, h, strings.ReplaceAll(statementOnTable, "orders", a.table))
	if decision.action != ddlApply {
		t.Fatalf("decision = %+v, want it applied", decision)
	}
	a.query = decision.query
	a.batch = [][]*domain.Event{{{Op: domain.OpSchema, SourceTime: time.Unix(1700000000, 0),
		Payload: statement{query: decision.query, alters: decision.alters}}}}
	return a
}

func (a *alteration) apply() error {
	_, err := a.applier.Apply(context.Background(), a.batch, domain.Position{Payload: "after"})
	return err
}

// stopped leaves things as a task does that is stopped before it could record
// the position.
func (a *alteration) stopped(t *testing.T, made bool) {
	t.Helper()

	if _, already, err := a.applier.beforeSchemaChange(context.Background(), a.batch); err != nil || already {
		t.Fatalf("already = %v, err = %v", already, err)
	}
	if made {
		mustExec(t, a.db, a.query)
	}
}

func (a *alteration) recorded(t *testing.T) {
	t.Helper()

	if at, err := a.applier.Checkpoints.Load(context.Background(), ""); err != nil || at != "after" {
		t.Errorf("position = %q, err = %v, want it past the change", at, err)
	}
}

func (a *alteration) definition(t *testing.T) string {
	t.Helper()

	definition, err := a.applier.definition(context.Background(), a.table)
	if err != nil {
		t.Fatal(err)
	}
	return definition
}

func TestASchemaChangeMadeBeforeAStopIsNotMadeAgain(t *testing.T) {
	for _, query := range []string{
		"ALTER TABLE orders ADD COLUMN email VARCHAR(9)",
		"ALTER TABLE orders RENAME COLUMN name TO label",
		"ALTER TABLE orders ADD INDEX (name)", // made twice, it is two indexes
		"CREATE INDEX by_name ON orders (name)",
		"CREATE TABLE orders_new (id INT PRIMARY KEY)",
	} {
		t.Run(query, func(t *testing.T) {
			a := newAlteration(t, query)
			a.stopped(t, true)
			mustExec(t, a.db, "INSERT INTO "+a.table+" (id) VALUES (70)")
			want := a.definition(t)
			if err := a.apply(); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			a.recorded(t)
			if got := a.definition(t); got != want {
				t.Errorf("the table was changed again:\n%s\nfrom\n%s", got, want)
			}
		})
	}
}

func TestASchemaChangeNotYetMadeAtAStopIsMade(t *testing.T) {
	a := newAlteration(t, "ALTER TABLE orders ADD COLUMN email VARCHAR(9)")
	a.stopped(t, false)
	if err := a.apply(); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	a.recorded(t)
	if !strings.Contains(a.definition(t), "email") {
		t.Error("the column was not added")
	}
}

// Somebody else's column of the same name need not be the same column.
func TestAColumnAddedByHandStillStopsTheTask(t *testing.T) {
	a := newAlteration(t, "ALTER TABLE orders ADD COLUMN email VARCHAR(9)")
	mustExec(t, a.db, "ALTER TABLE "+a.table+" ADD COLUMN email INT")
	for i := 0; i < 2; i++ {
		if err := a.apply(); err == nil || !strings.Contains(err.Error(), "1060") {
			t.Fatalf("attempt %d: err = %v, want it refused", i+1, err)
		}
	}

	// Taking it away is the way out, and must not pass for the change itself.
	mustExec(t, a.db, "ALTER TABLE "+a.table+" DROP COLUMN email")
	if err := a.apply(); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !strings.Contains(a.definition(t), "`email` varchar(9)") {
		t.Error("the column was not added")
	}
}

// The server goes on with an ALTER after the task that sent it has died.
func TestASchemaChangeStillBeingMadeIsWaitedFor(t *testing.T) {
	a := newAlteration(t, "ALTER TABLE orders ADD COLUMN email VARCHAR(9)")
	reader, err := a.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback() }()
	var n int
	if err := reader.QueryRow("SELECT COUNT(*) FROM " + a.table).Scan(&n); err != nil {
		t.Fatal(err)
	}

	a.stopped(t, false)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { _, err := a.db.Exec(a.query); first <- err }()
	waiting := func(want int) {
		harness.Eventually(t, 20*time.Second, func() error {
			var have int
			if err := a.db.QueryRow("SELECT COUNT(*) FROM information_schema.processlist WHERE state LIKE "+
				"'Waiting for table metadata lock' AND info LIKE ?", "ALTER%"+a.table+"%").Scan(&have); err != nil {
				return err
			}
			if have < want {
				return fmt.Errorf("%d waiting", have)
			}
			return nil
		})
	}
	waiting(1)
	go func() { second <- a.apply() }()
	waiting(2)
	_ = reader.Rollback()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatalf("Apply: %v", err)
	}
	a.recorded(t)
}
