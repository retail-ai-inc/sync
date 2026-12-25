package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

// documentReader is a reader whose target is not SQL.
func documentReader(render RowRenderer) *Reader {
	r := readerFor(mapTable("orders", "orders"), "u:p@tcp(h:3306)/shop")
	r.Logger = quietLogger()
	r.Render = render
	r.conv = r.converter()
	r.out = make(chan *domain.Event, 8)
	r.appliedSince = map[string]time.Time{}
	r.done = make(chan struct{})
	return r
}

func oneChange(key string) RowRenderer {
	return func(*canal.RowsEvent, bool) ([]*domain.Event, error) {
		return []*domain.Event{{Op: domain.OpInsert, Key: key}}, nil
	}
}

func TestARenderedChangeKeepsTheKeyItsRendererGaveIt(t *testing.T) {
	r := documentReader(oneChange("mine"))

	if err := r.OnRow(insertEvent("1", "a", "b")); err != nil {
		t.Fatalf("OnRow: %v", err)
	}
	if len(r.tx) != 1 || r.tx[0].Key != "mine" || r.tx[0].NS.String() != "shop.orders" {
		t.Errorf("events = %+v, want the renderer's one with its key and the table's name", r.tx)
	}
}

func TestARowThatDoesNotFitItsTableNeverReachesTheRenderer(t *testing.T) {
	r := documentReader(func(*canal.RowsEvent, bool) ([]*domain.Event, error) {
		t.Error("the row was rendered")
		return nil, nil
	})
	if err := r.OnRow(insertEvent("1", "a")); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want the task stopped", err)
	}
}

func TestOnlyRowsLeavingWithTheirPartitionAreKeptQuietly(t *testing.T) {
	tests := []struct {
		query  string
		action ddlAction
		kind   string
	}{
		{"ALTER TABLE orders TRUNCATE PARTITION p01_01", ddlPass, kindRowsRetained},
		{"ALTER TABLE orders DROP PARTITION p01_01, p01_02", ddlPass, kindRowsRetained},
		{"ALTER TABLE orders ADD COLUMN memo VARCHAR(10)", ddlPass, kindNoTargetSchema},
		{"CREATE INDEX i ON orders (customer)", ddlPass, kindNoTargetSchema},
		{"ALTER TABLE orders CHANGE customer customer VARCHAR(90)", ddlPass, kindNoTargetSchema},
		{"ALTER TABLE orders CHANGE customer client VARCHAR(90)", ddlBlock, ""},
		{"ALTER TABLE orders RENAME COLUMN customer TO client", ddlBlock, ""},
		{"TRUNCATE TABLE orders", ddlBlock, ""},
		{"DROP TABLE orders", ddlBlock, ""},
		{"ALTER TABLE orders DROP COLUMN email", ddlBlock, ""},
		{"ALTER TABLE orders EXCHANGE PARTITION p01_01 WITH TABLE spare", ddlBlock, ""},
		{"ALTER TABLE customers TRUNCATE PARTITION p01_01", ddlSkip, "not_replicated"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			h := newHandler(t, nil, mapTable("orders", "orders"))
			h.rowsOnly = true
			if got := plan(t, h, tt.query); got.action != tt.action || got.kind != tt.kind {
				t.Errorf("decision = %+v, want action %d kind %q", got, tt.action, tt.kind)
			}
		})
	}
}

// A failure means the MySQL engine, which mirrors its source, stopped refusing
// the statement that empties part of it.
func TestASQLTargetStillStopsForATruncatedPartition(t *testing.T) {
	h := newHandler(t, nil, mapTable("orders", "orders"))
	if got := plan(t, h, "ALTER TABLE orders TRUNCATE PARTITION p01_01"); got.action != ddlBlock {
		t.Errorf("action = %v, want it blocked", got.action)
	}
}

func TestAPassedOverStatementIsReportedAndSendsNothing(t *testing.T) {
	r := documentReader(oneChange(""))
	var told []string
	r.OnRetained = func(statement string) { told = append(told, statement) }

	for _, statement := range []string{
		"ALTER TABLE orders TRUNCATE PARTITION p01_01",
		"ALTER TABLE orders ADD COLUMN memo VARCHAR(10)",
	} {
		if err := r.OnDDL(nil, mysql.Position{Name: "b.1", Pos: 4}, query(statement)); err != nil {
			t.Fatalf("OnDDL(%q): %v", statement, err)
		}
	}
	if len(told) != 1 || !strings.Contains(told[0], "TRUNCATE") {
		t.Errorf("told of %v, want only the statement that removed rows", told)
	}
	if len(r.out) != 0 || len(r.tx) != 0 {
		t.Errorf("%d events queued and %d pending, want none", len(r.out), len(r.tx))
	}
}

func serverAt(gtid string) *fakeDB {
	return &fakeDB{replies: []reply{{
		match:   "SHOW MASTER STATUS",
		columns: masterStatusColumns,
		rows:    masterStatus("binlog.000007", 157, gtid),
	}}}
}

func TestAPositionForABatchedCopyNeedsGTIDs(t *testing.T) {
	cfg := config.SyncConfig{Type: "mysql", SourceConnection: "u:secret@tcp(h:3306)/shop"}

	const set = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"
	pos, err := PinPosition(context.Background(), serverAt(set).open(t), cfg, nil)
	if err != nil {
		t.Fatalf("PinPosition: %v", err)
	}
	if !strings.Contains(pos.Payload, set) || !strings.Contains(pos.Payload, "h:3306/shop") {
		t.Errorf("position = %s, want the GTID set and the server it came from", pos.Payload)
	}
	if strings.Contains(pos.Payload, "secret") {
		t.Errorf("position = %s, holds the password", pos.Payload)
	}

	if _, err := PinPosition(context.Background(), serverAt("").open(t), cfg, nil); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want a source without GTIDs refused", err)
	}
}

// canal reports a position from the goroutine that closes it, and the stream's
// own may still be adding rows. Touching them from both was a data race.
func TestAPositionReportedWhileClosingLeavesTheOpenTransactionAlone(t *testing.T) {
	r := documentReader(oneChange("1"))
	if err := r.OnRow(insertEvent("1", "a", "b")); err != nil {
		t.Fatalf("OnRow: %v", err)
	}
	close(r.done)

	if err := r.OnPosSynced(nil, mysql.Position{Name: "b.1", Pos: 4}, nil, true); err != nil {
		t.Fatalf("OnPosSynced: %v", err)
	}
	if len(r.tx) != 1 || len(r.out) != 0 {
		t.Errorf("%d changes pending and %d handed over, want the one left pending", len(r.tx), len(r.out))
	}
}

func began(t *testing.T, r *Reader) {
	t.Helper()
	if err := r.OnGTID(nil, &replication.GTIDEvent{}); err != nil {
		t.Fatalf("OnGTID: %v", err)
	}
}

func changed(t *testing.T, r *Reader) {
	t.Helper()
	if err := r.OnRow(insertEvent("1", "a", "b")); err != nil {
		t.Fatalf("OnRow: %v", err)
	}
}

func reported(t *testing.T, r *Reader, kind replication.EventType, at uint32) {
	t.Helper()
	header := &replication.EventHeader{EventType: kind, LogPos: at, EventSize: 40}
	if err := r.OnPosSynced(header, mysql.Position{Name: "b.1", Pos: at}, nil, false); err != nil {
		t.Fatalf("OnPosSynced: %v", err)
	}
}

// A SAVEPOINT is reported just as a COMMIT is. Taken for one, it recorded the
// transaction as read when half its rows had been.
func TestASavepointDoesNotEndATransaction(t *testing.T) {
	r := documentReader(oneChange("k"))
	began(t, r)
	changed(t, r)
	reported(t, r, replication.QUERY_EVENT, 100)
	if len(r.out) != 0 {
		t.Fatal("the rows before the savepoint were handed over by themselves")
	}
	changed(t, r)
	if err := r.OnXID(nil, mysql.Position{Name: "b.1", Pos: 200}); err != nil {
		t.Fatalf("OnXID: %v", err)
	}
	first, last := <-r.out, <-r.out
	if first.EndsTransaction || !last.EndsTransaction {
		t.Errorf("the transaction ends at %v and %v, want at its last row alone",
			first.EndsTransaction, last.EndsTransaction)
	}
}

// logging is a source whose binlog holds this statement wherever it is read.
func logging(t *testing.T, statement string) *sql.DB {
	t.Helper()
	return (&fakeDB{replies: []reply{{
		match:   "SHOW BINLOG EVENTS",
		columns: []string{"Log_name", "Pos", "Event_type", "Server_id", "End_log_pos", "Info"},
		rows:    [][]driver.Value{{"b.1", int64(60), "Query", int64(1), int64(100), statement}},
	}}}).open(t)
}

func TestATableWithoutTransactionsIsHandedOverWhenTheNextChangeBegins(t *testing.T) {
	r := documentReader(oneChange("k"))
	r.Source = logging(t, "COMMIT")
	began(t, r)
	changed(t, r)
	reported(t, r, replication.QUERY_EVENT, 100)
	began(t, r)
	if len(r.out) != 1 {
		t.Fatalf("%d events, want the one row", len(r.out))
	}
	if event := <-r.out; !event.EndsTransaction || !strings.Contains(event.Pos.Payload, "100") {
		t.Errorf("event = %+v, want it to end at the statement that closed it", event)
	}
}

func TestRowsOfAnXATransactionStopTheTask(t *testing.T) {
	r := documentReader(oneChange("k"))
	began(t, r)
	changed(t, r)
	if err := r.OnGTID(nil, &replication.GTIDEvent{}); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want the task stopped", err)
	}
	if len(r.out) != 0 {
		t.Error("rows that may have been rolled back were handed over")
	}
}

// The savepoint is all that is reported after the rows, just as the COMMIT of a
// table without transactions is.
func TestASavepointDoesNotSettleAnXATransaction(t *testing.T) {
	r := documentReader(oneChange("k"))
	r.Source = logging(t, "SAVEPOINT `s1`")
	began(t, r)
	changed(t, r)
	reported(t, r, replication.QUERY_EVENT, 100)
	if err := r.OnGTID(nil, &replication.GTIDEvent{}); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want the task stopped", err)
	}
	if len(r.out) != 0 {
		t.Error("rows that may have been rolled back were handed over")
	}
}

func TestOnlyAStatementThatIsNotTheBeginIsLookedUp(t *testing.T) {
	db := &fakeDB{replies: []reply{{match: "SHOW BINLOG EVENTS", err: errors.New("looked up")}}}
	r := documentReader(oneChange("k"))
	r.Source = db.open(t)
	if err := r.OnGTID(&replication.EventHeader{LogPos: 60}, &replication.GTIDEvent{}); err != nil {
		t.Fatalf("OnGTID: %v", err)
	}
	reported(t, r, replication.QUERY_EVENT, 100)
	if db.wasAsked("SHOW BINLOG EVENTS") {
		t.Error("the BEGIN of an ordinary transaction was looked up on the source")
	}
	// Something else stands where the BEGIN would, so this is not one.
	header := &replication.EventHeader{EventType: replication.QUERY_EVENT, LogPos: 200, EventSize: 40}
	if err := r.OnPosSynced(header, mysql.Position{Name: "b.1", Pos: 200}, nil, false); err == nil {
		t.Error("a statement that is not the BEGIN was not looked up")
	}
}

func TestTheStreamEncryptsWhenTheSourceCan(t *testing.T) {
	for _, tt := range []struct {
		name, want string
		rows       [][]driver.Value
	}{
		{"encrypted", "TLS_AES_128_GCM_SHA256", [][]driver.Value{{"Ssl_cipher", "TLS_AES_128_GCM_SHA256"}}},
		{"not encrypted", "", [][]driver.Value{{"Ssl_cipher", ""}}},
		{"built without TLS", "", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := &fakeDB{replies: []reply{{match: "Ssl_cipher",
				columns: []string{"Variable_name", "Value"}, rows: tt.rows}}}
			got, err := cipherOf(context.Background(), db.open(t))
			if err != nil || got != tt.want {
				t.Errorf("cipher = %q, %v, want %q", got, err, tt.want)
			}
		})
	}
}

func TestARowWithAColumnLeftOutIsNotRendered(t *testing.T) {
	r := documentReader(func(*canal.RowsEvent, bool) ([]*domain.Event, error) {
		t.Error("the row was rendered")
		return nil, nil
	})
	event := insertEvent("1", "a", "b")
	event.Rows[0][2] = notLogged{}
	if err := r.OnRow(event); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want the task stopped", err)
	}
}

// A delete needs the key alone, unless the row has to be written from it.
func TestADeletedRowWithAColumnLeftOutSaysItIsNotWhole(t *testing.T) {
	r := documentReader(func(e *canal.RowsEvent, whole bool) ([]*domain.Event, error) {
		if whole || e.Rows[0][2] != nil {
			t.Errorf("whole = %v and row %v, want it marked as partial and the mark gone", whole, e.Rows[0])
		}
		return nil, nil
	})
	event := insertEvent("1", "a", "b")
	event.Action = canal.DeleteAction
	event.Rows[0][2] = notLogged{}
	if err := r.OnRow(event); err != nil {
		t.Fatalf("OnRow: %v", err)
	}
}
