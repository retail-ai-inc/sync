package mysql

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/siddontang/go-log/loggers"
	"github.com/sirupsen/logrus"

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
		{"ALTER TABLE spare EXCHANGE PARTITION p01_01 WITH TABLE orders", ddlBlock, ""},
		{"ALTER TABLE orders_new RENAME TO orders", ddlBlock, ""},
		{"ALTER TABLE orders_new RENAME TO orders_newer", ddlSkip, "not_replicated"},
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
	r.OnRetained = func(what string) { told = append(told, what) }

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
	if err := r.OnGTID(&replication.EventHeader{LogPos: 60, EventSize: 50}, &replication.GTIDEvent{TransactionLength: 900}); err != nil {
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

func TestAForeignKeyThatChangesItsRowsStopsADocumentTask(t *testing.T) {
	const add = "ALTER TABLE orders ADD CONSTRAINT fk FOREIGN KEY (customer) REFERENCES customers (id) "
	for _, tt := range []struct {
		query       string
		stops       bool
		whenKeeping bool // with ignoreDeleteOps
	}{
		{add + "ON DELETE CASCADE", true, false},
		{add + "ON DELETE SET NULL", true, true},
		{add + "ON UPDATE CASCADE", true, true},
		{add + "ON UPDATE SET NULL ON DELETE CASCADE", true, true},
		{add + "ON DELETE RESTRICT ON UPDATE NO ACTION", false, false},
		{add, false, false},
		{"ALTER TABLE orders ADD COLUMN memo INT, ADD FOREIGN KEY (memo) REFERENCES memos (id) ON UPDATE CASCADE", true, true},
		{"ALTER TABLE orders ADD COLUMN memo INT REFERENCES memos (id) ON DELETE SET NULL", true, true},
		{"CREATE TABLE orders (id INT PRIMARY KEY, c INT, FOREIGN KEY (c) REFERENCES customers (id) ON DELETE CASCADE)", true, false},
		{"ALTER TABLE elsewhere ADD FOREIGN KEY (c) REFERENCES orders (id) ON DELETE CASCADE", false, false},
	} {
		for keeps, stops := range map[bool]bool{false: tt.stops, true: tt.whenKeeping} {
			mappings := mapTable("orders", "orders")
			mappings[0].Tables[0].AdvancedSettings.IgnoreDeleteOps = keeps
			h := newHandler(t, nil, mappings)
			h.rowsOnly = true
			if got := plan(t, h, tt.query); (got.action == ddlBlock) != stops {
				t.Errorf("%s, ignoreDeleteOps %v: decision = %+v, want stopped = %v", tt.query, keeps, got, stops)
			}
		}
	}
}

// The position must stay before the statement: after it, a restart would go on
// as if the constraint had never been seen.
func TestThePositionDoesNotPassAForeignKeyThatChangesItsRows(t *testing.T) {
	r := documentReader(oneChange(""))
	err := r.OnDDL(nil, mysql.Position{Name: "b.1", Pos: 400},
		query("ALTER TABLE orders ADD FOREIGN KEY (customer) REFERENCES customers (id) ON DELETE SET NULL"))
	if !errors.Is(err, domain.ErrUnrecoverable) || !strings.Contains(err.Error(), "ON DELETE SET NULL") {
		t.Errorf("err = %v, want the task stopped with the rule named", err)
	}
	if len(r.out) != 0 {
		t.Errorf("handed over %+v, want no position", <-r.out)
	}
}

func TestTheTextOfAPassedOverStatementStaysOutOfTheLog(t *testing.T) {
	var log bytes.Buffer
	var told []string
	r := documentReader(oneChange(""))
	logger := logrus.New()
	logger.SetOutput(&log)
	logger.SetLevel(logrus.DebugLevel)
	r.Logger = logger
	r.OnRetained = func(what string) { told = append(told, what) }
	r.AllowDDL = func(string) (bool, error) { return true, nil }

	for _, statement := range []string{
		"ALTER TABLE orders ADD COLUMN phone VARCHAR(20) DEFAULT 'a-secret' COMMENT 'a-secret'",
		"ALTER TABLE orders TRUNCATE PARTITION p01_01 /* a-secret */",
		"ALTER TABLE orders DROP COLUMN phone /* a-secret */",
		"ALTER TABLE elsewhere ADD COLUMN phone VARCHAR(20) DEFAULT 'a-secret'",
		"CREATE USER 'x'@'%' IDENTIFIED BY 'a-secret'",
		"SET @x = 'a-secret'",
		"ALTER TABLE orders NOT A STATEMENT 'a-secret'",
	} {
		if err := r.OnDDL(nil, mysql.Position{Name: "b.7", Pos: 400}, query(statement)); err != nil {
			t.Fatalf("OnDDL(%q): %v", statement, err)
		}
		for len(r.out) > 0 {
			<-r.out
		}
	}
	if strings.Contains(log.String()+strings.Join(told, ""), "a-secret") {
		t.Errorf("a value from a statement was shown:\n%s%v", log.String(), told)
	}
	for _, want := range []string{"ALTER TABLE shop.orders (ADD COLUMN) at (b.7, 400)",
		"ALTER TABLE shop.orders (DROP COLUMN) at (b.7, 400)", "bytes at (b.7, 400)"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("the log lacks %q:\n%s", want, log.String())
		}
	}
	r.AllowDDL = func(string) (bool, error) { return false, errors.New("no control database") }
	if err := r.OnDDL(nil, mysql.Position{Name: "b.7", Pos: 400}, query("TRUNCATE TABLE orders /* a-secret */")); err == nil {
		t.Error("the task went on without its control database")
	}
	if strings.Contains(log.String(), "a-secret") || !strings.Contains(log.String(), "TRUNCATE TABLE shop.orders") {
		t.Errorf("the log shows a value or lacks the statement's kind:\n%s", log.String())
	}
	if len(told) != 1 || told[0] != "ALTER TABLE shop.orders (TRUNCATE PARTITION) at (b.7, 400)" {
		t.Errorf("told of %q, want the table, what was done and where", told)
	}
}

// The error ends in the log and in an alert. The operator knows the statement, and
// acknowledges it by its own text.
func TestARefusalShowsNoValueOfTheStatement(t *testing.T) {
	const statement = "ALTER TABLE orders DROP COLUMN phone, ADD COLUMN mail VARCHAR(20) DEFAULT 'a-secret' COMMENT 'a-secret' /* a-secret */"
	r := documentReader(oneChange(""))
	asked := ""
	r.AllowDDL = func(text string) (bool, error) { asked = text; return false, nil }

	err := r.OnDDL(nil, mysql.Position{Name: "b.7", Pos: 400}, query(statement))
	if !errors.Is(err, domain.ErrUnrecoverable) || strings.Contains(err.Error(), "a-secret") {
		t.Fatalf("err = %v, want the task stopped and no value shown", err)
	}
	for _, want := range []string{"shop.orders", "(b.7, 400)", "drop column `phone`", "ddl-acknowledgements"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to name %s", err, want)
		}
	}
	if asked != statement {
		t.Errorf("looked for an acknowledgement of %q, want the statement as it was run", asked)
	}
}

type errorLines struct {
	loggers.Advanced
	lines []string
}

func (l *errorLines) Error(args ...interface{}) { l.lines = append(l.lines, fmt.Sprint(args...)) }
func (l *errorLines) Errorf(format string, args ...interface{}) {
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

// canal says so itself, in its own log, and never hands the statement over.
func TestAStatementCanalCannotParseStaysOutOfItsLog(t *testing.T) {
	r := documentReader(oneChange(""))
	r.Config.SourceConnection = "u:p@tcp(h:3306)/shop"
	cfg, err := r.canalConfig(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	logger, ok := cfg.Logger.(withoutStatements)
	if !ok {
		t.Fatalf("canal logs to a %T, which shows statements", cfg.Logger)
	}
	out := &errorLines{}
	logger.Advanced = out
	logger.Errorf("parse query(%s) err %v, will skip this event", "CREATE TRIGGER x 'a-secret'", errors.New("near 'a-secret'"))
	logger.Errorf("connection lost: %v", "why")
	if len(out.lines) != 2 || strings.Contains(out.lines[0], "a-secret") || !strings.Contains(out.lines[0], "CREATE TRIGGER") || out.lines[1] != "connection lost: why" {
		t.Errorf("logged %q, want the statement left out and the other line as it was", out.lines)
	}
}

func TestOnlyWhatMySQLWroteItselfIsShown(t *testing.T) {
	for text, want := range map[string]bool{
		"DROP TABLE `orders` /* generated by server */":                             true,
		"DROP TABLE orders /* a-secret */":                                          false,
		"ALTER TABLE orders ADD n INT DEFAULT 'a-secret' /* generated by server */": false,
	} {
		if got := writtenByServer([]byte(text)); got != want {
			t.Errorf("%s: shown = %t, want %t", text, got, want)
		}
	}
}

func TestTheCertificateIsCheckedForTheHostAlone(t *testing.T) {
	for address, want := range map[string]string{
		"db.example:3306": "db.example", "10.0.0.1:3306": "10.0.0.1", "[2001:db8::1]:3306": "2001:db8::1", "db.example": "db.example",
	} {
		if got := tlsFor(&mysqldriver.Config{Addr: address, TLSConfig: "true"}).ServerName; got != want {
			t.Errorf("%s: the certificate has to name %q, want %q", address, got, want)
		}
	}
}

// The SQL engines go on as before: they pass over a rename onto a mapped name.
func TestASQLTargetStillPassesOverARenameOntoItsTable(t *testing.T) {
	h := newHandler(t, nil, mapTable("orders", "orders"))
	if got := plan(t, h, "ALTER TABLE orders_new RENAME TO orders"); got.action != ddlSkip {
		t.Errorf("action = %v, want it as it was", got.action)
	}
}
