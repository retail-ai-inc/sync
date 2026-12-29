//go:build integration

package mysqlmongo

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/replication/app/pipeline"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
	"github.com/retail-ai-inc/sync/test/harness"
)

const sourceDB = "source_db"

// converges is how long a change may take to arrive before it counts as lost.
const converges = 60 * time.Second

// ledger is a table of the kind this engine was written for: partitioned by day
// of the year, so the date is in its primary key, with exact amounts,
// microsecond times and columns that are filled in after the row is written.
const ledger = "CREATE TABLE %s (" + `
  Id bigint unsigned NOT NULL AUTO_INCREMENT,
  AccountId varchar(64) NOT NULL,
  Direction enum('DEBIT','CREDIT') NOT NULL,
  Amount decimal(20,4) NOT NULL,
  Currency char(3) NOT NULL,
  Sequence bigint unsigned DEFAULT NULL,
  Balance decimal(20,4) DEFAULT NULL,
  BookedOn date NOT NULL,
  SettledAt datetime(6) DEFAULT NULL,
  CreatedAt datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  PRIMARY KEY (Id, BookedOn),
  UNIQUE KEY uk_seq (AccountId, Sequence, BookedOn)
) PARTITION BY LIST (MONTH(BookedOn) * 100 + DAYOFMONTH(BookedOn)) (
  PARTITION p01_01 VALUES IN (101),
  PARTITION p01_02 VALUES IN (102),
  PARTITION p01_03 VALUES IN (103),
  PARTITION p12_31 VALUES IN (1231))`

// nullable lists the types a validator accepts for a column that may be NULL.
func nullable(kind string) bson.A { return bson.A{kind, "null"} }

var ledgerValidator = bson.M{"$jsonSchema": bson.M{
	"bsonType": "object",
	"required": bson.A{"Id", "AccountId", "Direction", "Amount", "Currency", "BookedOn", "CreatedAt"},
	"properties": bson.M{
		"Id":        bson.M{"bsonType": "long"},
		"AccountId": bson.M{"bsonType": "string"},
		"Direction": bson.M{"bsonType": "string"},
		"Amount":    bson.M{"bsonType": "decimal"},
		"Currency":  bson.M{"bsonType": "string"},
		"Sequence":  bson.M{"bsonType": nullable("long")},
		"Balance":   bson.M{"bsonType": nullable("decimal")},
		"BookedOn":  bson.M{"bsonType": "date"},
		"SettledAt": bson.M{"bsonType": nullable("date")},
		"CreatedAt": bson.M{"bsonType": "date"},
	},
}}

// pair is one table and the collection it is replicated to.
type pair struct {
	source     *sql.DB
	target     *mongo.Database
	collection *mongo.Collection
	table      string
	cfg        config.SyncConfig
}

func openSource(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("mysql", sourceDSN(t))
	if err != nil {
		t.Fatalf("open the source: %v", err)
	}
	if err := db.Ping(); err != nil {
		t.Fatalf("ping the source: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func sourceDSN(t *testing.T) string {
	host, port := harness.SplitHostPort(t, harness.MySQLSource)
	return dsn.BuildDSNByType("mysql", map[string]string{
		"user": "root", "password": "root", "host": host, "port": port, "database": sourceDB})
}

func targetDSN(t *testing.T, endpoint, database string) string {
	host, port := harness.SplitHostPort(t, endpoint)
	return dsn.BuildDSNByType("mongodb", map[string]string{
		"host": host, "port": port, "database": database, dsn.KeyDirect: "true"})
}

// newPair makes the table and the collection, each as its own migration would.
func newPair(t *testing.T, create string, validator interface{}) *pair {
	t.Helper()

	table := harness.UniqueName("ledger")
	database := "sync_" + table
	p := &pair{source: openSource(t), table: table}

	p.exec(t, fmt.Sprintf(create, table))
	t.Cleanup(func() { _, _ = p.source.Exec("DROP TABLE IF EXISTS " + table) })

	client, err := mongo.Connect(options.Client().ApplyURI(targetDSN(t, harness.MongoTarget, database)))
	if err != nil {
		t.Fatalf("connect to the target: %v", err)
	}
	p.target = client.Database(database)
	p.collection = p.target.Collection(table)
	t.Cleanup(func() {
		_ = p.target.Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})

	opts := options.CreateCollection()
	if validator != nil {
		opts.SetValidator(validator)
	}
	if err := p.target.CreateCollection(context.Background(), table, opts); err != nil {
		t.Fatalf("create the collection: %v", err)
	}
	if _, err := p.collection.Indexes().CreateOne(context.Background(), mongo.IndexModel{
		Keys: bson.D{{Key: "Id", Value: 1}}, Options: options.Index().SetUnique(true)}); err != nil {
		t.Fatalf("create the unique index: %v", err)
	}

	p.cfg = config.SyncConfig{
		ID: harness.UniqueTaskID(), Enable: true, Type: dsn.MySQLToMongoDB,
		SourceConnection: sourceDSN(t),
		TargetConnection: targetDSN(t, harness.MongoTarget, database),
		Mappings: []config.DatabaseMapping{{Tables: []config.TableMapping{{
			SourceTable: table, TargetTable: table,
			AdvancedSettings: config.AdvancedSettings{IgnoreDeleteOps: true},
		}}}},
	}
	return p
}

func (p *pair) exec(t *testing.T, query string, args ...interface{}) {
	t.Helper()

	if _, err := p.source.Exec(query, args...); err != nil {
		t.Fatalf("exec %.120q: %v", query, err)
	}
}

// insert adds rows as one statement, numbered from first within one day.
func (p *pair) insert(t *testing.T, day string, first, n int) {
	t.Helper()

	values := make([]string, 0, n)
	for i := first; i < first+n; i++ {
		values = append(values, fmt.Sprintf("('acc-%d','%s',%d.%04d,'JPY','%s','%s 01:02:03.%06d')",
			i%7, []string{"DEBIT", "CREDIT"}[i%2], i, i%10000, day, day, i%1000000))
	}
	p.exec(t, fmt.Sprintf("INSERT INTO %s (AccountId, Direction, Amount, Currency, BookedOn, CreatedAt) VALUES %s",
		p.table, strings.Join(values, ",")))
}

// settle fills in what a row is written without.
func (p *pair) settle(t *testing.T, where string) {
	t.Helper()

	p.exec(t, fmt.Sprintf("UPDATE %s SET Sequence = Id, Balance = Amount * 2, "+
		"SettledAt = '2026-01-05 10:11:12.654321' WHERE %s", p.table, where))
}

// lines records what the syncer said, for the tests that turn on it.
type lines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lines) has(text string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Contains(l.buf.String(), text)
}

// keepRunning starts the syncer and starts it again after a transient stop, as
// the supervisor does. A stop the supervisor would not retry fails the test.
func (p *pair) keepRunning(t *testing.T) (said *lines, stop func()) {
	t.Helper()

	said = &lines{}
	logger := logrus.New()
	logger.SetOutput(said)
	stop = harness.RunSyncer(t, func(ctx context.Context) error {
		for ctx.Err() == nil {
			err := NewSyncer(p.cfg, logger).Start(ctx)
			if domain.IsUnrecoverable(err) {
				t.Errorf("the task stopped for good: %v", err)
				return err
			}
			if err != nil && ctx.Err() == nil {
				t.Logf("restarting after: %.200v", err)
			}
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
		}
		return nil
	})
	t.Cleanup(stop)
	return said, stop
}

// refusal runs a task that must not run, and returns why it stopped.
func (p *pair) refusal(t *testing.T) error {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), converges)
	defer cancel()
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	err := NewSyncer(p.cfg, logger).Start(ctx)
	if !domain.IsUnrecoverable(err) {
		t.Fatalf("err = %v, want the task stopped for good", err)
	}
	return err
}

// sourceText is every row as MySQL itself prints it. The comparison is of text
// made by each server and not by the code under test.
func (p *pair) sourceText(t *testing.T) map[string]string {
	t.Helper()

	rows, err := p.source.Query(fmt.Sprintf(`SELECT CAST(Id AS CHAR), CONCAT_WS('|', AccountId,
Direction, Amount, Currency, IFNULL(Sequence,'-'), IFNULL(Balance,'-'), BookedOn,
IFNULL(SettledAt,'-'), CreatedAt) FROM %s`, p.table))
	if err != nil {
		t.Fatalf("read the source: %v", err)
	}
	defer rows.Close()

	all := map[string]string{}
	for rows.Next() {
		var id, text string
		if err := rows.Scan(&id, &text); err != nil {
			t.Fatalf("read the source: %v", err)
		}
		all[id] = text
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the source: %v", err)
	}
	return all
}

func (p *pair) targetText(t *testing.T) (map[string]string, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cursor, err := p.collection.Find(ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	var docs []bson.M
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}

	all := map[string]string{}
	for _, doc := range docs {
		id := fmt.Sprint(doc["Id"])
		if _, twice := all[id]; twice {
			t.Fatalf("Id %s is in the collection twice", id)
		}
		show := func(field string) string {
			if doc[field] == nil {
				return "-"
			}
			return fmt.Sprint(doc[field])
		}
		// The date and its companion have to agree, or a query by date and a check by
		// text would speak of different moments.
		for _, field := range []string{"SettledAt", "CreatedAt"} {
			if at, ok := doc[field].(bson.DateTime); ok {
				if raw := show(field + "Raw"); !strings.HasPrefix(raw,
					at.Time().UTC().Format("2006-01-02 15:04:05.000")) {
					t.Fatalf("Id %s: %s is %v and its companion %s", id, field, at.Time().UTC(), raw)
				}
			}
		}
		all[id] = strings.Join([]string{show("AccountId"), show("Direction"), show("Amount"),
			show("Currency"), show("Sequence"), show("Balance"),
			doc["BookedOn"].(bson.DateTime).Time().UTC().Format("2006-01-02"),
			show("SettledAtRaw"), show("CreatedAtRaw")}, "|")
	}
	return all, nil
}

// differs compares every row, and every field of it.
func differs(want, got map[string]string) error {
	if len(want) != len(got) {
		return fmt.Errorf("%d documents for %d rows", len(got), len(want))
	}
	for id, row := range want {
		if got[id] != row {
			return fmt.Errorf("Id %s\n row      %s\n document %s", id, row, got[id])
		}
	}
	return nil
}

func (p *pair) eventuallyMatches(t *testing.T) {
	t.Helper()

	want := p.sourceText(t)
	harness.Eventually(t, converges, func() error {
		got, err := p.targetText(t)
		if err != nil {
			return err
		}
		return differs(want, got)
	})
}

func (p *pair) count(t *testing.T) int {
	t.Helper()

	n, err := p.collection.CountDocuments(context.Background(), bson.D{})
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	return int(n)
}

// smallCopies makes a first copy take many batches, so it can be caught halfway.
func smallCopies(t *testing.T, rows int) {
	t.Helper()

	before := pipeline.StoredTuning
	pipeline.StoredTuning = func() pipeline.Tuning { return pipeline.Tuning{CopyBatchRows: rows} }
	t.Cleanup(func() { pipeline.StoredTuning = before })
}

func TestExistingRowsAreCopiedAndLaterChangesFollow(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 1500)
	p.insert(t, "2026-01-02", 1501, 700)
	p.insert(t, "2025-12-31", 2201, 1)
	p.keepRunning(t)
	p.eventuallyMatches(t)

	p.insert(t, "2026-01-03", 3000, 300)
	p.settle(t, "Id % 3 = 0")
	// Moves rows to another partition, and with them the date in their key.
	p.exec(t, "UPDATE "+p.table+" SET BookedOn = '2026-01-02' WHERE Id BETWEEN 10 AND 20")
	p.eventuallyMatches(t)
}

func TestRowsRemovedFromTheSourceStayInTheArchive(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 50)
	p.insert(t, "2026-01-02", 51, 50)
	said, _ := p.keepRunning(t)
	p.eventuallyMatches(t)
	want := p.sourceText(t)

	p.exec(t, "ALTER TABLE "+p.table+" TRUNCATE PARTITION p01_01")
	p.exec(t, "DELETE FROM "+p.table+" WHERE BookedOn = '2026-01-02' AND Id % 2 = 0")
	// A year later the same partition is filled again.
	p.insert(t, "2027-01-01", 200, 50)
	for id, row := range p.sourceText(t) {
		want[id] = row
	}

	harness.Eventually(t, converges, func() error {
		got, err := p.targetText(t)
		if err != nil {
			return err
		}
		return differs(want, got)
	})
	if len(want) != 150 {
		t.Fatalf("the fixture expects %d rows, want 150", len(want))
	}
	if !said.has("TRUNCATE PARTITION") {
		t.Error("nothing was said about the partition the source emptied")
	}
}

func TestDeletesAreCarriedWhenTheTaskAsksForThem(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.cfg.Mappings[0].Tables[0].AdvancedSettings.IgnoreDeleteOps = false
	p.insert(t, "2026-01-01", 1, 20)
	p.keepRunning(t)
	p.eventuallyMatches(t)

	p.exec(t, "DELETE FROM "+p.table+" WHERE Id <= 5")
	p.eventuallyMatches(t)
}

// The rows already copied are changed while the task is down. Resuming the copy
// from a new position would miss exactly those.
func TestAnInterruptedCopyResumesWithoutLosingWhatChangedMeanwhile(t *testing.T) {
	smallCopies(t, 20)
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 2000)
	p.insert(t, "2026-01-02", 2001, 2000)

	_, stop := p.keepRunning(t)
	harness.Eventually(t, converges, func() error {
		if n := p.count(t); n < 100 {
			return fmt.Errorf("%d documents copied so far", n)
		}
		return nil
	})
	stop()
	copied := p.count(t)
	if copied >= 4000 {
		t.Fatal("the copy finished before it was stopped, so nothing was tested")
	}
	t.Logf("stopped after %d of 4000 rows", copied)

	p.settle(t, "Id <= 50")
	p.insert(t, "2026-01-01", 5000, 10)

	said, _ := p.keepRunning(t)
	p.eventuallyMatches(t)
	if !said.has("Resuming an interrupted first copy") {
		t.Error("the copy started over instead of resuming")
	}
}

// What an interruption between a batch and its progress leaves behind, and what
// a position cleared to have the table copied again does.
//
// The gap in the middle makes batches of new documents follow batches of old
// ones and the other way round; the larger size takes more than one
// transaction for a batch.
func TestACopyOverDocumentsAlreadyThereBringsThemUpToDate(t *testing.T) {
	for _, size := range []struct{ batch, rows int }{{25, 150}, {2 * copyRows, 3 * copyRows}} {
		t.Run(fmt.Sprintf("%d rows in batches of %d", size.rows, size.batch), func(t *testing.T) {
			smallCopies(t, size.batch)
			p := newPair(t, ledger, ledgerValidator)
			p.insert(t, "2026-01-01", 1, size.rows)
			_, stop := p.keepRunning(t)
			p.eventuallyMatches(t)
			stop()

			p.settle(t, "Id % 2 = 0")
			p.insert(t, "2026-01-01", size.rows+100, 10)
			gap := bson.M{"Id": bson.M{"$gt": size.rows / 3, "$lte": 2 * size.rows / 3}}
			if _, err := p.collection.DeleteMany(context.Background(), gap); err != nil {
				t.Fatalf("make a gap in the archive: %v", err)
			}
			if err := PurgeCheckpoints(context.Background(), p.cfg); err != nil {
				t.Fatalf("PurgeCheckpoints: %v", err)
			}
			p.keepRunning(t)
			p.eventuallyMatches(t)
		})
	}
}

func TestStoppingAgainAndAgainWhileTheSourceIsWrittenLosesNothing(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 200)

	quit, written := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(written)
		for i := 1000; ; i += 5 {
			select {
			case <-quit:
				return
			default:
			}
			if _, err := p.source.Exec(fmt.Sprintf("INSERT INTO %s (AccountId, Direction, Amount, "+
				"Currency, BookedOn) VALUES ('w','DEBIT',%d,'JPY','2026-01-02'),('w','CREDIT',%d,'JPY','2026-01-03')",
				p.table, i, i)); err != nil {
				t.Errorf("write: %v", err)
				return
			}
			if _, err := p.source.Exec("UPDATE " + p.table + " SET Balance = Amount, SettledAt = NOW(6) " +
				"WHERE Balance IS NULL ORDER BY Id LIMIT 1"); err != nil {
				t.Errorf("write: %v", err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	for i := 0; i < 5; i++ {
		_, stop := p.keepRunning(t)
		time.Sleep(time.Duration(300+i*350) * time.Millisecond)
		stop()
	}
	close(quit)
	<-written

	p.keepRunning(t)
	p.eventuallyMatches(t)
}

// A batch is applied twice when a restart begins from an older position, which
// is what putting the stored one back amounts to.
func TestApplyingTheSameChangesTwiceChangesNothing(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 30)
	_, stop := p.keepRunning(t)
	p.eventuallyMatches(t)

	// The position is recorded after the copy's last row, so the rows being there
	// does not mean it is.
	store := &checkpoint.MongoStore{Database: p.target, TaskID: p.cfg.ID}
	var older string
	harness.Eventually(t, converges, func() error {
		var err error
		older, err = store.Load(context.Background(), "")
		if err == nil && older == "" {
			err = fmt.Errorf("no position is recorded yet")
		}
		return err
	})
	stop()

	p.insert(t, "2026-01-02", 100, 30)
	p.settle(t, "Id <= 10")
	p.exec(t, "UPDATE "+p.table+" SET BookedOn = '2026-01-03' WHERE Id = 3")
	_, stop = p.keepRunning(t)
	p.eventuallyMatches(t)
	stop()

	if err := store.Save(context.Background(), "", older); err != nil {
		t.Fatalf("put the older position back: %v", err)
	}
	p.keepRunning(t)
	p.insert(t, "2026-01-03", 200, 1) // behind everything replayed
	p.eventuallyMatches(t)
}

// link is a connection to the target that can be cut.
type link struct {
	listener net.Listener
	target   string

	mu    sync.Mutex
	down  bool
	conns []net.Conn
}

func newLink(t *testing.T, target string) *link {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	l := &link{listener: listener, target: target}
	t.Cleanup(func() { _ = listener.Close(); l.cut() })
	go func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			l.carry(in)
		}
	}()
	return l
}

func (l *link) carry(in net.Conn) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.down {
		_ = in.Close()
		return
	}
	out, err := net.Dial("tcp", l.target)
	if err != nil {
		_ = in.Close()
		return
	}
	l.conns = append(l.conns, in, out)
	for _, way := range [][2]net.Conn{{in, out}, {out, in}} {
		go func() {
			_, _ = io.Copy(way[0], way[1])
			_ = way[0].Close()
		}()
	}
}

func (l *link) cut() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = true
	for _, c := range l.conns {
		_ = c.Close()
	}
	l.conns = nil
}

func (l *link) restore() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = false
}

func TestChangesMadeWhileTheTargetIsUnreachableArriveAfterwards(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	through := newLink(t, harness.MongoTarget)
	p.cfg.TargetConnection = targetDSN(t, through.listener.Addr().String(), p.target.Name())

	p.insert(t, "2026-01-01", 1, 100)
	p.keepRunning(t)
	p.eventuallyMatches(t)

	through.cut()
	p.insert(t, "2026-01-02", 1000, 100)
	p.settle(t, "Id <= 40")
	time.Sleep(3 * time.Second)
	if n := p.count(t); n != 100 {
		t.Fatalf("%d documents while the link was down, want the 100 from before", n)
	}
	through.restore()
	p.eventuallyMatches(t)
}

// A document the validator refuses is refused every time, so the task has to
// stop and be seen to rather than retry for ever.
func TestARowTheValidatorRefusesStopsTheTask(t *testing.T) {
	strict := bson.M{"Currency": bson.M{"$ne": "XXX"}}

	t.Run("in the copy", func(t *testing.T) {
		p := newPair(t, ledger, strict)
		p.insert(t, "2026-01-01", 1, 3)
		p.exec(t, "UPDATE "+p.table+" SET Currency = 'XXX' WHERE Id = 2")
		if err := p.refusal(t); !strings.Contains(err.Error(), "refused") {
			t.Errorf("err = %v, want the refusal named", err)
		}
	})
	t.Run("in the stream", func(t *testing.T) {
		p := newPair(t, ledger, strict)
		p.insert(t, "2026-01-01", 1, 3)
		stopped := make(chan error, 1)
		logger := logrus.New()
		logger.SetOutput(io.Discard)
		ctx, cancel := context.WithTimeout(context.Background(), converges)
		defer cancel()
		go func() { stopped <- NewSyncer(p.cfg, logger).Start(ctx) }()
		p.eventuallyMatches(t)

		p.exec(t, "UPDATE "+p.table+" SET Currency = 'XXX' WHERE Id = 2")
		if err := <-stopped; !domain.IsUnrecoverable(err) {
			t.Errorf("err = %v, want the task stopped for good", err)
		}
	})
}

// What stopped a task is in the log, and a server explains a refusal with the
// values it was sent. The row they are from is named instead.
func TestARefusedRowIsReportedWithoutItsValues(t *testing.T) {
	const private = "account-of-somebody"
	for name, refused := range map[string]struct {
		validator interface{}
		taken     bool
		want      []string
	}{
		"by the validator": {want: []string{"AccountId", "maxLength"}, validator: bson.M{"$jsonSchema": bson.M{
			"properties": bson.M{"AccountId": bson.M{"bsonType": "string", "maxLength": 10}}}}},
		"by a unique index": {want: []string{"E11000", "index: AccountId_1"}, taken: true},
	} {
		for _, path := range []string{"copy", "stream"} {
			t.Run(path+"/"+name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), converges)
				defer cancel()
				p := newPair(t, ledger, refused.validator)
				if refused.taken {
					if _, err := p.collection.Indexes().CreateOne(ctx, mongo.IndexModel{
						Keys: bson.D{{Key: "AccountId", Value: 1}}, Options: options.Index().SetUnique(true)}); err != nil {
						t.Fatal(err)
					}
					if _, err := p.collection.InsertOne(ctx, bson.M{"Id": int64(999), "AccountId": private}); err != nil {
						t.Fatal(err)
					}
				}
				p.insert(t, "2026-01-01", 1, 3)
				change := func() { p.exec(t, "UPDATE "+p.table+" SET AccountId = ? WHERE Id = 2", private) }
				if path == "copy" {
					change()
				}

				said, stopped := &lines{}, make(chan error, 1)
				logger := logrus.New()
				logger.SetOutput(said)
				logger.SetLevel(logrus.DebugLevel)
				go func() { stopped <- NewSyncer(p.cfg, logger).Start(ctx) }()
				if path == "stream" {
					harness.Eventually(t, converges, func() error {
						if n, err := p.collection.CountDocuments(ctx, bson.M{"Id": bson.M{"$lte": 3}}); n != 3 {
							return fmt.Errorf("%d of 3 rows were copied (%v)", n, err)
						}
						return nil
					})
					change()
				}

				err := <-stopped
				if !domain.IsUnrecoverable(err) {
					t.Fatalf("err = %v, want the task stopped for good", err)
				}
				if strings.Contains(err.Error(), private) || said.has(private) {
					t.Errorf("the value is in the error or the log: %v", err)
				}
				for _, want := range append(refused.want, p.table+" with Id=2") {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("err = %v, want it to name %q", err, want)
					}
				}
			})
		}
	}
}

// The first copy keeps the key of the last row it wrote in MongoDB, as it is, to
// go on from after a stop. A rule for such a column could not be kept there.
func TestAProtectedKeyColumnIsRefusedBeforeAnythingIsWritten(t *testing.T) {
	p := newPair(t, ledger, nil)
	p.insert(t, "2026-01-01", 1, 3)
	p.cfg.Mappings[0].Tables[0].SecurityEnabled = true
	p.cfg.Mappings[0].Tables[0].FieldSecurity = []interface{}{
		map[string]interface{}{"field": "BookedOn", "securityType": "masked"}}

	if err := p.refusal(t); !strings.Contains(err.Error(), "BookedOn") || !strings.Contains(err.Error(), "primary key") {
		t.Errorf("err = %v, want the column named", err)
	}
	for _, name := range []string{p.table, "_sync_checkpoint"} {
		if n, err := p.target.Collection(name).CountDocuments(context.Background(), bson.M{}); err != nil || n != 0 {
			t.Errorf("%s holds %d documents (%v), want none", name, n, err)
		}
	}
}

// A "$" means something else to the filter the stream is read through: such a
// table was copied, and no change to it arrived after that.
func TestATableWithADollarInItsNameIsFollowed(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	name := p.table + "$2026"
	p.exec(t, "RENAME TABLE "+p.table+" TO "+name)
	t.Cleanup(func() { _, _ = p.source.Exec("DROP TABLE IF EXISTS " + name) })
	p.table = name
	p.cfg.Mappings[0].Tables[0].SourceTable = name

	p.insert(t, "2026-01-01", 1, 5)
	p.keepRunning(t)
	p.eventuallyMatches(t)
	p.insert(t, "2026-01-02", 6, 5)
	p.settle(t, "Id <= 7")
	p.eventuallyMatches(t)
}

func TestATargetThatIsNotReadyIsRefused(t *testing.T) {
	t.Run("no collection", func(t *testing.T) {
		p := newPair(t, ledger, nil)
		if err := p.collection.Drop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := p.refusal(t); !strings.Contains(err.Error(), "no collection") {
			t.Errorf("err = %v", err)
		}
		if names, _ := p.target.ListCollectionNames(context.Background(), bson.M{"name": p.table}); len(names) != 0 {
			t.Error("the collection was made without its validator and its indexes")
		}
	})
	t.Run("no unique index", func(t *testing.T) {
		p := newPair(t, ledger, nil)
		if err := p.collection.Indexes().DropOne(context.Background(), "Id_1"); err != nil {
			t.Fatal(err)
		}
		if err := p.refusal(t); !strings.Contains(err.Error(), "unique index on (Id)") {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("a text key in a collection that passes over case", func(t *testing.T) {
		p := newPair(t, "CREATE TABLE %s (Code varchar(20) COLLATE utf8mb4_bin PRIMARY KEY, N int)", nil)
		p.exec(t, "INSERT INTO "+p.table+" VALUES ('a', 1), ('A', 2)")
		if err := p.collection.Drop(context.Background()); err != nil {
			t.Fatal(err)
		}
		loose := &options.Collation{Locale: "en", Strength: 2}
		if err := p.target.CreateCollection(context.Background(), p.table,
			options.CreateCollection().SetCollation(loose)); err != nil {
			t.Fatal(err)
		}
		if _, err := p.collection.Indexes().CreateOne(context.Background(), mongo.IndexModel{
			Keys: bson.D{{Key: "Code", Value: 1}}, Options: options.Index().SetUnique(true).
				SetCollation(&options.Collation{Locale: "simple"})}); err != nil {
			t.Fatal(err)
		}
		if err := p.refusal(t); !strings.Contains(err.Error(), "has a collation") {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("a unique index over some documents", func(t *testing.T) {
		p := newPair(t, ledger, nil)
		if err := p.collection.Indexes().DropOne(context.Background(), "Id_1"); err != nil {
			t.Fatal(err)
		}
		if _, err := p.collection.Indexes().CreateOne(context.Background(), mongo.IndexModel{
			Keys: bson.D{{Key: "Id", Value: 1}}, Options: options.Index().SetUnique(true).
				SetPartialFilterExpression(bson.M{"Id": bson.M{"$gt": 100}})}); err != nil {
			t.Fatal(err)
		}
		if err := p.refusal(t); !strings.Contains(err.Error(), "partialFilterExpression") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestAnAddedColumnArrivesWithTheNextChange(t *testing.T) {
	p := newPair(t, ledger, ledgerValidator)
	p.insert(t, "2026-01-01", 1, 2)
	p.keepRunning(t)
	p.eventuallyMatches(t)

	p.exec(t, "ALTER TABLE "+p.table+" ADD COLUMN Memo varchar(20) DEFAULT 'none' AFTER AccountId")
	p.exec(t, "UPDATE "+p.table+" SET Memo = '済み' WHERE Id = 2")
	harness.Eventually(t, converges, func() error {
		var doc bson.M
		if err := p.collection.FindOne(context.Background(), bson.M{"Id": int64(2)}).Decode(&doc); err != nil {
			return err
		}
		if doc["Memo"] != "済み" {
			return fmt.Errorf("Memo = %v, want what the row holds", doc["Memo"])
		}
		return nil
	})
	p.eventuallyMatches(t)
}

const everyType = "CREATE TABLE %s (" + `
  Id int NOT NULL AUTO_INCREMENT PRIMARY KEY,
  Side varchar(20) NOT NULL,
  Tiny tinyint, Medium mediumint unsigned, Big bigint unsigned, Y year,
  F float, D double, Exact decimal(30,10), B bit(12),
  E enum('a','it''s','b,c'), S set('x','y','w'),
  J json, T time(3), Ts timestamp(6) NULL, Dt datetime NULL, Dt3 datetime(3),
  Fixed binary(6), Vb varbinary(10), Bl blob, Tx text,
  Twice bigint GENERATED ALWAYS AS (Tiny * 2) VIRTUAL,
  Kept bigint GENERATED ALWAYS AS (Tiny * 3) STORED)`

// One set of values written before the task starts and once after, so the copy
// carries one and the stream the other.
func TestTheCopyAndTheStreamStoreEveryTypeAlike(t *testing.T) {
	p := newPair(t, everyType, nil)
	write := func(side string) {
		p.exec(t, "INSERT INTO "+p.table+` (Side,Tiny,Medium,Big,Y,F,D,Exact,B,E,S,J,T,Ts,Dt,Dt3,Fixed,Vb,Bl,Tx)
VALUES (?,-5,16777215,9223372036854775807,2026,1.1234567,0.1,12345678901234567890.0123400000,
b'101010101010','it''s','x,w','{"b": [1, 2.5, "<é>"], "a": null}','-12:34:56.789','2026-03-04 05:06:07.891234',
'2026-03-04 05:06:07','2026-03-04 05:06:07.891',x'01020000',x'ff00',x'00ff','日本 😀')`, side)
		p.exec(t, "INSERT INTO "+p.table+" (Side) VALUES (?)", side+"-null")
	}
	write("copy")
	p.keepRunning(t)
	harness.Eventually(t, converges, func() error {
		if n := p.count(t); n != 2 {
			return fmt.Errorf("%d documents", n)
		}
		return nil
	})
	write("stream")
	harness.Eventually(t, converges, func() error {
		if n := p.count(t); n != 4 {
			return fmt.Errorf("%d documents", n)
		}
		return nil
	})

	read := func(side string) bson.M {
		var doc bson.M
		if err := p.collection.FindOne(context.Background(), bson.M{"Side": side}).Decode(&doc); err != nil {
			t.Fatalf("find %s: %v", side, err)
		}
		for _, own := range []string{"_id", "Id", "Side"} {
			delete(doc, own)
		}
		return doc
	}
	for _, suffix := range []string{"", "-null"} {
		copied, streamed := read("copy"+suffix), read("stream"+suffix)
		for field := range copied {
			if !reflect.DeepEqual(copied[field], streamed[field]) {
				t.Errorf("%s: copied %#v, streamed %#v", field, copied[field], streamed[field])
			}
		}
		if len(copied) != len(streamed) {
			t.Errorf("the copy wrote %d fields and the stream %d", len(copied), len(streamed))
		}
		t.Logf("%v", streamed)
	}
}
