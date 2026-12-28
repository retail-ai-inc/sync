package mysqlmongo

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

func mapped(ignoreDeletes bool) []config.DatabaseMapping {
	return []config.DatabaseMapping{{Tables: []config.TableMapping{{
		SourceTable: "LedgerLines", TargetTable: "LedgerLines",
		AdvancedSettings: config.AdvancedSettings{IgnoreDeleteOps: ignoreDeletes},
	}}}}
}

func rendererTo(log *bytes.Buffer, ignoreDeletes bool) *renderer {
	logger := logrus.New()
	logger.SetOutput(log)
	return &renderer{Mappings: mapped(ignoreDeletes), Logger: logger}
}

func line(id uint64, date string) []interface{} {
	return []interface{}{id, int64(1), "1.0000", date, nil}
}

func renderRows(t *testing.T, r *renderer, action string, rows ...[]interface{}) []*domain.Event {
	t.Helper()

	events, err := r.render(&canal.RowsEvent{Table: ledgerLines(), Action: action, Rows: rows}, true)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	return events
}

func TestAnInsertIsWrittenAsAnUpsertByKey(t *testing.T) {
	events := renderRows(t, rendererTo(&bytes.Buffer{}, false), canal.InsertAction,
		line(1, "2026-01-01"), line(2, "2026-01-01"))

	if len(events) != 2 || events[0].Key == events[1].Key {
		t.Fatalf("events = %v, want two with keys of their own", events)
	}
	model := events[1].Payload.(*mongo.ReplaceOneModel)
	if want := (bson.D{{Key: "Id", Value: int64(2)}}); !reflect.DeepEqual(model.Filter, want) {
		t.Errorf("filter = %v, want %v", model.Filter, want)
	}
	if model.Upsert == nil || !*model.Upsert {
		t.Error("the write is not an upsert, so a replay would fail or be lost")
	}
}

func TestAnUpdateWritesTheRowAsItNowStands(t *testing.T) {
	// The date is part of the MySQL primary key and not of what identifies a row.
	events := renderRows(t, rendererTo(&bytes.Buffer{}, false), canal.UpdateAction,
		line(1, "2026-01-01"), line(1, "2026-01-02"))

	if len(events) != 1 || events[0].Op != domain.OpUpdate {
		t.Fatalf("events = %v, want one update", events)
	}
}

// The row is still there under its new key, so this is not a delete the task was
// told to leave out.
func TestAChangedKeyMovesTheDocumentEvenWhenDeletesAreIgnored(t *testing.T) {
	events := renderRows(t, rendererTo(&bytes.Buffer{}, true), canal.UpdateAction,
		line(1, "2026-01-01"), line(9, "2026-01-01"))

	if len(events) != 2 || events[0].Op != domain.OpDelete || events[1].Op != domain.OpUpdate {
		t.Fatalf("events = %v, want the old document removed and then the new one written", events)
	}
}

func TestADeleteIsCarriedUnlessTheTableSaysOtherwise(t *testing.T) {
	events := renderRows(t, rendererTo(&bytes.Buffer{}, false), canal.DeleteAction, line(1, "2026-01-01"))
	if len(events) != 1 || events[0].Op != domain.OpDelete {
		t.Errorf("events = %v, want one delete", events)
	}

	var log bytes.Buffer
	keeping := rendererTo(&log, true)
	for i := 0; i < 3; i++ {
		if events := renderRows(t, keeping, canal.DeleteAction, line(1, "2026-01-01")); len(events) != 0 {
			t.Errorf("events = %v, want none", events)
		}
	}
	if said := strings.Count(log.String(), "ignoreDeleteOps"); said != 1 {
		t.Errorf("the dropped deletes were reported %d times, want once", said)
	}
}

// The include pattern canal is given is not anchored.
func TestATableWhoseNameOnlyStartsTheSameIsNotReplicated(t *testing.T) {
	table := ledgerLines()
	table.Name = "LedgerLinesArchive"
	events, err := rendererTo(&bytes.Buffer{}, false).render(&canal.RowsEvent{
		Table: table, Action: canal.InsertAction, Rows: [][]interface{}{line(1, "2026-01-01")}}, true)
	if err != nil || len(events) != 0 {
		t.Errorf("events = %v, err = %v, want nothing", events, err)
	}
}

func TestAnUpdateWithoutWholePairsStopsTheTask(t *testing.T) {
	_, err := rendererTo(&bytes.Buffer{}, false).render(&canal.RowsEvent{
		Table: ledgerLines(), Action: canal.UpdateAction, Rows: [][]interface{}{line(1, "2026-01-01")}}, true)
	if !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want the task stopped", err)
	}
}

// A schema change makes canal describe the table afresh, and the rows after it
// have to be read by the new description.
func TestANewDescriptionOfATableReplacesTheOldShape(t *testing.T) {
	r := rendererTo(&bytes.Buffer{}, false)
	renderRows(t, r, canal.InsertAction, line(1, "2026-01-01"))

	wider := ledgerLines()
	wider.AddColumn("Memo", "varchar(10)", "utf8mb4_bin", "")
	events, err := r.render(&canal.RowsEvent{Table: wider, Action: canal.InsertAction,
		Rows: [][]interface{}{append(line(2, "2026-01-01"), "hello")}}, true)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	doc := events[0].Payload.(*mongo.ReplaceOneModel).Replacement.(bson.D)
	if last := doc[len(doc)-1]; last.Key != "Memo" || last.Value != "hello" {
		t.Errorf("last field = %v, want the added column", last)
	}
}

// A refused write is told without its values, so this is how the row is found.
// A text is one of the values, in the key as anywhere: it may be an address.
func TestAWriteIsNamedByTheKeyOfItsRow(t *testing.T) {
	r := rendererTo(&bytes.Buffer{}, false)
	r.Mappings[0].Tables[0].TargetTable = "elsewhere"
	written := renderRows(t, r, canal.InsertAction, line(42, "2026-01-01"))
	removed := renderRows(t, r, canal.DeleteAction, line(43, "2026-01-01"))
	for want, event := range map[string]*domain.Event{
		"the row of shop.LedgerLines with Id=42": written[0],
		"the row of shop.LedgerLines with Id=43": removed[0],
	} {
		if got := rowOf(event); got != want {
			t.Errorf("rowOf = %q, want %q", got, want)
		}
	}

	at := time.Date(2026, 1, 2, 3, 4, 5, 60000000, time.UTC)
	key := bson.D{{Key: "Email", Value: "private@example.com"}, {Key: "Tag", Value: bson.Binary{Data: []byte("private")}},
		{Key: "Day", Value: at.Truncate(24 * time.Hour)}, {Key: "At", Value: at}, {Key: "Total", Value: decimal(t, "1.50")}, {Key: "Rate", Value: 0.5}}
	event := &domain.Event{NS: domain.Namespace{DB: "shop", Object: "orders"},
		Payload: mongo.NewReplaceOneModel().SetFilter(key)}
	const want = "the row of shop.orders with Email=<not shown>, Tag=<not shown>, " +
		"Day=2026-01-02, At=2026-01-02 03:04:05.06, Total=1.50, Rate=0.5"
	if got := rowOf(event); got != want {
		t.Errorf("rowOf = %q, want %q", got, want)
	}
}

// The unique index was checked over the columns rows were found by at the start.
func TestATableWhoseRowsAreFoundByOtherColumnsStopsTheTask(t *testing.T) {
	r := rendererTo(&bytes.Buffer{}, false)
	renderRows(t, r, canal.InsertAction, line(1, "2026-01-01"))

	changed := ledgerLines()
	changed.Columns[0].IsAuto = false
	_, err := r.render(&canal.RowsEvent{Table: changed, Action: canal.InsertAction,
		Rows: [][]interface{}{line(1, "2026-01-02")}}, true)
	if !domain.IsUnrecoverable(err) || !strings.Contains(err.Error(), "(Id, BookedOn)") {
		t.Errorf("err = %v, want the task stopped with both keys named", err)
	}
}
