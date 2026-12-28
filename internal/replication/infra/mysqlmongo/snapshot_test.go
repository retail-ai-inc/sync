package mysqlmongo

import (
	"errors"
	"reflect"
	"testing"

	"github.com/go-mysql-org/go-mysql/schema"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

func TestABatchContinuesAfterTheLastKeyWithinItsPartition(t *testing.T) {
	table := ledgerLines()

	first, args, err := batchQuery(table, "p01_01", nil, 500)
	if err != nil {
		t.Fatalf("batchQuery: %v", err)
	}
	const columns = "SELECT `Id`, `Direction`, `Amount`, `BookedOn`, `SettledAt` " +
		"FROM `shop`.`LedgerLines` PARTITION (`p01_01`)"
	if want := columns + " ORDER BY `Id`, `BookedOn` LIMIT ?"; first != want {
		t.Errorf("first batch = %s\nwant          %s", first, want)
	}
	if !reflect.DeepEqual(args, []interface{}{500}) {
		t.Errorf("args = %v, want the limit", args)
	}

	next, args, err := batchQuery(table, "p01_01", []string{"9007199254740993", "2026-01-01"}, 500)
	if err != nil {
		t.Fatalf("batchQuery: %v", err)
	}
	if want := columns + " WHERE (`Id` > ?) OR (`Id` = ? AND `BookedOn` > ?) " +
		"ORDER BY `Id`, `BookedOn` LIMIT ?"; next != want {
		t.Errorf("next batch = %s\nwant         %s", next, want)
	}
	// As an integer: compared as text this id equals its neighbour.
	id := int64(9007199254740993)
	if want := []interface{}{id, id, "2026-01-01", 500}; !reflect.DeepEqual(args, want) {
		t.Errorf("args = %#v, want %#v", args, want)
	}
}

func TestATableWithoutPartitionsIsReadWhole(t *testing.T) {
	query, _, err := batchQuery(ledgerLines(), "", nil, 1)
	if err != nil {
		t.Fatalf("batchQuery: %v", err)
	}
	if want := "SELECT `Id`, `Direction`, `Amount`, `BookedOn`, `SettledAt` " +
		"FROM `shop`.`LedgerLines` ORDER BY `Id`, `BookedOn` LIMIT ?"; query != want {
		t.Errorf("query = %s, want %s", query, want)
	}
}

func TestTheStoredKeyIsTheOneTheNextBatchStartsFrom(t *testing.T) {
	got := keyText(ledgerLines(), []interface{}{int64(12), nil, nil, []byte("2026-01-01"), nil})
	if want := []string{"12", "2026-01-01"}; !reflect.DeepEqual(got, want) {
		t.Errorf("key = %v, want %v", got, want)
	}
	if _, err := keyValues(ledgerLines(), []string{"12"}); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want a key of the wrong width refused", err)
	}
}

func TestAKeyACopyCannotContinueFromIsRefused(t *testing.T) {
	table := ledgerLines()
	if err := copyableKey(table); err != nil {
		t.Errorf("err = %v, want an integer and a date accepted", err)
	}
	table.PKColumns = []int{1}
	if err := copyableKey(table); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want an enum refused: it sorts by number and compares as text", err)
	}
	for rawType, copies := range map[string]bool{"varchar(16)": true, "text": true, "blob": false, "TINYBLOB": false} {
		table := &schema.Table{Schema: "shop", Name: "Files", PKColumns: []int{0}, Columns: []schema.TableColumn{
			{Name: "Hash", Type: schema.TYPE_STRING, RawType: rawType}}}
		if err := copyableKey(table); (err == nil) != copies {
			t.Errorf("a key of %s: err = %v, want it accepted = %t", rawType, err, copies)
		}
	}
}

func TestAMappingThisWouldOnlyPartlyCarryOutIsRefused(t *testing.T) {
	one := func(tables ...config.TableMapping) []config.DatabaseMapping {
		return []config.DatabaseMapping{{Tables: tables}}
	}
	a, b := config.TableMapping{SourceTable: "a"}, config.TableMapping{SourceTable: "b"}

	if err := checkMappings(one(a, b), "shop", "archive"); err != nil {
		t.Errorf("err = %v, want two plain tables accepted", err)
	}

	for name, mappings := range map[string][]config.DatabaseMapping{
		"no tables":               {{}},
		"no source name":          one(config.TableMapping{TargetTable: "x"}),
		"one table twice":         one(a, config.TableMapping{SourceTable: "A", TargetTable: "x"}),
		"two tables, one place":   one(a, config.TableMapping{SourceTable: "b", TargetTable: "a"}),
		"another source database": {{SourceDatabase: "other", Tables: []config.TableMapping{a}}},
		"another target database": {{TargetDatabase: "other", Tables: []config.TableMapping{a}}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := checkMappings(mappings, "shop", "archive"); !errors.Is(err, domain.ErrUnrecoverable) {
				t.Errorf("err = %v, want it refused", err)
			}
		})
	}
	if err := checkMappings(one(a), "shop", ""); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want a connection with no database refused", err)
	}
}

// A rule without its type used to be passed over, and the column was copied in
// clear while the task said it was protected.
func TestAnIncompleteFieldSecurityRuleIsRefused(t *testing.T) {
	mapping := func(enabled bool, rule interface{}) []config.DatabaseMapping {
		return []config.DatabaseMapping{{Tables: []config.TableMapping{{
			SourceTable: "a", SecurityEnabled: enabled, FieldSecurity: []interface{}{
				map[string]interface{}{"field": "Email", "securityType": "masked"}, rule},
		}}}}
	}
	for name, rule := range map[string]interface{}{
		"no type":        map[string]interface{}{"field": "Phone"},
		"an empty type":  map[string]interface{}{"field": "Phone", "securityType": ""},
		"no column":      map[string]interface{}{"securityType": "encrypted"},
		"no rule at all": "Phone",
	} {
		t.Run(name, func(t *testing.T) {
			if err := checkMappings(mapping(true, rule), "shop", "archive"); !errors.Is(err, domain.ErrUnrecoverable) {
				t.Errorf("err = %v, want it refused", err)
			}
			if err := checkMappings(mapping(false, rule), "shop", "archive"); err != nil {
				t.Errorf("err = %v, want rules that are switched off left alone", err)
			}
		})
	}
	whole := map[string]interface{}{"field": "Phone", "securityType": "encrypted"}
	if err := checkMappings(mapping(true, whole), "shop", "archive"); err != nil {
		t.Errorf("err = %v, want whole rules accepted", err)
	}
}

func TestATransactionOfTheCopyIsBoundedByRowsAndBySize(t *testing.T) {
	for _, tt := range []struct {
		name             string
		rows, each, want int
	}{
		{"short rows", 3 * copyRows, 300, copyRows},
		{"fewer than fit", 10, 300, 10},
		{"exactly as many as fit", 16, 1 << 20, 16},
		{"long rows", 60, 1 << 20, 16},
		{"one that is longer by itself", 2, copyBytes + 1, 1},
	} {
		events := make([]*domain.Event, tt.rows)
		for i := range events {
			events[i] = &domain.Event{Bytes: tt.each}
		}
		if got := fitting(events); got != tt.want {
			t.Errorf("%s: %d in one transaction, want %d", tt.name, got, tt.want)
		}
	}
}

func TestOnlyAnIndexOverEveryDocumentKeepsARowToOne(t *testing.T) {
	id := bson.D{{Key: "Id", Value: int32(1)}}
	filter, err := bson.Marshal(bson.M{"Id": bson.M{"$gt": 100}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name  string
		index index
		want  bool
	}{
		{"unique", index{Name: "Id_1", Key: id, Unique: true}, true},
		{"unique as a collation sees it", index{Name: "Id_1", Key: id, Unique: true, Collation: filter}, false},
		{"not unique", index{Name: "Id_1", Key: id}, false},
		{"unique for some documents", index{Name: "Id_1", Key: id, Unique: true, Filter: filter}, false},
		{"unique for documents that have the field", index{Name: "Id_1", Key: id, Unique: true, Sparse: true}, false},
		{"unique with another field", index{Name: "x", Key: append(id, bson.E{Key: "Day", Value: 1}), Unique: true}, false},
	} {
		if got := hasUniqueIndex([]index{tt.index}, []string{"Id"}, true); got != tt.want {
			t.Errorf("%s: accepted = %v, want %v", tt.name, got, tt.want)
		}
	}
	collated := index{Name: "Id_1", Key: id, Unique: true, Collation: filter}
	if !hasUniqueIndex([]index{collated}, []string{"Id"}, false) {
		t.Error("a collation was minded where no text is part of the key")
	}
}
