package mysqlmongo

import (
	"errors"
	"reflect"
	"testing"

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
