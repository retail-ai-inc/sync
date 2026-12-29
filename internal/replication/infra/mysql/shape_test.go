package mysql

import (
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

func TestAnAlterMovesAShapeAsMySQLWould(t *testing.T) {
	before := tableShape{Key: []string{"id"}, Columns: []columnShape{
		{Name: "id", Type: "bigint unsigned", Extra: "auto_increment", NotNull: true},
		{Name: "side", Type: "enum('D','C')", NotNull: true},
		{Name: "a", Type: "int"},
		{Name: "b", Type: "varchar(9)", Collation: "utf8mb4_bin"},
	}}
	tests := []struct{ alter, want string }{
		{"ADD COLUMN n INT UNSIGNED NOT NULL", "id side a b n | id"},
		{"ADD COLUMN n INT FIRST, ADD COLUMN m INT AFTER side", "n id side m a b | id"},
		{"ADD COLUMN (n INT, m INT)", "id side a b n m | id"},
		{"ADD COLUMN a INT", "id side a b | id"},
		{"MODIFY side ENUM('C','D') NOT NULL AFTER b", "id a b side | id"},
		{"CHANGE a z INT FIRST", "z id side b | id"},
		{"CHANGE id no BIGINT UNSIGNED NOT NULL AUTO_INCREMENT", "no side a b | no"},
		{"RENAME COLUMN a TO b, RENAME COLUMN b TO a", "id side b a | id"},
		{"DROP COLUMN a", "id side b | id"},
		{"DROP PRIMARY KEY, ADD PRIMARY KEY (id, a)", "id side a b | id a"},
		{"ADD INDEX i (a), COMMENT 'x'", "id side a b | id"},
	}
	for _, tt := range tests {
		t.Run(tt.alter, func(t *testing.T) {
			stmts, _, err := parser.New().Parse("ALTER TABLE t "+tt.alter, "", "")
			if err != nil {
				t.Fatal(err)
			}
			after := altered(before, stmts[0].(*ast.AlterTableStmt))
			var names []string
			for _, c := range after.Columns {
				names = append(names, c.Name)
			}
			got := strings.Join(names, " ") + " | " + strings.Join(after.Key, " ")
			if got != tt.want {
				t.Errorf("shape = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestADefinitionReadsAsTheSourcePrintsIt(t *testing.T) {
	stmts, _, err := parser.New().Parse(`ALTER TABLE t ADD COLUMN (
		e ENUM('it''s','b,c') NOT NULL, d DECIMAL(20,4), w DATETIME(6), u BIGINT UNSIGNED,
		x VARBINARY(8), j JSON, s SET('a','b'), l BLOB, m MEDIUMINT, c CHAR(3))`, "", "")
	if err != nil {
		t.Fatal(err)
	}
	printed := tableShape{Columns: []columnShape{
		{Name: "e", Type: "enum('it''s','b,c')", NotNull: true}, {Name: "d", Type: "decimal(20,4)"},
		{Name: "w", Type: "datetime(6)"}, {Name: "u", Type: "bigint unsigned"},
		{Name: "x", Type: "varbinary(8)"}, {Name: "j", Type: "json"}, {Name: "s", Type: "set('a','b')"},
		{Name: "l", Type: "blob"}, {Name: "m", Type: "mediumint"}, {Name: "c", Type: "char(3)"},
	}}
	if got := altered(tableShape{}, stmts[0].(*ast.AlterTableStmt)); !sameShape(got, printed) {
		t.Errorf("shape = %+v\nwant    %+v", got, printed)
	}
}

func TestAnIntegerIsReadWithItsOwnColumnsSign(t *testing.T) {
	shape := tableShape{Columns: []columnShape{
		{Name: "s", Type: "tinyint"}, {Name: "u", Type: "tinyint unsigned"},
		{Name: "ms", Type: "mediumint"}, {Name: "mu", Type: "mediumint unsigned"},
		{Name: "bs", Type: "bigint"}, {Name: "bu", Type: "bigint unsigned"}}}
	columns := track("d", "t", shape).table.Columns
	in := []interface{}{uint8(255), int8(-1), uint32(16777215), int32(-1), uint64(1<<64 - 1), int64(-1)}
	want := []interface{}{int8(-1), uint8(255), int32(-1), uint32(16777215), int64(-1), uint64(1<<64 - 1)}
	for i := range in {
		if got := signedAs(in[i], columns[i]); !reflect.DeepEqual(got, want[i]) {
			t.Errorf("%s: %s, want %s", shape.Columns[i].Type, fmt.Sprintf("%T(%v)", got, got),
				fmt.Sprintf("%T(%v)", want[i], want[i]))
		}
	}
}

func TestAStatementThatChangesTheKeyStopsTheStreamBeforeIt(t *testing.T) {
	shape := tableShape{Key: []string{"id"}, Columns: []columnShape{
		{Name: "id", Type: "bigint", NotNull: true}, {Name: "n", Type: "int"}}}
	for text, want := range map[string]bool{
		"ALTER TABLE orders MODIFY id BIGINT AUTO_INCREMENT":           true,
		"ALTER TABLE shop.orders MODIFY id BIGINT AUTO_INCREMENT":      true,
		"ALTER TABLE elsewhere.orders MODIFY id BIGINT AUTO_INCREMENT": false,
		"ALTER TABLE orders ADD COLUMN m INT":                          false,

		"CREATE TABLE orders (id BIGINT AUTO_INCREMENT PRIMARY KEY, n INT)":               true,
		"CREATE TABLE orders (id BIGINT PRIMARY KEY, m INT)":                              false,
		"CREATE TABLE IF NOT EXISTS orders (id BIGINT AUTO_INCREMENT PRIMARY KEY, n INT)": false,
		"ALTER TABLE orders MODIFY n BIGINT":                                              false,
		"ALTER TABLE orders MODIFY N BIGINT":                                              true,
	} {
		r := documentReader(oneChange(""))
		r.AllowDDL = func(string) (bool, error) { return false, nil }
		r.shapes = map[string]*tracked{"orders": track("shop", "orders", shape)}
		r.NewKey = func(before, after *schema.Table) bool { return before.Columns[0].IsAuto != after.Columns[0].IsAuto }

		decisions, err := r.conv.planDDL("shop", text)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.blockNewKeys(decisions, "shop", text); err != nil {
			t.Fatal(err)
		}
		if got := decisions[0].action == ddlBlock; got != want {
			t.Errorf("%s: blocked = %t, want %t", text, got, want)
		}
		if !want {
			continue
		}
		if err := r.OnDDL(nil, mysql.Position{Name: "b.7", Pos: 400}, query(text)); !domain.IsUnrecoverable(err) {
			t.Errorf("%s: err = %v, want the task stopped", text, err)
		}
		if r.shapes["orders"].table.Columns[0].IsAuto {
			t.Errorf("%s: the shape moved past a statement that was refused", text)
		}
	}
}

// The source's answer is of now, and may be ahead of the statement.
func TestAnAutoIncrementOfLaterIsNotTakenForNow(t *testing.T) {
	now := tableShape{Key: []string{"id"}, Columns: []columnShape{{Name: "id", Type: "bigint", NotNull: true}}}
	later := tableShape{Key: []string{"id"}, Columns: []columnShape{
		{Name: "id", Type: "bigint", NotNull: true, Extra: "auto_increment"}}}
	if sameShape(now, later) {
		t.Error("the two were taken for one")
	}
}

func TestWhichStatementsMoveAShape(t *testing.T) {
	const stays, moves, gone = "stays", "moves", "gone"
	for text, want := range map[string][]string{
		"CREATE INDEX i ON a (n)":                             {stays},
		"DROP INDEX i ON a":                                   {stays},
		"TRUNCATE TABLE a":                                    {stays},
		"CREATE TABLE a (n INT)":                              {moves},
		"CREATE TABLE b LIKE a":                               {moves, stays},
		"CREATE TABLE IF NOT EXISTS a (n INT)":                {stays},
		"DROP TABLE a, b":                                     {gone, gone},
		"RENAME TABLE a TO old, b TO a":                       {gone, moves, gone, moves},
		"ALTER TABLE a ADD COLUMN n INT":                      {moves},
		"ALTER TABLE a RENAME TO b":                           {gone, moves},
		"ALTER TABLE spare EXCHANGE PARTITION p WITH TABLE a": {moves, stays},
	} {
		stmts, _, err := parser.New().Parse(text, "", "")
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, ref := range append(tableRefs(stmts[0]), swappedWith(stmts[0])...) {
			switch {
			case givesUpName(stmts[0], ref):
				got = append(got, gone)
			case movesShape(stmts[0], ref, false):
				got = append(got, moves)
			default:
				got = append(got, stays)
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %v, want %v", text, got, want)
		}
	}
}

func TestATableIsReadAsTheStatementThatMadeItSays(t *testing.T) {
	stmts, _, err := parser.New().Parse("CREATE TABLE IF NOT EXISTS a (id BIGINT AUTO_INCREMENT, day INT, "+
		"side ENUM('C','D') NOT NULL, PRIMARY KEY (id, day), KEY (side))", "", "")
	if err != nil {
		t.Fatal(err)
	}
	create := stmts[0].(*ast.CreateTableStmt)
	if !movesShape(create, create.Table, true) {
		t.Error("the table was gone, and the statement that made it again was passed over")
	}
	want := tableShape{Key: []string{"id", "day"}, Columns: []columnShape{
		{Name: "id", Type: "bigint", Extra: "auto_increment", NotNull: true},
		{Name: "day", Type: "int", NotNull: true}, {Name: "side", Type: "enum('C','D')", NotNull: true}}}
	if got := created(create); !sameShape(got, want) || !reflect.DeepEqual(got.Key, want.Key) {
		t.Errorf("shape = %+v\nwant    %+v", got, want)
	}
}

func TestADroppedDatabaseStopsADocumentTask(t *testing.T) {
	for text, want := range map[string]ddlAction{
		"DROP DATABASE shop":           ddlBlock,
		"DROP SCHEMA IF EXISTS `Shop`": ddlBlock,
		"DROP DATABASE elsewhere":      ddlSkip,
	} {
		r := documentReader(oneChange(""))
		r.shapes = map[string]*tracked{"orders": track("shop", "orders", tableShape{Columns: []columnShape{{Name: "id", Type: "int"}}})}
		decisions, err := r.conv.planDDL("", text)
		if err != nil || len(decisions) != 1 || decisions[0].action != want {
			t.Errorf("%s: %+v (%v), want %v", text, decisions, err, want)
		}
		if err := r.followDDL("", text); err != nil || r.shapes["orders"].shape.Gone != (want == ddlBlock) {
			t.Errorf("%s: gone = %t (%v)", text, r.shapes["orders"].shape.Gone, err)
		}
	}

	r := documentReader(oneChange(""))
	r.AllowDDL = func(string) (bool, error) { return false, nil }
	r.Source = (&fakeDB{replies: []reply{{match: "SHOW BINLOG EVENTS",
		columns: []string{"Log_name", "Pos", "Event_type", "Server_id", "End_log_pos", "Info"},
		rows:    [][]driver.Value{{"b.1", int64(60), "Query", int64(1), int64(100), "DROP DATABASE shop /* xid=8 */"}}}}}).open(t)
	if err := r.OnGTID(&replication.EventHeader{LogPos: 60, EventSize: 50}, &replication.GTIDEvent{TransactionLength: 90}); err != nil {
		t.Fatal(err)
	}
	header := &replication.EventHeader{EventType: replication.QUERY_EVENT, LogPos: 100, EventSize: 40}
	err := r.OnPosSynced(header, mysql.Position{Name: "b.1", Pos: 100}, nil, false)
	if !domain.IsUnrecoverable(err) || strings.Contains(err.Error(), "xid") {
		t.Errorf("err = %v, want the task stopped, and only the statement shown", err)
	}
	if len(r.out) != 0 {
		t.Error("a position past the statement was handed over")
	}

	r.AllowDDL = func(string) (bool, error) { return true, nil }
	r.inTransaction = true
	if err := r.OnPosSynced(header, mysql.Position{Name: "b.1", Pos: 100}, nil, false); err != nil || len(r.out) != 1 {
		t.Errorf("%d positions (%v), want the one past an acknowledged statement", len(r.out), err)
	}
}
