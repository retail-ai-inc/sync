package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
)

// What a table looked like at the point the stream has reached.
//
// The binlog carries a row's values without their names, and an ENUM as the
// number of its label. canal names them by asking the source what the table
// looks like now, which is a different question when the stream is behind an
// ALTER: a column added while the task was down left it unable to start again,
// and reordering an ENUM swapped its values in silence.
//
// So the shape travels with the position, in the same payload and therefore in
// the same commit, and each ALTER moves it on when the stream reaches it.

// tableShape is a table's columns in the order the binlog writes them.
type tableShape struct {
	Columns []columnShape `json:"cols"`
	Key     []string      `json:"pk"`
	// Gone says the stream is past a statement that dropped the table or gave its
	// name away, and not at the one that makes it again.
	Gone bool `json:"gone,omitempty"`
}

type columnShape struct {
	Name      string `json:"n"`
	Type      string `json:"t"`
	Collation string `json:"c,omitempty"`
	Extra     string `json:"x,omitempty"`
	NotNull   bool   `json:"r,omitempty"`
}

// tracked is one table's shape and the same thing as the library describes it,
// built once so that a renderer can tell a new shape by its pointer.
type tracked struct {
	shape tableShape
	table *schema.Table
}

func track(database, name string, shape tableShape) *tracked {
	table := &schema.Table{Schema: database, Name: name}
	for _, c := range shape.Columns {
		extra := c.Extra
		if strings.Contains(extra, "auto_increment") {
			// An invisible column says so here as well.
			extra = "auto_increment"
		}
		table.AddColumn(c.Name, c.Type, c.Collation, extra)
	}
	for _, key := range shape.Key {
		for i, c := range shape.Columns {
			if strings.EqualFold(c.Name, key) {
				table.PKColumns = append(table.PKColumns, i)
			}
		}
	}
	return &tracked{shape: shape, table: table}
}

// readShape asks the source what a table looks like now.
func readShape(ctx context.Context, db *sql.DB, database, name string) (tableShape, error) {
	var shape tableShape
	rows, err := db.QueryContext(ctx, `
SELECT column_name, column_type, IFNULL(collation_name, ''), extra, is_nullable = 'NO'
FROM information_schema.columns
WHERE table_schema = ? AND table_name = ?
ORDER BY ordinal_position`, database, name)
	if err != nil {
		return shape, fmt.Errorf("read the columns of %s.%s: %w", database, name, err)
	}
	defer rows.Close()
	for rows.Next() {
		var c columnShape
		if err := rows.Scan(&c.Name, &c.Type, &c.Collation, &c.Extra, &c.NotNull); err != nil {
			return shape, fmt.Errorf("read the columns of %s.%s: %w", database, name, err)
		}
		shape.Columns = append(shape.Columns, c)
	}
	if err := rows.Err(); err != nil {
		return shape, fmt.Errorf("read the columns of %s.%s: %w", database, name, err)
	}

	keys, err := db.QueryContext(ctx, `
SELECT column_name FROM information_schema.statistics
WHERE table_schema = ? AND table_name = ? AND index_name = 'PRIMARY'
ORDER BY seq_in_index`, database, name)
	if err != nil {
		return shape, fmt.Errorf("read the primary key of %s.%s: %w", database, name, err)
	}
	defer keys.Close()
	for keys.Next() {
		var key string
		if err := keys.Scan(&key); err != nil {
			return shape, fmt.Errorf("read the primary key of %s.%s: %w", database, name, err)
		}
		shape.Key = append(shape.Key, key)
	}
	if err := keys.Err(); err != nil {
		return shape, fmt.Errorf("read the primary key of %s.%s: %w", database, name, err)
	}
	return shape, nil
}

// readShapes renders the shapes of several tables of one database for a
// position. A map is encoded in key order, so equal shapes are equal text.
func readShapes(ctx context.Context, db *sql.DB, database string, tables []string) (string, error) {
	shapes := map[string]tableShape{}
	for _, name := range tables {
		shape, err := readShape(ctx, db, database, name)
		if err != nil {
			return "", err
		}
		shapes[strings.ToLower(name)] = shape
	}
	text, err := json.Marshal(shapes)
	return string(text), err
}

// loadShapes sets the reader up with the shapes a position was stored with,
// and with the source's own for tables it says nothing about.
func (r *Reader) loadShapes(ctx context.Context, stored string) error {
	if r.Render == nil || r.Source == nil {
		return nil
	}
	known := map[string]tableShape{}
	if stored != "" {
		if err := json.Unmarshal([]byte(stored), &known); err != nil {
			return domain.Unrecoverable("the table shapes stored with this task's position cannot "+
				"be read: %v", err)
		}
	}
	r.shapes = map[string]*tracked{}
	for _, mapping := range r.Config.Mappings {
		for _, table := range mapping.Tables {
			key := strings.ToLower(table.SourceTable)
			shape, ok := known[key]
			if !ok {
				var err error
				if shape, err = readShape(ctx, r.Source, r.conv.sourceDatabase, table.SourceTable); err != nil {
					return err
				}
			}
			r.shapes[key] = track(r.conv.sourceDatabase, table.SourceTable, shape)
		}
	}
	return r.encodeShapes()
}

func (r *Reader) encodeShapes() error {
	shapes := map[string]tableShape{}
	for key, t := range r.shapes {
		shapes[key] = t.shape
	}
	text, err := json.Marshal(shapes)
	r.shapesText = string(text)
	return err
}

// underItsShape restates a row event in the shape its table had when the event
// was written.
func (r *Reader) underItsShape(e *canal.RowsEvent) (*canal.RowsEvent, *tracked, error) {
	key := strings.ToLower(e.Table.Name)
	at, ok := r.shapes[key]
	if !ok {
		return e, nil, sameWidth(e, e.Table, e.Table.Schema, e.Table.Name)
	}
	unfit := len(e.Rows) > 0 && len(e.Rows[0]) != len(at.table.Columns) && len(e.Rows[0]) == len(e.Table.Columns)
	if unfit || at.shape.Gone {
		// A statement the parser could not read changed the table, or made it again as a
		// CREATE TABLE ... SELECT does, so the stream went past it without a word.
		shape, err := readShape(context.Background(), r.Source, e.Table.Schema, e.Table.Name)
		if err != nil {
			return nil, nil, err
		}
		if len(shape.Columns) > 0 { // or it is gone once more, further on
			r.Logger.Warnf("[MySQL] %s was changed by a statement that could not be read. Its rows are "+
				"read by the shape the source reports now from here on", e.Table)
			before := at.table
			at = track(e.Table.Schema, e.Table.Name, shape)
			if r.NewKey != nil && r.NewKey(before, at.table) {
				return nil, nil, domain.Unrecoverable("what a row's document is found by was changed for %s by "+
					"a statement that could not be read, so its documents cannot be followed. Delete this "+
					"task and create it again to copy the table over", e.Table)
			}
			r.shapes[key] = at
			if err := r.encodeShapes(); err != nil {
				return nil, nil, err
			}
		}
	}
	if err := sameWidth(e, at.table, e.Table.Schema, e.Table.Name); err != nil {
		return nil, nil, err
	}
	for _, row := range e.Rows {
		for i := range row {
			row[i] = signedAs(row[i], at.table.Columns[i])
		}
	}
	return &canal.RowsEvent{Table: at.table, Action: e.Action, Rows: e.Rows, Header: e.Header}, at, nil
}

// signedAs undoes canal's reading of an integer's sign where it went by a
// column of another shape. The binlog does not say which integers are unsigned.
func signedAs(value interface{}, c schema.TableColumn) interface{} {
	const mediumRange = 1 << 24
	if c.Type != schema.TYPE_NUMBER && c.Type != schema.TYPE_MEDIUM_INT {
		return value
	}
	if c.IsUnsigned {
		switch v := value.(type) {
		case int8:
			return uint8(v)
		case int16:
			return uint16(v)
		case int32:
			if v < 0 && c.Type == schema.TYPE_MEDIUM_INT {
				return uint32(v + mediumRange)
			}
			return uint32(v)
		case int64:
			return uint64(v)
		}
		return value
	}
	switch v := value.(type) {
	case uint8:
		return int8(v)
	case uint16:
		return int16(v)
	case uint32:
		if c.Type == schema.TYPE_MEDIUM_INT && v >= mediumRange/2 && v < mediumRange {
			return int32(v) - mediumRange
		}
		return int32(v)
	case uint64:
		return int64(v)
	}
	return value
}

// missing names a column that cannot be NULL and arrived without a value, or ""
// when the row is whole. A session may log fewer columns than the server is set
// to, and what it leaves out looks exactly like NULL.
func (t *tracked) missing(row []interface{}) string {
	for i, c := range t.shape.Columns {
		if row[i] != nil || strings.Contains(c.Extra, "GENERATED") {
			continue
		}
		if c.NotNull || slices.Contains(t.table.PKColumns, i) {
			return c.Name
		}
	}
	return ""
}

// readStatement finds out what a statement inside a transaction was, and
// reports whether it was the COMMIT that ends one. It stops the task when the
// statement is a change to one of its tables, logged in place of the rows: canal
// passes over those in silence, and a session can ask for them whatever the
// server is set to. All canal says is that a statement went by, which a
// SAVEPOINT does as well, so the source is asked what it was.
func (r *Reader) readStatement(pos mysql.Position, header *replication.EventHeader) (commits bool, dropped string, err error) {
	if r.Source == nil || header.LogPos <= header.EventSize {
		// Inside a compressed transaction, which has no place of its own. A table
		// without transactions is never compressed, so none of these is its COMMIT.
		return false, "", nil
	}
	if header.LogPos-header.EventSize == r.opened && uint64(header.LogPos) != r.alone {
		return false, "", nil // the BEGIN
	}
	var file, kind, info string
	var from, server, to uint64
	err = r.Source.QueryRowContext(context.Background(), fmt.Sprintf("SHOW BINLOG EVENTS IN '%s' FROM %d LIMIT 1",
		strings.ReplaceAll(pos.Name, "'", "''"), header.LogPos-header.EventSize)).
		Scan(&file, &from, &kind, &server, &to, &info)
	if err != nil {
		return false, "", fmt.Errorf("read the statement at %s:%d from the source's binlog: %w", pos.Name, header.LogPos, err)
	}
	stmts, _, err := parser.New().Parse(info, "", "")
	if err != nil {
		return false, "", nil // a savepoint's name, or cut short; nothing to go by
	}
	database := ""
	for _, stmt := range stmts {
		switch s := stmt.(type) {
		case *ast.UseStmt:
			database = s.DBName
		case *ast.CommitStmt:
			commits = true
		case *ast.DropDatabaseStmt:
			// canal knows it and tells nobody.
			if strings.EqualFold(s.Name.O, r.conv.sourceDatabase) {
				dropped = strings.TrimSpace(transactionNumber.ReplaceAllString(s.Text(), ""))
			}
		}
		for _, table := range changedBy(stmt) {
			in := table.Schema.O
			if in == "" {
				in = database
			}
			if _, ours := r.shapes[strings.ToLower(table.Name.O)]; ours && strings.EqualFold(in, r.conv.sourceDatabase) {
				return false, "", domain.Unrecoverable("a change to %s.%s was logged as a statement and not as "+
					"rows (binlog_format other than ROW), so what it did cannot be read. Have the "+
					"session that made it log rows, then delete this task and create it again to copy "+
					"the table over", in, table.Name.O)
			}
		}
	}
	return commits, dropped, nil
}

// transactionNumber is what the server adds to a statement it shows.
var transactionNumber = regexp.MustCompile(`\s*/\* xid=\d+ \*/\s*$`)

// changedBy lists the tables an INSERT, UPDATE or DELETE may write to.
func changedBy(stmt ast.StmtNode) []*ast.TableName {
	found := &tableNames{}
	switch s := stmt.(type) {
	case *ast.InsertStmt:
		s.Table.Accept(found)
	case *ast.UpdateStmt:
		s.TableRefs.Accept(found)
	case *ast.DeleteStmt:
		if s.Tables != nil {
			return s.Tables.Tables
		}
		s.TableRefs.Accept(found)
	}
	return found.names
}

type tableNames struct{ names []*ast.TableName }

func (t *tableNames) Enter(n ast.Node) (ast.Node, bool) {
	if name, ok := n.(*ast.TableName); ok {
		t.names = append(t.names, name)
	}
	return n, false
}

func (t *tableNames) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// followDDL moves the kept shapes past a statement the stream has reached.
func (r *Reader) followDDL(defaultSchema, query string) error {
	if len(r.shapes) == 0 {
		return nil
	}
	stmts, _, err := parser.New().Parse(query, "", "")
	if err != nil {
		return nil // said by the caller
	}
	for _, stmt := range stmts {
		if drop, ok := stmt.(*ast.DropDatabaseStmt); ok && strings.EqualFold(drop.Name.O, r.conv.sourceDatabase) {
			for key, at := range r.shapes {
				kept := at.shape
				kept.Gone = true
				r.shapes[key] = &tracked{shape: kept, table: at.table}
			}
		}
		for _, ref := range append(tableRefs(stmt), swappedWith(stmt)...) {
			database := ref.Schema.O
			if database == "" {
				database = defaultSchema
			}
			key := strings.ToLower(ref.Name.O)
			at, ok := r.shapes[key]
			if !ok || !strings.EqualFold(database, r.conv.sourceDatabase) {
				continue
			}
			if givesUpName(stmt, ref) {
				kept := at.shape
				kept.Gone = true
				r.shapes[key] = &tracked{shape: kept, table: at.table}
				continue
			}
			if !movesShape(stmt, ref, at.shape.Gone) {
				// The source is not asked: its answer is of now, and may be ahead of rows
				// the stream has yet to bring.
				continue
			}
			now, err := readShape(context.Background(), r.Source, at.table.Schema, at.table.Name)
			if err != nil {
				return err
			}
			next := now
			switch s := stmt.(type) {
			case *ast.AlterTableStmt:
				if ref == s.Table && !at.shape.Gone {
					next = altered(at.shape, s)
				}
			case *ast.CreateTableStmt:
				if len(s.Cols) > 0 && s.Select == nil {
					next = created(s)
				}
			}
			// The source's own words when they come to the same thing. When they do not,
			// it has been altered again since and the stream has yet to get there.
			if sameShape(next, now) {
				next = now
			}
			if len(next.Columns) == 0 {
				continue // renamed or dropped since, which the stream has yet to get to
			}
			r.shapes[key] = track(at.table.Schema, at.table.Name, next)
		}
	}
	return r.encodeShapes()
}

// givesUpName reports whether there is no table of this name after a statement.
func givesUpName(stmt ast.StmtNode, ref *ast.TableName) bool {
	switch s := stmt.(type) {
	case *ast.DropTableStmt:
		return true
	case *ast.RenameTableStmt:
		return slices.ContainsFunc(s.TableToTables, func(pair *ast.TableToTable) bool { return ref == pair.OldTable })
	case *ast.AlterTableStmt:
		return ref == s.Table && slices.ContainsFunc(s.Specs, func(spec *ast.AlterTableSpec) bool {
			return spec.Tp == ast.AlterTableRenameTable
		})
	}
	return false
}

// movesShape reports whether a statement can change the shape kept for a table it
// names, gone being whether there was one. An index, a TRUNCATE and a view do not,
// nor does lending rows to another table's partition or being what one is made LIKE.
func movesShape(stmt ast.StmtNode, ref *ast.TableName, gone bool) bool {
	switch s := stmt.(type) {
	case *ast.RenameTableStmt:
		return true
	case *ast.AlterTableStmt:
		return ref == s.Table || !slices.ContainsFunc(s.Specs, func(spec *ast.AlterTableSpec) bool {
			return spec.Tp == ast.AlterTableExchangePartition
		})
	case *ast.CreateTableStmt:
		return ref == s.Table && (gone || !s.IfNotExists)
	}
	return false
}

// created is the shape a CREATE TABLE gives, which is all of its columns added to
// none.
func created(stmt *ast.CreateTableStmt) tableShape {
	specs := []*ast.AlterTableSpec{{Tp: ast.AlterTableAddColumns, NewColumns: stmt.Cols}}
	for _, constraint := range stmt.Constraints {
		specs = append(specs, &ast.AlterTableSpec{Tp: ast.AlterTableAddConstraint, Constraint: constraint})
	}
	return altered(tableShape{}, &ast.AlterTableStmt{Specs: specs})
}

// TablesAt gives the tables as a position was stored with, by their names in
// lower case.
func TablesAt(position string) (map[string]*schema.Table, error) {
	var stored binlogCheckpoint
	if _, err := checkpoint.Decode(position, &stored); err != nil {
		return nil, err
	}
	shapes, tables := map[string]tableShape{}, map[string]*schema.Table{}
	if stored.Shapes == "" {
		return tables, nil
	}
	if err := json.Unmarshal([]byte(stored.Shapes), &shapes); err != nil {
		return nil, err
	}
	for name, shape := range shapes {
		tables[name] = track("", name, shape).table
	}
	return tables, nil
}

// blockNewKeys turns the decision to pass over a statement into a refusal where
// it changes what the rows of its table are found by, or the name of a column by
// writing it in other letters. There is one decision for each statement, in their
// order.
func (r *Reader) blockNewKeys(decisions []ddlDecision, defaultSchema, query string) error {
	if r.NewKey == nil || len(r.shapes) == 0 {
		return nil
	}
	stmts, _, err := parser.New().Parse(query, "", "")
	if err != nil || len(stmts) != len(decisions) {
		return nil // not parsed, so there is no decision either
	}
	for i, stmt := range stmts {
		var table *ast.TableName
		switch s := stmt.(type) {
		case *ast.AlterTableStmt:
			table = s.Table
		case *ast.CreateTableStmt:
			table = s.Table
		}
		if table == nil || decisions[i].action != ddlPass {
			continue
		}
		database := table.Schema.O
		if database == "" {
			database = defaultSchema
		}
		at, ok := r.shapes[strings.ToLower(table.Name.O)]
		if !ok || !strings.EqualFold(database, r.conv.sourceDatabase) {
			continue
		}
		var next tableShape
		// Another table's columns, or those of one that was made again by a statement
		// that could not be read: the source is asked, as followDDL does.
		unknown := at.shape.Gone
		switch s := stmt.(type) {
		case *ast.AlterTableStmt:
			next = altered(at.shape, s)
			if !unknown && recased(at.shape, next) {
				decisions[i].action, decisions[i].reason = ddlBlock, renamed
				continue
			}
		case *ast.CreateTableStmt:
			if !movesShape(s, s.Table, at.shape.Gone) {
				continue
			}
			next = created(s)
			unknown = len(s.Cols) == 0 || s.Select != nil
		}
		if unknown {
			if next, err = readShape(context.Background(), r.Source, at.table.Schema, at.table.Name); err != nil {
				return err
			}
			if len(next.Columns) == 0 {
				continue // gone again, which the stream has yet to get to
			}
		}
		if r.NewKey(at.table, track(at.table.Schema, at.table.Name, next).table) {
			decisions[i].action = ddlBlock
			decisions[i].reason = "changes what a row's document is found by: the columns of the primary " +
				"key, their types or their AUTO_INCREMENT. The target needs a unique index on the new key, " +
				"and documents that hold it as the source does"
		}
	}
	return nil
}

// recased reports whether a column is still there with its name in other letters.
// A MODIFY COLUMN does that: MySQL finds the column by any and keeps those it is
// given.
func recased(before, after tableShape) bool {
	return slices.ContainsFunc(before.Columns, func(had columnShape) bool {
		return slices.ContainsFunc(after.Columns, func(has columnShape) bool {
			return had.Name != has.Name && strings.EqualFold(had.Name, has.Name)
		})
	})
}

func holdsBytes(c schema.TableColumn) bool {
	return strings.Contains(strings.ToLower(c.RawType), "blob")
}

// sameShape reports whether two shapes read a row alike. Collations are left
// out: a statement that names none takes the table's, which it does not repeat.
func sameShape(a, b tableShape) bool {
	left, right := track("", "", a).table, track("", "", b).table
	if len(left.Columns) != len(right.Columns) || !slices.Equal(left.PKColumns, right.PKColumns) {
		return false
	}
	for i, l := range left.Columns {
		r := right.Columns[i]
		if l.Name != r.Name || l.Type != r.Type || l.IsUnsigned != r.IsUnsigned || l.IsAuto != r.IsAuto ||
			a.Columns[i].NotNull != b.Columns[i].NotNull {
			return false
		}
		// The rest of a type matters where the value depends on it.
		switch l.Type {
		case schema.TYPE_ENUM, schema.TYPE_SET, schema.TYPE_DATETIME, schema.TYPE_TIMESTAMP, schema.TYPE_BINARY:
			if l.RawType != r.RawType {
				return false
			}
		case schema.TYPE_STRING: // which a BLOB is as well
			if holdsBytes(l) != holdsBytes(r) {
				return false
			}
		}
	}
	return true
}

// altered applies one ALTER TABLE to a shape. Columns are looked up by the
// names they had before the statement, as MySQL does, so two of them can swap.
func altered(shape tableShape, stmt *ast.AlterTableStmt) tableShape {
	type entry struct {
		columnShape
		was string
	}
	columns := make([]*entry, len(shape.Columns))
	for i, c := range shape.Columns {
		columns[i] = &entry{columnShape: c, was: c.Name}
	}
	find := func(name string) int {
		return slices.IndexFunc(columns, func(e *entry) bool { return strings.EqualFold(e.was, name) })
	}
	place := func(e *entry, position *ast.ColumnPosition, otherwise int) {
		at := otherwise
		if position != nil && position.Tp == ast.ColumnPositionFirst {
			at = 0
		} else if position != nil && position.Tp == ast.ColumnPositionAfter {
			after := position.RelativeColumn.Name.O
			if i := slices.IndexFunc(columns, func(c *entry) bool { return strings.EqualFold(c.Name, after) }); i >= 0 {
				at = i + 1
			}
		}
		columns = slices.Insert(columns, min(at, len(columns)), e)
	}
	key := slices.Clone(shape.Key)
	renameKey := func(from, to string) {
		for i := range key {
			if strings.EqualFold(key[i], from) {
				key[i] = to
			}
		}
	}

	for _, spec := range stmt.Specs {
		switch spec.Tp {
		case ast.AlterTableAddColumns:
			for _, def := range spec.NewColumns {
				c, primary := columnOf(def)
				if i := find(c.Name); i >= 0 {
					continue // IF NOT EXISTS, or already in the shape this began with
				}
				place(&entry{columnShape: c, was: c.Name}, spec.Position, len(columns))
				if primary {
					key = []string{c.Name}
				}
			}
		case ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			c, primary := columnOf(spec.NewColumns[0])
			was := c.Name
			if spec.Tp == ast.AlterTableChangeColumn {
				was = spec.OldColumnName.Name.O
			}
			i := find(was)
			if i < 0 {
				continue
			}
			columns = slices.Delete(columns, i, i+1)
			place(&entry{columnShape: c, was: was}, spec.Position, i)
			renameKey(was, c.Name)
			if primary {
				key = []string{c.Name}
			}
		case ast.AlterTableRenameColumn:
			if i := find(spec.OldColumnName.Name.O); i >= 0 {
				columns[i].Name = spec.NewColumnName.Name.O
				renameKey(spec.OldColumnName.Name.O, spec.NewColumnName.Name.O)
			}
		case ast.AlterTableDropColumn:
			if i := find(spec.OldColumnName.Name.O); i >= 0 {
				columns = slices.Delete(columns, i, i+1)
			}
		case ast.AlterTableDropPrimaryKey:
			key = nil
		case ast.AlterTableAddConstraint:
			if spec.Constraint != nil && spec.Constraint.Tp == ast.ConstraintPrimaryKey {
				key = nil
				for _, part := range spec.Constraint.Keys {
					if part.Column != nil {
						key = append(key, part.Column.Name.O)
					}
				}
			}
		}
	}

	next := tableShape{Key: key}
	for _, e := range columns {
		c := e.columnShape
		// A key column cannot be NULL, whether or not its definition says so.
		c.NotNull = c.NotNull || slices.ContainsFunc(key, func(k string) bool { return strings.EqualFold(k, c.Name) })
		next.Columns = append(next.Columns, c)
	}
	return next
}

// columnOf reads a column definition the way information_schema would print it.
func columnOf(def *ast.ColumnDef) (c columnShape, primary bool) {
	c = columnShape{Name: def.Name.Name.O, Type: def.Tp.InfoSchemaStr(), Collation: def.Tp.GetCollate()}
	if c.Collation == "" {
		c.Collation = def.Tp.GetCharset()
	}
	for _, option := range def.Options {
		switch option.Tp {
		case ast.ColumnOptionNotNull:
			c.NotNull = true
		case ast.ColumnOptionPrimaryKey:
			primary, c.NotNull = true, true
		case ast.ColumnOptionAutoIncrement:
			c.Extra = "auto_increment"
		case ast.ColumnOptionCollate:
			c.Collation = option.StrValue
		case ast.ColumnOptionGenerated:
			c.Extra = "VIRTUAL GENERATED"
			if option.Stored {
				c.Extra = "STORED GENERATED"
			}
		}
	}
	return c, primary
}
