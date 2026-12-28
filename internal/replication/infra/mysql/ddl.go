package mysql

import (
	"fmt"
	"slices"
	"strings"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/model"

	// The parser builds literal values through a driver that has to be
	// registered. Without one every literal restores as nothing at all, so a
	// column declared DEFAULT 'new' was rewritten for the target as "DEFAULT"
	// with no value — a syntax error that stopped replication on the first
	// schema change and could not be got past without editing the source.
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"

	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/replication/infra/discovery"
)

type ddlAction int

const (
	// ddlSkip: the statement touches nothing this task replicates.
	ddlSkip ddlAction = iota
	// ddlApply: the statement was rewritten for the target and should run.
	ddlApply
	// ddlBlock: the statement would destroy replicated data on the target.
	ddlBlock
	// ddlNotSchema: the statement is not a schema change at all. It is dropped
	// like a skip and, unlike a skip, is not counted as one: the binlog carries
	// a BEGIN and a COMMIT per transaction as query events, and counting those
	// as schema changes deliberately not carried through reported tens of them
	// a second on a busy source. A refusal metric that says that is a metric
	// nobody can read.
	ddlNotSchema
	// ddlPass: the statement names a replicated table and the target needs
	// nothing done for it, on a target that has no schema of its own. Unlike a
	// skip it is said out loud, because it did happen to replicated data.
	ddlPass
)

const (
	// kindRowsRetained: the source dropped rows and the target keeps them.
	kindRowsRetained = "rows_retained"
	// kindNoTargetSchema: the target has no schema for the change to apply to.
	kindNoTargetSchema = "no_target_schema"
)

type ddlDecision struct {
	action ddlAction
	// query is the statement rewritten with the target's names, set when the
	// action is ddlApply.
	query string
	// alters names the target tables query is about, quoted.
	alters []string
	// reason explains a skip or a block, for the log and for the error an
	// operator will read.
	reason string
	// what names the statement without its text: what it does, and to which of the
	// source's tables.
	what string
	// kind is the same thing as reason in one of a fixed set of words, for a metric
	// label. reason carries a database name, and a label whose values are
	// unbounded is a series count nobody planned for.
	kind string
}

// notASchemaChange reports whether a statement changes no schema at all.
//
// The binlog carries these as query events beside the real DDL: a BEGIN and a
// COMMIT for every transaction, and whatever the session set along the way.
// They parse, they name no table, and they used to be counted as schema changes
// this task refused to carry -- twenty-five a second on a shared server, which
// is what an operator would have read as the two schemas coming apart.
func notASchemaChange(stmt ast.StmtNode) bool {
	switch stmt.(type) {
	case *ast.BeginStmt, *ast.CommitStmt, *ast.RollbackStmt,
		*ast.SavepointStmt, *ast.ReleaseSavepointStmt,
		*ast.SetStmt, *ast.SetSessionStatesStmt, *ast.UseStmt:
		return true
	}
	return false
}

// tableRefs reports every table name a DDL statement names, as pointers into
// the tree so they can be rewritten in place.
func tableRefs(stmt ast.StmtNode) []*ast.TableName {
	switch s := stmt.(type) {
	case *ast.CreateTableStmt:
		refs := []*ast.TableName{s.Table}
		if s.ReferTable != nil {
			refs = append(refs, s.ReferTable)
		}
		return refs
	case *ast.AlterTableStmt:
		return []*ast.TableName{s.Table}
	case *ast.DropTableStmt:
		return s.Tables
	case *ast.TruncateTableStmt:
		return []*ast.TableName{s.Table}
	case *ast.RenameTableStmt:
		var refs []*ast.TableName
		for _, pair := range s.TableToTables {
			refs = append(refs, pair.OldTable, pair.NewTable)
		}
		return refs
	case *ast.CreateIndexStmt:
		return []*ast.TableName{s.Table}
	case *ast.DropIndexStmt:
		return []*ast.TableName{s.Table}
	case *ast.CreateViewStmt:
		return []*ast.TableName{s.ViewName}
	}
	return nil
}

// swappedWith reports the other table of an ALTER TABLE that renames one or
// exchanges a partition with one. What was the replicated table's name is then
// another's rows, with its foreign keys. tableRefs leaves it out, and the SQL
// targets go by that.
func swappedWith(stmt ast.StmtNode) []*ast.TableName {
	var refs []*ast.TableName
	if alter, ok := stmt.(*ast.AlterTableStmt); ok {
		for _, spec := range alter.Specs {
			if spec.NewTable != nil {
				refs = append(refs, spec.NewTable)
			}
		}
	}
	return refs
}

// isDestructive reports whether a statement removes data or the structure that
// holds it. Such a statement is never applied to the target automatically: a
// mistaken DROP at the source would otherwise take the disaster-recovery copy
// with it, and that copy is the only thing left to recover from.
func isDestructive(stmt ast.StmtNode) (bool, string) {
	switch s := stmt.(type) {
	case *ast.DropTableStmt:
		return true, "drops a replicated table"
	case *ast.TruncateTableStmt:
		return true, "truncates a replicated table"
	case *ast.DropDatabaseStmt:
		return true, "drops a database"
	case *ast.RenameTableStmt:
		return true, "renames a replicated table, which the task's mappings still address by its old name"
	case *ast.AlterTableStmt:
		for _, spec := range s.Specs {
			switch spec.Tp {
			case ast.AlterTableDropColumn:
				return true, "drops a column"
			case ast.AlterTableDropPrimaryKey:
				return true, "drops the primary key the replicated updates and deletes are addressed by"
			case ast.AlterTableDropPartition:
				return true, "drops a partition"
			case ast.AlterTableTruncatePartition:
				return true, "truncates a partition"
			case ast.AlterTableExchangePartition:
				return true, "exchanges a partition with another table, which moves its rows out of the replicated one"
			case ast.AlterTableRenameTable:
				return true, "renames a replicated table, which the task's mappings still address by its old name"
			}
		}
	}
	return false, ""
}

// planWithoutSchema decides what a schema change to a replicated table means to
// a target that holds documents.
//
// Emptying or dropping a partition is how the source sheds rows it no longer
// keeps, and the target is where they are kept, so it is passed over. That
// covers those two statements and nothing wider: truncating the whole table is
// as likely a mistake as a decision, exchanging a partition brings rows in that
// the binlog never carries, and dropping a column makes the next change to an old
// row remove the field from its document. Those stop the task, and an operator
// lets them past.
func planWithoutSchema(stmt ast.StmtNode, keepsDeleted bool) ddlDecision {
	if removesOnlyPartitions(stmt) {
		return ddlDecision{action: ddlPass, kind: kindRowsRetained,
			reason: "removes a partition's rows from the source, and the target keeps them"}
	}
	if destructive, why := isDestructive(stmt); destructive {
		return ddlDecision{action: ddlBlock, reason: why}
	}
	if renamesColumn(stmt) {
		return ddlDecision{action: ddlBlock, reason: renamed}
	}
	if rules := addsCascade(stmt, keepsDeleted); rules != "" {
		return ddlDecision{action: ddlBlock, reason: "adds a foreign key that changes the table's " +
			"rows when the parent changes (" + rules + "), and MySQL does not write those changes " +
			"to the binlog. Make it RESTRICT on the source, and correct the documents of the rows " +
			"it has changed since"}
	}
	return ddlDecision{action: ddlPass, kind: kindNoTargetSchema,
		reason: "changes the table's shape, and the target has none. Documents take " +
			"the new shape when their row next changes; the ones already written are " +
			"left as they are"}
}

// ChangesRows reports whether a foreign key with these rules changes the rows of
// its own table. InnoDB carries that out without writing it to the binlog. A row
// deleted that way is no loss to a target that keeps deleted rows.
func ChangesRows(onUpdate, onDelete string, keepsDeleted bool) bool {
	changes := func(rule string) bool { return rule == "CASCADE" || rule == "SET NULL" || rule == "SET DEFAULT" }
	return changes(onUpdate) || (changes(onDelete) && (onDelete != "CASCADE" || !keepsDeleted))
}

// addsCascade gives the rules of the first foreign key a statement adds that
// changes its table's rows, and nothing when there is none. The one written
// beside a column counts too: MySQL 8 ignores it and later ones do not.
func addsCascade(stmt ast.StmtNode, keepsDeleted bool) string {
	var constraints []*ast.Constraint
	var columns []*ast.ColumnDef
	switch s := stmt.(type) {
	case *ast.CreateTableStmt:
		constraints, columns = s.Constraints, s.Cols
	case *ast.AlterTableStmt:
		for _, spec := range s.Specs {
			if spec.Constraint != nil {
				constraints = append(constraints, spec.Constraint)
			}
			constraints = append(constraints, spec.NewConstraints...)
			columns = append(columns, spec.NewColumns...)
		}
	}
	var keys []*ast.ReferenceDef
	for _, constraint := range constraints {
		keys = append(keys, constraint.Refer)
	}
	for _, column := range columns {
		for _, option := range column.Options {
			keys = append(keys, option.Refer)
		}
	}
	for _, key := range keys {
		if key == nil {
			continue
		}
		onUpdate, onDelete := key.OnUpdate.ReferOpt.String(), key.OnDelete.ReferOpt.String()
		if ChangesRows(onUpdate, onDelete, keepsDeleted) {
			return strings.TrimSpace("ON UPDATE " + ruleOr(onUpdate) + ", ON DELETE " + ruleOr(onDelete))
		}
	}
	return ""
}

// ruleOr spells out the rule of a foreign key that names none.
func ruleOr(rule string) string {
	if rule == "" {
		return "NO ACTION"
	}
	return rule
}

// summaryOf says what a statement does and to which tables, and nothing that was
// written in it beside their names.
func summaryOf(stmt ast.StmtNode, defaultSchema string) string {
	kind, detail := "a statement", ""
	switch s := stmt.(type) {
	case *ast.CreateTableStmt:
		kind = "CREATE TABLE"
	case *ast.DropDatabaseStmt:
		return "DROP DATABASE " + s.Name.O
	case *ast.DropTableStmt:
		kind = "DROP TABLE"
	case *ast.TruncateTableStmt:
		kind = "TRUNCATE TABLE"
	case *ast.RenameTableStmt:
		kind = "RENAME TABLE"
	case *ast.CreateIndexStmt:
		kind = "CREATE INDEX"
	case *ast.DropIndexStmt:
		kind = "DROP INDEX"
	case *ast.CreateViewStmt:
		kind = "CREATE VIEW"
	case *ast.AlterTableStmt:
		kind = "ALTER TABLE"
		var changes []string
		for _, spec := range s.Specs {
			change, known := alterations[spec.Tp]
			if !known {
				change = "another change"
			}
			if !slices.Contains(changes, change) {
				changes = append(changes, change)
			}
		}
		if len(changes) > 0 {
			detail = " (" + strings.Join(changes, ", ") + ")"
		}
	}
	var tables []string
	for _, ref := range append(tableRefs(stmt), swappedWith(stmt)...) {
		schema := ref.Schema.O
		if schema == "" {
			schema = defaultSchema
		}
		tables = append(tables, schema+"."+ref.Name.O)
	}
	if len(tables) == 0 {
		return kind
	}
	return kind + " " + strings.Join(tables, ", ") + detail
}

// alterations are the parts of an ALTER TABLE that summaryOf has a name for.
var alterations = map[ast.AlterTableType]string{
	ast.AlterTableOption:              "table options",
	ast.AlterTableAddColumns:          "ADD COLUMN",
	ast.AlterTableAddConstraint:       "ADD CONSTRAINT or INDEX",
	ast.AlterTableDropColumn:          "DROP COLUMN",
	ast.AlterTableDropPrimaryKey:      "DROP PRIMARY KEY",
	ast.AlterTableDropIndex:           "DROP INDEX",
	ast.AlterTableDropForeignKey:      "DROP FOREIGN KEY",
	ast.AlterTableModifyColumn:        "MODIFY COLUMN",
	ast.AlterTableChangeColumn:        "CHANGE COLUMN",
	ast.AlterTableRenameColumn:        "RENAME COLUMN",
	ast.AlterTableRenameTable:         "RENAME",
	ast.AlterTableAlterColumn:         "ALTER COLUMN",
	ast.AlterTableRenameIndex:         "RENAME INDEX",
	ast.AlterTableAddPartitions:       "ADD PARTITION",
	ast.AlterTableDropPartition:       "DROP PARTITION",
	ast.AlterTableTruncatePartition:   "TRUNCATE PARTITION",
	ast.AlterTableExchangePartition:   "EXCHANGE PARTITION",
	ast.AlterTableReorganizePartition: "REORGANIZE PARTITION",
}

// renamed is why a statement that renames a column stops a task without a schema.
const renamed = "renames a column, and the documents already written keep the old name until each is " +
	"renamed on the target"

func renamesColumn(stmt ast.StmtNode) bool {
	alter, ok := stmt.(*ast.AlterTableStmt)
	if !ok {
		return false
	}
	for _, spec := range alter.Specs {
		switch spec.Tp {
		case ast.AlterTableRenameColumn:
			return true
		case ast.AlterTableChangeColumn:
			if spec.OldColumnName.Name.O != spec.NewColumns[0].Name.Name.O {
				return true
			}
		}
	}
	return false
}

func removesOnlyPartitions(stmt ast.StmtNode) bool {
	alter, ok := stmt.(*ast.AlterTableStmt)
	if !ok || len(alter.Specs) == 0 {
		return false
	}
	for _, spec := range alter.Specs {
		switch spec.Tp {
		case ast.AlterTableDropPartition, ast.AlterTableTruncatePartition:
		default:
			return false
		}
	}
	return true
}

// replicatesSchema reports whether a database a DDL statement names is the one
// this task reads. Matching on the table name alone, with the database
// discarded and replaced by the target's, meant an ALTER TABLE against some
// other database on the same server that happened to hold a table of the same
// name was rewritten and applied to the disaster-recovery copy.
func (h *MyEventHandler) replicatesSchema(schema string) bool {
	if h.sourceDatabase == "" || schema == "" {
		// There is nothing to compare against: either the handler was built
		// without a source database, or the statement is unqualified and its
		// event carried no default schema. Falling back to the name-only match
		// keeps propagating what was propagated before; refusing here would
		// silently stop replicating schema changes altogether, which is the
		// failure this whole path exists to prevent.
		return true
	}
	return strings.EqualFold(schema, h.sourceDatabase)
}

// targetTableFor reports the target name a source table is replicated to, and
// whether the task replicates it at all. The lookup matches on the table name
// alone; the database the name was qualified with is checked separately, by
// replicatesSchema.
func (h *MyEventHandler) targetTableFor(source string) (string, bool) {
	for _, mapping := range h.mappings {
		for _, table := range mapping.Tables {
			if strings.EqualFold(table.SourceTable, source) {
				// An unnamed target is the source's name, as the stream writes it.
				if table.TargetTable == "" {
					return table.SourceTable, true
				}
				return table.TargetTable, true
			}
		}
	}
	if h.discovering && !discovery.IsInternal(source) {
		// The task lists no tables, so every table is replicated under its own
		// name — schema changes to it included.
		return source, true
	}
	return "", false
}

// keepsDeleted reports whether the task leaves alone what the source deletes from
// a table.
func (h *MyEventHandler) keepsDeleted(source string) bool {
	for _, mapping := range h.mappings {
		for _, table := range mapping.Tables {
			if strings.EqualFold(table.SourceTable, source) {
				return table.AdvancedSettings.IgnoreDeleteOps
			}
		}
	}
	return false
}

// planDDL decides what to do with each statement of a query event: one naming
// no replicated table is skipped, one that would destroy replicated data is
// blocked so an operator decides, and everything else is rewritten with the
// target's names and applied — so a column added at the source exists before
// the first row that uses it arrives.
func (h *MyEventHandler) planDDL(defaultSchema, query string) ([]ddlDecision, error) {
	stmts, _, err := parser.New().Parse(query, "", "")
	if err != nil {
		return nil, fmt.Errorf("parse %q: %w", query, err)
	}

	targetDBName := dsn.GetDatabaseName("mysql", h.TargetConnection)

	decisions := make([]ddlDecision, 0, len(stmts))
	for _, stmt := range stmts {
		if notASchemaChange(stmt) {
			decisions = append(decisions, ddlDecision{
				action: ddlNotSchema,
				reason: "is not a schema change",
			})
			continue
		}

		what := summaryOf(stmt, defaultSchema) // before the names become the target's
		if drop, ok := stmt.(*ast.DropDatabaseStmt); ok && h.rowsOnly && strings.EqualFold(drop.Name.O, h.sourceDatabase) {
			_, why := isDestructive(stmt)
			decisions = append(decisions, ddlDecision{action: ddlBlock, what: what, reason: why + " with every replicated table in it"})
			continue
		}
		refs := tableRefs(stmt)
		if h.rowsOnly {
			refs = append(refs, swappedWith(stmt)...)
		}
		if len(refs) == 0 {
			decisions = append(decisions, ddlDecision{
				action: ddlSkip,
				what:   what,
				reason: "names no table",
				kind:   "no_table",
			})
			continue
		}

		replicated, keepsDeleted := false, true
		var alters []string
		elsewhere := ""
		for _, ref := range refs {
			// An unqualified name means the database the event was issued
			// against, which is what the source server itself would resolve it
			// to.
			schema := ref.Schema.O
			if schema == "" {
				schema = defaultSchema
			}
			if !h.replicatesSchema(schema) {
				elsewhere = schema
				continue
			}
			if target, ok := h.targetTableFor(ref.Name.O); ok {
				replicated = true
				keepsDeleted = keepsDeleted && h.keepsDeleted(ref.Name.O)
				ref.Schema = model.NewCIStr(targetDBName)
				ref.Name = model.NewCIStr(target)
				alters = append(alters, quoteName(targetDBName)+"."+quoteName(target))
			}
		}
		if !replicated {
			reason, kind := "names no replicated table", "not_replicated"
			if elsewhere != "" {
				reason = fmt.Sprintf("names a table in %s, which this task does not read", elsewhere)
				kind = "another_database"
			}
			decisions = append(decisions, ddlDecision{action: ddlSkip, what: what, reason: reason, kind: kind})
			continue
		}

		if h.rowsOnly {
			decision := planWithoutSchema(stmt, keepsDeleted)
			decision.what = what
			decisions = append(decisions, decision)
			continue
		}

		if destructive, why := isDestructive(stmt); destructive {
			decisions = append(decisions, ddlDecision{action: ddlBlock, reason: why})
			continue
		}

		var sb strings.Builder
		// RestoreStringWithoutCharset keeps the introducer off the literal:
		// the driver renders _UTF8MB4'new', which MySQL accepts but which
		// makes every rewritten statement differ from the one it came from.
		ctx := format.NewRestoreCtx(format.DefaultRestoreFlags|format.RestoreStringWithoutCharset, &sb)
		if err := stmt.Restore(ctx); err != nil {
			return nil, fmt.Errorf("rewrite %q for the target: %w", query, err)
		}
		decisions = append(decisions, ddlDecision{action: ddlApply, query: sb.String(), alters: alters})
	}
	return decisions, nil
}
