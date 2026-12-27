package mysqlmongo

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/go-mysql-org/go-mysql/schema"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

// What a task has to say, and what both sides have to hold, before a row is
// read.

// checkMappings refuses a configuration this engine would only carry out in
// part.
func checkMappings(mappings []config.DatabaseMapping, sourceDB, targetDB string) error {
	if sourceDB == "" || targetDB == "" {
		return domain.Unrecoverable("the task has to name a database on both sides")
	}

	seen, written := map[string]bool{}, map[string]string{}
	for _, mapping := range mappings {
		if mapping.SourceDatabase != "" && !strings.EqualFold(mapping.SourceDatabase, sourceDB) {
			return domain.Unrecoverable("a mapping reads from %s and the source connection names "+
				"%s: a MySQL to MongoDB task reads one database", mapping.SourceDatabase, sourceDB)
		}
		if mapping.TargetDatabase != "" && mapping.TargetDatabase != targetDB {
			return domain.Unrecoverable("a mapping writes to %s and the target connection names "+
				"%s: a MySQL to MongoDB task writes one database", mapping.TargetDatabase, targetDB)
		}
		for _, table := range mapping.Tables {
			source := strings.ToLower(strings.TrimSpace(table.SourceTable))
			if source == "" {
				return domain.Unrecoverable("a mapping names no source table")
			}
			if seen[source] {
				return domain.Unrecoverable("%s is mapped twice, and only one collection would "+
					"receive it", table.SourceTable)
			}
			seen[source] = true
			if err := checkRules(table); err != nil {
				return err
			}

			target := targetOf(table)
			if other, taken := written[target]; taken {
				return domain.Unrecoverable("%s and %s are both mapped to the collection %s, "+
					"where rows with the same key would overwrite each other",
					other, table.SourceTable, target)
			}
			written[target] = table.SourceTable
		}
	}
	if len(seen) == 0 {
		return domain.Unrecoverable("the task lists no tables. A MySQL to MongoDB task has to " +
			"name them, because each one's collection has to exist with its indexes first")
	}
	return nil
}

// checkRules refuses a field security rule that leaves out its column or its
// type. What reads the rules passes over such a one, and the column it was
// written for would be copied as it is while the task says it is protected.
func checkRules(table config.TableMapping) error {
	if !table.SecurityEnabled {
		return nil
	}
	for _, raw := range table.FieldSecurity {
		rule, _ := raw.(map[string]interface{})
		field, _ := rule["field"].(string)
		kind, _ := rule["securityType"].(string)
		if strings.TrimSpace(field) == "" || strings.TrimSpace(kind) == "" {
			return domain.Unrecoverable("a field security rule of %s names the column %q and the "+
				"type %q. It needs both, the type being %q or %q", table.SourceTable, field, kind,
				masked, encrypted)
		}
	}
	return nil
}

func targetOf(table config.TableMapping) string {
	if table.TargetTable != "" {
		return table.TargetTable
	}
	return table.SourceTable
}

// describeTables reads every mapped table's shape from the source.
func describeTables(ctx context.Context, source *sql.DB, database string,
	mappings []config.DatabaseMapping) ([]sourceTable, error) {

	var tables []sourceTable
	for _, mapping := range mappings {
		for _, mapped := range mapping.Tables {
			var exists int
			if err := source.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables
WHERE table_schema = ? AND table_name = ?`, database, mapped.SourceTable).Scan(&exists); err != nil {
				return nil, fmt.Errorf("look for %s on the source: %w", mapped.SourceTable, err)
			}
			if exists == 0 {
				return nil, domain.Unrecoverable("the source has no table %s.%s",
					database, mapped.SourceTable)
			}
			table, err := schema.NewTableFromSqlDB(source, database, mapped.SourceTable)
			if err != nil {
				return nil, fmt.Errorf("read the shape of %s: %w", mapped.SourceTable, err)
			}
			shape, err := shapeOf(table, policyFor(mappings, table))
			if err != nil {
				return nil, err
			}
			if err := copyableKey(table); err != nil {
				return nil, err
			}
			if err := refuseCascades(ctx, source, table, mapped.AdvancedSettings.IgnoreDeleteOps); err != nil {
				return nil, err
			}
			tables = append(tables, sourceTable{table: table, shape: shape, target: targetOf(mapped)})
		}
	}
	return tables, nil
}

// refuseCascades stops a task whose table is changed by its foreign keys. InnoDB
// carries a cascade out without writing it to the binlog, so the documents would
// go on showing what the rows were before.
func refuseCascades(ctx context.Context, source *sql.DB, table *schema.Table, keepsDeleted bool) error {
	rows, err := source.QueryContext(ctx, `
SELECT constraint_name, update_rule, delete_rule FROM information_schema.referential_constraints
WHERE constraint_schema = ? AND table_name = ?`, table.Schema, table.Name)
	if err != nil {
		return fmt.Errorf("list the foreign keys of %s: %w", table, err)
	}
	defer rows.Close()
	changes := func(rule string) bool { return rule == "CASCADE" || rule == "SET NULL" || rule == "SET DEFAULT" }
	for rows.Next() {
		var name, onUpdate, onDelete string
		if err := rows.Scan(&name, &onUpdate, &onDelete); err != nil {
			return fmt.Errorf("list the foreign keys of %s: %w", table, err)
		}
		if changes(onUpdate) || (changes(onDelete) && (onDelete != "CASCADE" || !keepsDeleted)) {
			return domain.Unrecoverable("the foreign key %s of %s changes its rows when the parent "+
				"changes (ON UPDATE %s, ON DELETE %s). MySQL does not write those changes to the "+
				"binlog, so they would never reach the documents. Make it RESTRICT and change the "+
				"rows from the application", name, table, onUpdate, onDelete)
		}
	}
	return rows.Err()
}

// checkCollections refuses a target whose collections are not ready.
//
// They are not created here. MongoDB would make one on the first write, without
// the validator and without the indexes its migration declares, and the
// migration would then find it already there. The unique index is required
// because it is what makes "one row, one document" hold, and because every
// write looks its document up by that key.
func checkCollections(ctx context.Context, target *mongo.Database, tables []sourceTable) error {
	names, err := target.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return fmt.Errorf("list the target's collections: %w", err)
	}
	for _, table := range tables {
		if !slices.Contains(names, table.target) {
			return domain.Unrecoverable("the target has no collection %s.%s. Run its migration "+
				"first: created by the first write, it would have neither its validator nor its "+
				"indexes", target.Name(), table.target)
		}
		specs, err := target.Collection(table.target).Indexes().ListSpecifications(ctx)
		if err != nil {
			return fmt.Errorf("list the indexes of %s: %w", table.target, err)
		}
		if !hasUniqueIndex(specs, table.shape.identityNames()) {
			return domain.Unrecoverable("the collection %s.%s has no unique index on (%s), which "+
				"is what a row of %s is matched to its document by. Create it first",
				target.Name(), table.target, strings.Join(table.shape.identityNames(), ", "),
				table.shape.name)
		}
	}
	return nil
}

// hasUniqueIndex reports whether an index is unique over exactly these fields,
// in any order.
func hasUniqueIndex(specs []mongo.IndexSpecification, fields []string) bool {
	for _, spec := range specs {
		implicit := spec.Name == "_id_"
		if !implicit && (spec.Unique == nil || !*spec.Unique) {
			continue
		}
		elements, err := spec.KeysDocument.Elements()
		if err != nil || len(elements) != len(fields) {
			continue
		}
		covered := true
		for _, element := range elements {
			covered = covered && slices.Contains(fields, element.Key())
		}
		if covered {
			return true
		}
	}
	return false
}
