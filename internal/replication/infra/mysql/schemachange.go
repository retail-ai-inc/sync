package mysql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/go-sql-driver/mysql"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

// MySQL commits a schema change by itself, so the position cannot be recorded
// with it. A task stopped between the two was sent the change again when it
// started, and the target refused it: the column was already there, and the task
// stayed stopped until somebody looked.
//
// So what is about to be done is written down first, with what the tables looked
// like. Meeting the same change again and finding them different, it was done.

// schemaChange is the change a task was last about to make to its target.
type schemaChange struct {
	// Query is the statement, hashed: it can be longer than a position may be.
	Query string `json:"query"`
	// At is when the source made it, which tells it from the same words used again.
	At int64 `json:"at"`
	// Before is the tables' definitions, hashed.
	Before string `json:"before"`

	statement string
	tables    []string
	// again says an earlier attempt wrote this down.
	again bool
}

func (a *Applier) schemaChangeKey() string { return a.CheckpointKey + ":ddl" }

// beforeSchemaChange writes down the schema change a batch holds, or reports
// that an earlier attempt already made it. A batch of rows has none.
func (a *Applier) beforeSchemaChange(ctx context.Context, runs [][]*domain.Event) (*schemaChange, bool, error) {
	if a.Checkpoints == nil || len(runs) != 1 || len(runs[0]) != 1 || runs[0][0].Op != domain.OpSchema {
		return nil, false, nil
	}
	event := runs[0][0]
	stmt, ok := event.Payload.(statement)
	if !ok || len(stmt.alters) == 0 {
		return nil, false, nil
	}
	now, err := a.definitions(ctx, stmt.alters)
	if err != nil {
		var refused *mysql.MySQLError
		if errors.As(err, &refused) {
			// The account may alter the table and not look at it. The change is made as
			// it always was, without this.
			a.Logger.Warnf("[MySQL][DDL] Could not note what %v looks like before changing it: %v",
				stmt.alters, err)
			return nil, false, nil
		}
		return nil, false, err
	}

	change := &schemaChange{Query: hashed(stmt.query), At: event.SourceTime.Unix(), Before: now,
		statement: stmt.query, tables: stmt.alters}
	stored, err := a.Checkpoints.Load(ctx, a.schemaChangeKey())
	if err != nil {
		return nil, false, fmt.Errorf("read the last schema change: %w", err)
	}
	var last schemaChange
	if stored != "" && json.Unmarshal([]byte(stored), &last) == nil &&
		last.Query == change.Query && last.At == change.At {
		if last.Before != now {
			a.Logger.Warnf("[MySQL][DDL] %q was made on the target before this task last stopped, "+
				"so it is not made again", stmt.query)
			return nil, true, nil
		}
		change.again = true
		return change, false, nil
	}
	payload, err := json.Marshal(change)
	if err != nil {
		return nil, false, err
	}
	if err := a.Checkpoints.Save(ctx, a.schemaChangeKey(), string(payload)); err != nil {
		return nil, false, fmt.Errorf("note the schema change about to be made: %w", err)
	}
	return change, false, nil
}

// madeAfterAll reports whether a change the target has just refused was made by
// an earlier attempt: the server goes on with an ALTER whose client has gone.
//
// A first attempt that is refused was not made, and what was written down is
// taken back. Somebody will now change the target by hand, and that must not be
// mistaken for this.
func (a *Applier) madeAfterAll(ctx context.Context, change *schemaChange, err error) bool {
	var refused *mysql.MySQLError
	if !errors.As(err, &refused) {
		return false // the connection went, and with it the answer
	}
	if change.again {
		if now, err := a.definitions(ctx, change.tables); err == nil && now != change.Before {
			a.Logger.Warnf("[MySQL][DDL] %q was still being made on the target when this task "+
				"started, and has been made", change.statement)
			return true
		}
	}
	if err := a.Checkpoints.Save(ctx, a.schemaChangeKey(), "{}"); err != nil {
		a.Logger.Warnf("[MySQL][DDL] Could not take back the note of %q: %v", change.statement, err)
	}
	return false
}

// nextID is left out of a definition: it moves with the rows.
var nextID = regexp.MustCompile(` AUTO_INCREMENT=\d+`)

const errNoSuchTable = 1146

// definitions hashes what the target says the tables look like. One that does
// not exist has a definition too, which is none.
func (a *Applier) definitions(ctx context.Context, tables []string) (string, error) {
	var all strings.Builder
	for _, table := range tables {
		definition, err := a.definition(ctx, table)
		var refused *mysql.MySQLError
		if errors.As(err, &refused) && refused.Number == errNoSuchTable {
			definition, err = "", nil
		}
		if err != nil {
			return "", fmt.Errorf("read the definition of %s: %w", table, err)
		}
		fmt.Fprintf(&all, "%s\x00%s\x00", table, nextID.ReplaceAllString(definition, ""))
	}
	return hashed(all.String()), nil
}

func (a *Applier) definition(ctx context.Context, table string) (string, error) {
	rows, err := a.DB.QueryContext(ctx, "SHOW CREATE TABLE "+table)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	columns, err := rows.Columns() // two for a table, four for a view
	if err != nil {
		return "", err
	}
	if !rows.Next() {
		return "", errors.Join(rows.Err(), sql.ErrNoRows)
	}
	cells := make([]sql.NullString, len(columns))
	scan := make([]interface{}, len(columns))
	for i := range cells {
		scan[i] = &cells[i]
	}
	if err := rows.Scan(scan...); err != nil {
		return "", err
	}
	return cells[1].String, rows.Err()
}

func hashed(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}
