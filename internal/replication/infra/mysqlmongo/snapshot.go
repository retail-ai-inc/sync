package mysqlmongo

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/internal/replication/app/pipeline"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mysql"
)

// Snapshotter makes the first copy, in batches ordered by primary key, one
// partition at a time.
//
// The MySQL engine copies inside one consistent snapshot, and for a table of
// hundreds of millions of rows that is a transaction open for hours: the source
// keeps every old row version for as long, and an interruption starts it over.
// Here each batch is a read of its own. What makes that correct is the order of
// things: the position is pinned before the first read, so whatever changes a
// row before or after its batch was read is in the stream, and the stream is
// applied after the copy and always writes whole rows.
//
// The same reasoning is why an interrupted copy resumes from the position it
// first pinned and not from a new one. The rows already copied may have changed
// since, and only a stream that begins before they were read carries that.
type Snapshotter struct {
	Config config.SyncConfig
	Source *sql.DB
	Target *mongo.Database
	Tables []sourceTable
	// Progress keeps the copy's position and how far it has got.
	Progress pipeline.Checkpoints
	Logger   logrus.FieldLogger
	Labels   metrics.Labels

	state copyState
	// copying is read from the stream's goroutine.
	copying atomic.Bool
}

// sourceTable is one table this task replicates, as the source describes it.
type sourceTable struct {
	table  *schema.Table
	shape  *shape
	target string
}

// copyKey is where the copy's progress is stored, beside the task's position.
const copyKey = "copy"

const defaultCopyBatch = 1000

// copyState is what an interrupted copy resumes from.
type copyState struct {
	// Position is where the stream begins, pinned when the copy first started.
	Position string                    `json:"position"`
	Tables   map[string]*tableProgress `json:"tables"`
}

type tableProgress struct {
	Done bool `json:"done,omitempty"`
	// Finished names the partitions copied to their end.
	Finished []string `json:"finished,omitempty"`
	// Partition is the one being copied, and After the primary key of the last row
	// written from it.
	Partition string   `json:"partition,omitempty"`
	After     []string `json:"after,omitempty"`
}

// Pin records where the stream begins, or finds where an interrupted copy
// recorded it.
func (s *Snapshotter) Pin(ctx context.Context) (domain.Position, error) {
	// From here and not from Copy: the stream opens between the two.
	s.copying.Store(true)

	stored, err := s.Progress.Load(ctx, copyKey)
	if err != nil {
		return domain.Position{}, fmt.Errorf("read the copy's progress: %w", err)
	}
	s.state = copyState{}
	if stored != "" {
		if err := json.Unmarshal([]byte(stored), &s.state); err != nil {
			return domain.Position{}, domain.Unrecoverable("the stored progress of the first copy "+
				"cannot be read: %v. Clear this task's position to start the copy again", err)
		}
	}
	if s.state.Tables == nil {
		s.state.Tables = map[string]*tableProgress{}
	}
	if s.state.Position != "" {
		s.Logger.Infof("%s Resuming an interrupted first copy, and the stream from where that "+
			"copy began", logTag)
		return domain.Position{Payload: s.state.Position}, nil
	}

	pinned, err := mysql.PinPosition(ctx, s.Source, s.Config)
	if err != nil {
		return domain.Position{}, err
	}
	s.state.Position = pinned.Payload
	if err := s.save(ctx); err != nil {
		return domain.Position{}, err
	}
	return pinned, nil
}

func (s *Snapshotter) Copy(ctx context.Context) error {
	started := time.Now()
	metrics.SnapshotStarted(s.Labels, len(s.Tables))

	for i, table := range s.Tables {
		progress := s.state.Tables[table.table.Name]
		if progress == nil {
			progress = &tableProgress{}
			s.state.Tables[table.table.Name] = progress
		}
		if progress.Done {
			continue
		}
		copied, err := s.copyTable(ctx, table, progress, func(rows int) {
			metrics.SnapshotProgress(s.Labels, rows, len(s.Tables)-i, time.Since(started).Seconds())
		})
		if err != nil {
			return err
		}
		// The rest of it is of no use once the table is whole.
		*progress = tableProgress{Done: true}
		if err := s.save(ctx); err != nil {
			return err
		}
		metrics.SnapshotProgress(s.Labels, 0, len(s.Tables)-i-1, time.Since(started).Seconds())
		s.Logger.Infof("%s Copied %d rows of %s into %s", logTag, copied, table.shape.name, table.target)
	}
	s.copying.Store(false)
	return nil
}

// Copying reports whether the first copy is still going on.
func (s *Snapshotter) Copying() bool { return s.copying.Load() }

func (s *Snapshotter) copyTable(ctx context.Context, table sourceTable, progress *tableProgress,
	report func(rows int)) (int, error) {

	partitions, err := partitionsOf(ctx, s.Source, table.table)
	if err != nil {
		return 0, err
	}
	batch := pipeline.CopyBatch(defaultCopyBatch)
	copied := 0

	for _, partition := range partitions {
		if slices.Contains(progress.Finished, partition) {
			continue
		}
		if progress.Partition != partition {
			progress.Partition, progress.After = partition, nil
		}
		for {
			rows, err := readBatch(ctx, s.Source, table.table, partition, progress.After, batch)
			if err != nil {
				return copied, err
			}
			if len(rows) == 0 {
				break
			}
			if err := s.write(ctx, table, rows); err != nil {
				return copied, err
			}
			// After the write, so an interruption repeats a batch and never skips one.
			progress.After = keyText(table.table, rows[len(rows)-1])
			if err := s.save(ctx); err != nil {
				return copied, err
			}
			copied += len(rows)
			report(len(rows))
			if len(rows) < batch {
				break
			}
		}
		// Saved with the next batch: losing it costs reading one empty tail again.
		progress.Finished = append(progress.Finished, partition)
		progress.Partition, progress.After = "", nil
	}
	return copied, nil
}

// write puts one batch on the target.
//
// As plain inserts first, which a server takes several times faster than as
// many upserts and which is all a first copy into an empty collection needs. A
// batch that meets a document already there — one repeated after an
// interruption — is written again as upserts. The unique index the preflight
// insists on is what makes the difference visible.
func (s *Snapshotter) write(ctx context.Context, table sourceTable, rows [][]interface{}) error {
	ns := domain.Namespace{DB: table.table.Schema, Object: table.table.Name}
	documents := make([]interface{}, 0, len(rows))
	upserts := make([]mongo.WriteModel, 0, len(rows))
	for _, row := range rows {
		event, err := table.shape.replace(ns, domain.OpInsert, row)
		if err != nil {
			return err
		}
		model := event.Payload.(*mongo.ReplaceOneModel)
		documents = append(documents, model.Replacement)
		upserts = append(upserts, model)
	}

	collection := s.Target.Collection(table.target,
		options.Collection().SetWriteConcern(writeconcern.Majority()))
	_, err := collection.InsertMany(ctx, documents, options.InsertMany().SetOrdered(false))
	if mongo.IsDuplicateKeyError(err) {
		_, err = collection.BulkWrite(ctx, upserts, options.BulkWrite().SetOrdered(false))
	}
	if err != nil {
		if refusedForGood(err) {
			return domain.Unrecoverable("the target refused rows of %s, and will refuse them "+
				"again: %v", ns, err)
		}
		return fmt.Errorf("copy rows into %s: %w", table.target, err)
	}
	return nil
}

// refusedForGood reports whether the collection itself turned the documents
// away, by its validator or by a unique index.
func refusedForGood(err error) bool {
	const documentValidationFailure = 121
	var server mongo.ServerError
	return mongo.IsDuplicateKeyError(err) ||
		(errors.As(err, &server) && server.HasErrorCode(documentValidationFailure))
}

func (s *Snapshotter) save(ctx context.Context) error {
	payload, err := json.Marshal(s.state)
	if err != nil {
		return fmt.Errorf("encode the copy's progress: %w", err)
	}
	if err := s.Progress.Save(ctx, copyKey, string(payload)); err != nil {
		return fmt.Errorf("record the copy's progress: %w", err)
	}
	return nil
}

// partitionsOf lists a table's partitions in order, or one empty name for a
// table that has none.
func partitionsOf(ctx context.Context, db *sql.DB, table *schema.Table) ([]string, error) {
	rows, err := db.QueryContext(ctx, `
SELECT partition_name, MIN(partition_ordinal_position) AS position
FROM information_schema.partitions
WHERE table_schema = ? AND table_name = ? AND partition_name IS NOT NULL
GROUP BY partition_name
ORDER BY position`, table.Schema, table.Name)
	if err != nil {
		return nil, fmt.Errorf("list the partitions of %s: %w", table, err)
	}
	defer rows.Close()

	var names []string
	for rows.Next() {
		var name string
		var position int64
		if err := rows.Scan(&name, &position); err != nil {
			return nil, fmt.Errorf("list the partitions of %s: %w", table, err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the partitions of %s: %w", table, err)
	}
	if len(names) == 0 {
		names = []string{""}
	}
	return names, nil
}

// readBatch reads the rows after a primary key, in its order.
func readBatch(ctx context.Context, db *sql.DB, table *schema.Table, partition string,
	after []string, limit int) ([][]interface{}, error) {

	query, args, err := batchQuery(table, partition, after, limit)
	if err != nil {
		return nil, err
	}
	found, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", table, err)
	}
	defer found.Close()

	var rows [][]interface{}
	for found.Next() {
		row := make([]interface{}, len(table.Columns))
		cells := make([]interface{}, len(table.Columns))
		for i := range row {
			cells[i] = &row[i]
		}
		if err := found.Scan(cells...); err != nil {
			return nil, fmt.Errorf("read a row of %s: %w", table, err)
		}
		rows = append(rows, row)
	}
	// A dropped connection ends Next as well; taken for the end, the rows after it
	// would never be copied.
	if err := found.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", table, err)
	}
	return rows, nil
}

// batchQuery renders the read. The limit is an argument so that there always is
// one: the driver then uses the binary protocol for the first batch as for the
// rest, and a FLOAT is not rounded to six digits in one and exact in the other.
func batchQuery(table *schema.Table, partition string, after []string, limit int) (string, []interface{}, error) {
	columns := make([]string, len(table.Columns))
	for i, c := range table.Columns {
		columns[i] = quoteName(c.Name)
	}
	keys := make([]string, len(table.PKColumns))
	for i, at := range table.PKColumns {
		keys[i] = quoteName(table.Columns[at].Name)
	}

	var query strings.Builder
	fmt.Fprintf(&query, "SELECT %s FROM %s.%s", strings.Join(columns, ", "),
		quoteName(table.Schema), quoteName(table.Name))
	if partition != "" {
		fmt.Fprintf(&query, " PARTITION (%s)", quoteName(partition))
	}

	var args []interface{}
	if len(after) > 0 {
		values, err := keyValues(table, after)
		if err != nil {
			return "", nil, err
		}
		// Spelled out rather than as (a, b) > (?, ?), which MySQL does not turn into
		// a range on the index.
		var branches []string
		for i := range keys {
			var terms []string
			for j := 0; j < i; j++ {
				terms = append(terms, keys[j]+" = ?")
				args = append(args, values[j])
			}
			terms = append(terms, keys[i]+" > ?")
			args = append(args, values[i])
			branches = append(branches, "("+strings.Join(terms, " AND ")+")")
		}
		fmt.Fprintf(&query, " WHERE %s", strings.Join(branches, " OR "))
	}
	fmt.Fprintf(&query, " ORDER BY %s LIMIT ?", strings.Join(keys, ", "))
	return query.String(), append(args, limit), nil
}

// keyText renders a row's primary key for storage.
func keyText(table *schema.Table, row []interface{}) []string {
	key := make([]string, len(table.PKColumns))
	for i, at := range table.PKColumns {
		if text, ok := textOf(row[at]); ok {
			key[i] = text
			continue
		}
		key[i] = fmt.Sprint(row[at])
	}
	return key
}

// keyValues turns a stored key back into arguments. An integer goes as one:
// MySQL compares an integer column with a string as floating point, which
// cannot tell large neighbouring ids apart.
func keyValues(table *schema.Table, after []string) ([]interface{}, error) {
	if len(after) != len(table.PKColumns) {
		return nil, domain.Unrecoverable("the stored progress of %s names %d key columns and the "+
			"table has %d, so its primary key changed during the first copy. Clear this task's "+
			"position to start the copy again", table, len(after), len(table.PKColumns))
	}
	values := make([]interface{}, len(after))
	for i, at := range table.PKColumns {
		switch table.Columns[at].Type {
		case schema.TYPE_NUMBER, schema.TYPE_MEDIUM_INT:
			n, err := toLong(after[i])
			if err != nil {
				return nil, domain.Unrecoverable("the stored progress of %s: %v", table, err)
			}
			values[i] = n
		default:
			values[i] = after[i]
		}
	}
	return values, nil
}

// copyableKey reports whether a table can be read in primary key order from any
// point in it.
func copyableKey(table *schema.Table) error {
	for _, at := range table.PKColumns {
		c := table.Columns[at]
		switch c.Type {
		case schema.TYPE_NUMBER, schema.TYPE_MEDIUM_INT, schema.TYPE_STRING, schema.TYPE_DECIMAL,
			schema.TYPE_DATE, schema.TYPE_DATETIME, schema.TYPE_TIMESTAMP:
		default:
			return domain.Unrecoverable("the primary key of %s holds %s, a %s, and a copy cannot "+
				"be resumed from the middle of one", table, c.Name, c.RawType)
		}
	}
	return nil
}

func quoteName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
