package mysqlmongo

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/internal/replication/app/pipeline"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mongodb"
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

	// Fence is asked first thing inside every transaction whether this process may
	// still write; see run.go.
	Fence func(ctx context.Context) error

	state copyState
	// copiedAt is when the first copy ended, by the source's clock.
	copiedAt atomic.Int64
	// overwriting says the last batch met documents that were already there.
	overwriting bool
	// copying is read from the stream's goroutine.
	copying atomic.Bool
}

// sourceTable is one table this task replicates, as the source describes it.
type sourceTable struct {
	table  *schema.Table
	shape  *shape
	target string
	// keepsDeleted says the task leaves alone what the source deletes.
	keepsDeleted bool
}

// copyKey is where the copy's progress is stored, beside the task's position.
const copyKey = "copy"

// copiedKey is where the end of the first copy is stored. It outlives the
// progress: changes made during the copy are still in the stream after it.
const copiedKey = "copied"

const defaultCopyBatch = 1000

// copyState is what an interrupted copy resumes from.
type copyState struct {
	// Position is where the stream begins, pinned when the copy first started.
	Position string                    `json:"position"`
	Tables   map[string]*tableProgress `json:"tables"`
}

type tableProgress struct {
	Done bool `json:"done,omitempty"`
	// Finished lists the partitions copied to their end, each with what defined it;
	// see partition.id.
	Finished []string `json:"finished,omitempty"`
	// Partition is the id of the one being copied, and After the primary key of the last row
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
		// Changed while the task was down, so the stream has not come to it.
		if changed, err := s.changedSince(s.state.Position, func(before, now *schema.Table) bool {
			return newKey(before, now) || newOrder(before, now) || lostColumn(before, now)
		}); err != nil {
			return domain.Position{}, err
		} else if changed != "" {
			return domain.Position{}, startOver("a change to " + changed + " that dropped or renamed a column or changed its primary key")
		}
		s.Logger.Infof("%s Resuming an interrupted first copy, and the stream from where that "+
			"copy began", logTag)
		return domain.Position{Payload: s.state.Position}, nil
	}

	pinned, err := mysql.PinPosition(ctx, s.Source, s.Config, tableNames(s.Tables))
	if err != nil {
		return domain.Position{}, err
	}
	// The stream does not show a change made between the checks and the position, and
	// the copy would read by the tables as they were checked.
	database := dsn.GetDatabaseName(s.Config.Type, s.Config.SourceConnection)
	now, err := describeTables(ctx, s.Source, database, s.Config.Mappings)
	if err != nil {
		return domain.Position{}, err
	}
	for i, checked := range s.Tables {
		if !slices.Equal(checked.table.PKColumns, now[i].table.PKColumns) ||
			!reflect.DeepEqual(checked.table.Columns, now[i].table.Columns) {
			return domain.Position{}, fmt.Errorf("%s was changed while the task was starting", checked.table)
		}
	}
	s.state.Position = pinned.Payload
	if err := s.save(ctx); err != nil {
		return domain.Position{}, err
	}
	return pinned, nil
}

func tableNames(tables []sourceTable) []string {
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.table.Name
	}
	return names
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
	var now int64
	if err := s.Source.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP()").Scan(&now); err != nil {
		return fmt.Errorf("read the source's clock: %w", err)
	}
	if err := s.Progress.Save(ctx, copiedKey, strconv.FormatInt(now, 10)); err != nil {
		return fmt.Errorf("record the end of the copy: %w", err)
	}
	s.copiedAt.Store(now)
	s.copying.Store(false)
	return nil
}

// loadCopied reads when an earlier run finished the first copy.
func (s *Snapshotter) loadCopied(ctx context.Context) error {
	stored, err := s.Progress.Load(ctx, copiedKey)
	if err != nil {
		return fmt.Errorf("read when the first copy ended: %w", err)
	}
	if stored == "" {
		return nil
	}
	at, err := strconv.ParseInt(stored, 10, 64)
	if err != nil {
		return domain.Unrecoverable("the stored end of the first copy reads %q", stored)
	}
	s.copiedAt.Store(at)
	return nil
}

// Missed reports whether a row deleted then may have gone before the copy
// reached it. A statement is stamped with the moment it began, so one that began
// after the copy ended took nothing from it.
func (s *Snapshotter) Missed(at uint32) bool {
	return s.Copying() || int64(at) <= s.copiedAt.Load()
}

// Copying reports whether the first copy is still going on.
func (s *Snapshotter) Copying() bool { return s.copying.Load() }

func (s *Snapshotter) copyTable(ctx context.Context, table sourceTable, progress *tableProgress,
	report func(rows int)) (int, error) {

	batch := pipeline.CopyBatch(defaultCopyBatch)
	copied := 0

	for {
		// Listed again before each one. Reorganizing partitions moves rows between
		// them without a word of it in the binlog, and rows moved from one still to
		// be copied into one already done would be in neither the copy nor the
		// stream. The definition of the one that received them has changed, though,
		// so it is no longer among the finished ones.
		partitions, err := partitionsOf(ctx, s.Source, table.table)
		if err != nil {
			return copied, err
		}
		next := slices.IndexFunc(partitions, func(p partition) bool {
			return !slices.Contains(progress.Finished, p.id)
		})
		if next < 0 {
			return copied, nil
		}
		part := partitions[next]
		if progress.Partition != part.id {
			progress.Partition, progress.After = part.id, nil
		}
		for {
			rows, err := readBatch(ctx, s.Source, table.table, part.name, progress.After, batch)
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
		progress.Finished = append(progress.Finished, part.id)
		progress.Partition, progress.After = "", nil
	}
}

// write puts one batch on the target.
//
// As inserts while the documents are new, which a server takes several times
// faster than as many upserts and which is all a first copy into an empty
// collection needs. A batch that meets a document already there is written as
// upserts, and so are the ones after it until one turns out to be all new: a
// batch repeated after an interruption is a single one, but a table copied
// again over its archive is there from end to end, and trying inserts first
// would have every row refused before it was written. The unique index the
// preflight insists on is what makes the difference visible.
func (s *Snapshotter) write(ctx context.Context, table sourceTable, rows [][]interface{}) error {
	ns := domain.Namespace{DB: table.table.Schema, Object: table.table.Name}
	inserts := make([]mongo.WriteModel, 0, len(rows))
	upserts := make([]mongo.WriteModel, 0, len(rows))
	events := make([]*domain.Event, 0, len(rows))
	for _, row := range rows {
		event, err := table.shape.replace(ns, domain.OpInsert, row)
		if err != nil {
			return err
		}
		model := event.Payload.(*mongo.ReplaceOneModel)
		inserts = append(inserts, mongo.NewInsertOneModel().SetDocument(model.Replacement))
		upserts = append(upserts, model)
		events = append(events, event)
	}

	var err error
	if !s.overwriting {
		_, err = s.send(ctx, table.target, inserts, events)
		s.overwriting = mongo.IsDuplicateKeyError(err)
	}
	if s.overwriting {
		var created int64
		created, err = s.send(ctx, table.target, upserts, events)
		s.overwriting = err != nil || created < int64(len(rows))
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

// copyRows and copyBytes bound one transaction, whatever size of batch is
// configured. All of it stays in the server's cache until it is over, and in one
// that takes the driver several messages a duplicate cannot be told from an error
// that passes.
const (
	copyRows  = 1000
	copyBytes = 16 << 20
)

// fitting is how many of the changes go into one transaction.
func fitting(events []*domain.Event) int {
	size := 0
	for i, event := range events {
		size += event.Bytes
		if i == copyRows || i > 0 && size > copyBytes {
			return i
		}
	}
	return len(events)
}

// send writes the documents of a batch, and reports how many of the upserts
// among them created one.
//
// In transactions, each of which asks the fence: a process that was suspended
// while another took its place would otherwise come back and write the rows it
// read before that. Upserts are faster for it, being logged and acknowledged
// together. Inserts are not, and on a sharded cluster, where the fence's record
// is on another shard than the rows, they take up to twice as long.
func (s *Snapshotter) send(ctx context.Context, target string, writes []mongo.WriteModel,
	events []*domain.Event) (int64, error) {

	session, err := s.Target.Client().StartSession()
	if err != nil {
		return 0, fmt.Errorf("start a session: %w", err)
	}
	defer session.EndSession(ctx)

	var created int64
	for len(writes) > 0 {
		fit := fitting(events)
		result, err := session.WithTransaction(ctx, func(sc context.Context) (interface{}, error) {
			if err := s.fence(sc); err != nil {
				return nil, err
			}
			// In no order, or the rows of a collection sharded by hash go one by one.
			return s.Target.Collection(target).BulkWrite(sc, writes[:fit], options.BulkWrite().SetOrdered(false))
		}, options.Transaction().SetWriteConcern(writeconcern.Majority()))
		if err != nil {
			return created, mongodb.WithoutValues(err, events, rowOf)
		}
		created += result.(*mongo.BulkWriteResult).UpsertedCount
		writes, events = writes[fit:], events[fit:]
	}
	return created, nil
}

func (s *Snapshotter) fence(ctx context.Context) error {
	if s.Fence == nil {
		return nil
	}
	return s.Fence(ctx)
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

// partition is one part of a table. Its id carries its definition beside its
// name, so that one redefined under the same name is another.
type partition struct{ name, id string }

// partitionsOf lists a table's partitions in order, or one without a name for a
// table that has none.
func partitionsOf(ctx context.Context, db *sql.DB, table *schema.Table) ([]partition, error) {
	rows, err := db.QueryContext(ctx, `
SELECT partition_name, MIN(partition_ordinal_position) AS position,
  CONCAT_WS('/', MIN(partition_method), MIN(partition_expression), MIN(partition_description),
    MIN(subpartition_method), MIN(subpartition_expression), COUNT(*))
FROM information_schema.partitions
WHERE table_schema = ? AND table_name = ? AND partition_name IS NOT NULL
GROUP BY partition_name
ORDER BY position`, table.Schema, table.Name)
	if err != nil {
		return nil, fmt.Errorf("list the partitions of %s: %w", table, err)
	}
	defer rows.Close()

	var found []partition
	var definitions []string
	for rows.Next() {
		var name, definition string
		var position int64
		if err := rows.Scan(&name, &position, &definition); err != nil {
			return nil, fmt.Errorf("list the partitions of %s: %w", table, err)
		}
		found = append(found, partition{name: name})
		definitions = append(definitions, definition)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the partitions of %s: %w", table, err)
	}
	for i, definition := range definitions {
		if strings.Contains(definition, "HASH/") || strings.Contains(definition, "KEY/") {
			// Rows are spread by the number of partitions, so another one moves them all.
			definition += fmt.Sprintf("/%d", len(found))
		}
		sum := fnv.New64a()
		_, _ = sum.Write([]byte(definition))
		found[i].id = fmt.Sprintf("%s#%x", found[i].name, sum.Sum64())
	}
	if len(found) == 0 {
		found = []partition{{id: "#"}}
	}
	return found, nil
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
	cells := make([]interface{}, len(table.Columns)) // where Scan writes: the current row
	for found.Next() {
		row := make([]interface{}, len(table.Columns))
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

// changedSince names a table that has changed in this way since a position, and
// nothing when there is none.
func (s *Snapshotter) changedSince(position string, changed func(before, now *schema.Table) bool) (string, error) {
	then, err := mysql.TablesAt(position)
	if err != nil {
		return "", fmt.Errorf("read the shapes stored with the position: %w", err)
	}
	for _, now := range s.Tables {
		if before, ok := then[strings.ToLower(now.table.Name)]; ok && changed(before, now.table) {
			return now.table.String(), nil
		}
	}
	return "", nil
}

// copyableKey reports whether a table can be read in primary key order from any
// point in it.
func copyableKey(table *schema.Table) error {
	for _, at := range table.PKColumns {
		c := table.Columns[at]
		copyable := false
		switch c.Type {
		case schema.TYPE_NUMBER, schema.TYPE_MEDIUM_INT, schema.TYPE_STRING, schema.TYPE_DECIMAL,
			schema.TYPE_DATE, schema.TYPE_DATETIME, schema.TYPE_TIMESTAMP:
			// Where a copy stands is kept as text, which bytes are not.
			copyable = !column{TableColumn: c}.isBlob()
		}
		if !copyable {
			return domain.Unrecoverable("the primary key of %s holds %s, a %s, and a copy cannot "+
				"be resumed from the middle of one", table, c.Name, typeName(c.RawType))
		}
	}
	return nil
}

func quoteName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
