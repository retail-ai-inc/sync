package mysqlmongo

import (
	"slices"
	"strings"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/security"
)

// renderer turns the binlog's row events into document writes. canal calls it
// from one goroutine.
type renderer struct {
	Mappings []config.DatabaseMapping
	Logger   logrus.FieldLogger
	// CopyMissed reports whether a row deleted at a moment of the source's clock
	// may have gone before the first copy reached it.
	CopyMissed func(at uint32) bool

	shapes map[string]shapeAt
	// warned names the tables whose dropped deletes have been reported, so it is
	// said once rather than once per row.
	warned map[string]bool
}

// shapeAt remembers which description of a table a shape was built from. canal
// makes a new one after a schema change, which is what retires the old shape.
type shapeAt struct {
	table *schema.Table
	shape *shape
}

func (r *renderer) render(e *canal.RowsEvent, whole bool) ([]*domain.Event, error) {
	mapped, ok := tableFor(r.Mappings, e.Table.Name)
	if !ok {
		return nil, nil
	}
	shape, err := r.shapeFor(e.Table)
	if err != nil {
		return nil, err
	}
	ns := domain.Namespace{DB: e.Table.Schema, Object: e.Table.Name}

	switch e.Action {
	case canal.InsertAction:
		events := make([]*domain.Event, 0, len(e.Rows))
		for _, row := range e.Rows {
			event, err := shape.replace(ns, domain.OpInsert, row)
			if err != nil {
				return nil, err
			}
			events = append(events, event)
		}
		return events, nil

	case canal.UpdateAction:
		if len(e.Rows)%2 != 0 {
			return nil, domain.Unrecoverable("an update event for %s carries %d rows, which is "+
				"not a whole number of before/after pairs", ns, len(e.Rows))
		}
		events := make([]*domain.Event, 0, len(e.Rows)/2)
		for i := 0; i < len(e.Rows); i += 2 {
			pair, err := shape.update(ns, e.Rows[i], e.Rows[i+1])
			if err != nil {
				return nil, err
			}
			events = append(events, pair...)
		}
		return events, nil

	case canal.DeleteAction:
		if mapped.AdvancedSettings.IgnoreDeleteOps {
			r.warnAboutDroppedDeletes(ns)
			if r.CopyMissed == nil || e.Header == nil || !r.CopyMissed(e.Header.Timestamp) {
				return nil, nil
			}
			// The archive keeps this row, and the copy may never have seen it. What the
			// source deleted is in the event, so it is written from there.
			if !whole {
				return nil, domain.Unrecoverable("rows of %s were deleted before the first copy "+
					"had reached them, and the session that did it logged only their keys "+
					"(binlog_row_image other than FULL), so the rest of them is lost", ns)
			}
			events := make([]*domain.Event, 0, len(e.Rows))
			for _, row := range e.Rows {
				event, err := shape.replace(ns, domain.OpInsert, row)
				if err != nil {
					return nil, err
				}
				events = append(events, event)
			}
			return events, nil
		}
		events := make([]*domain.Event, 0, len(e.Rows))
		for _, row := range e.Rows {
			event, err := shape.remove(ns, row)
			if err != nil {
				return nil, err
			}
			events = append(events, event)
		}
		return events, nil
	}
	return nil, domain.Unrecoverable("%s reports a row change of kind %q, which is not one "+
		"this knows", ns, e.Action)
}

// replace writes the whole row, creating its document when there is none.
//
// Whole rather than the changed fields because the binlog carries whole rows,
// and because it makes every write repeatable: the stream begins before the
// copy's reads, so it re-applies changes the copy already holds, and after a
// restart it re-applies some of its own.
func (s *shape) replace(ns domain.Namespace, op domain.Op, row []interface{}) (*domain.Event, error) {
	filter, key, err := s.address(row)
	if err != nil {
		return nil, err
	}
	doc, err := s.document(row)
	if err != nil {
		return nil, err
	}
	return &domain.Event{
		NS: ns, Op: op, Key: key,
		// No _id in the document: MongoDB makes one on the first write and keeps it
		// on every later one.
		Payload: mongo.NewReplaceOneModel().SetFilter(filter).SetReplacement(doc).SetUpsert(true),
		Bytes:   sizeOf(doc),
	}, nil
}

func (s *shape) remove(ns domain.Namespace, row []interface{}) (*domain.Event, error) {
	filter, key, err := s.address(row)
	if err != nil {
		return nil, err
	}
	return &domain.Event{
		NS: ns, Op: domain.OpDelete, Key: key,
		Payload: mongo.NewDeleteOneModel().SetFilter(filter),
		Bytes:   sizeOf(filter),
	}, nil
}

// rowOf names the row a write is about by its key, for an error somebody has to
// act on.
func rowOf(event *domain.Event) string {
	var address interface{}
	switch write := event.Payload.(type) {
	case *mongo.ReplaceOneModel:
		address = write.Filter
	case *mongo.DeleteOneModel:
		address = write.Filter
	}
	key, _ := address.(bson.D)
	parts := make([]string, 0, len(key))
	for _, column := range key {
		parts = append(parts, keyPart(column.Key, column.Value))
	}
	return "the row of " + event.NS.String() + " with " + strings.Join(parts, ", ")
}

// update writes the row as it now stands. A row whose key changed leaves a
// document under the old one, which is removed even where deletes are not
// carried: the row still exists, and would otherwise be there twice.
func (s *shape) update(ns domain.Namespace, before, after []interface{}) ([]*domain.Event, error) {
	_, was, err := s.address(before)
	if err != nil {
		return nil, err
	}
	now, err := s.replace(ns, domain.OpUpdate, after)
	if err != nil {
		return nil, err
	}
	if was == now.Key {
		return []*domain.Event{now}, nil
	}
	old, err := s.remove(ns, before)
	if err != nil {
		return nil, err
	}
	return []*domain.Event{old, now}, nil
}

func (r *renderer) shapeFor(table *schema.Table) (*shape, error) {
	name := table.Schema + "." + table.Name
	if known, ok := r.shapes[name]; ok && known.table == table {
		return known.shape, nil
	}
	built, err := shapeOf(table, policyFor(r.Mappings, table))
	if err != nil {
		return nil, err
	}
	if before, ok := r.shapes[name]; ok && !slices.Equal(before.shape.identityNames(), built.identityNames()) {
		// The index that was checked is over the columns of before.
		return nil, domain.Unrecoverable("rows of %s were matched to their documents by (%s) and now "+
			"are by (%s), because its primary key or its AUTO_INCREMENT was changed. Give the "+
			"collection a unique index on the new ones, then start the task again", name,
			strings.Join(before.shape.identityNames(), ", "), strings.Join(built.identityNames(), ", "))
	}
	if r.shapes == nil {
		r.shapes = map[string]shapeAt{}
	}
	r.shapes[name] = shapeAt{table: table, shape: built}
	return built, nil
}

func (r *renderer) warnAboutDroppedDeletes(ns domain.Namespace) {
	if r.warned[ns.String()] {
		return
	}
	if r.warned == nil {
		r.warned = map[string]bool{}
	}
	r.warned[ns.String()] = true
	r.Logger.Warnf("%s The source deleted rows from %s, which has ignoreDeleteOps set, so "+
		"their documents are kept. This is reported once per run.", logTag, ns)
}

func policyFor(mappings []config.DatabaseMapping, table *schema.Table) security.TableSecurity {
	return security.FindTableSecurityFromMappings(security.TableRef{
		Database: table.Schema, Table: table.Name,
	}, mappings)
}

// tableFor finds the mapping of a source table by its exact name.
func tableFor(mappings []config.DatabaseMapping, source string) (config.TableMapping, bool) {
	for _, mapping := range mappings {
		for _, table := range mapping.Tables {
			if strings.EqualFold(table.SourceTable, source) {
				return table, true
			}
		}
	}
	return config.TableMapping{}, false
}

// sizeOf estimates a document's size for the batch's byte limit, without the
// cost of encoding it twice.
func sizeOf(doc bson.D) int {
	size := 0
	for _, field := range doc {
		size += len(field.Key) + 16
		switch v := field.Value.(type) {
		case string:
			size += len(v)
		case bson.Binary:
			size += len(v.Data)
		}
	}
	return size
}
