package mysql

import (
	"fmt"
	"reflect"
	"unsafe"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/replication"
)

// notLogged stands in a row for a column the binlog left out of it.
type notLogged struct{}

// markOmitted has the stream tell a column that was left out of a row from one
// that is NULL.
//
// A session can log only part of a row whatever the server is set to, and both
// read as nil by the time canal passes the row on. For a column that cannot be
// NULL that settles it. For one that can it did not: a session with
// binlog_row_image = NOBLOB updated a row, and the text it had not touched was
// written over with NULL.
//
// The library knows which columns were left out and drops it on the way, and
// v1.17 is the first version that passes it on. That upgrade replaces the
// decoding under every MySQL task, so until it is made on its own account this
// reaches the decoder through canal's private fields, for the tasks that ask. A
// field that has moved is an error here and not a stream that marks nothing.
//
// Rows inside a compressed transaction are decoded by another parser and are not
// marked.
func markOmitted(c *canal.Canal) error {
	syncer, err := privateField[*replication.BinlogSyncer](c, "syncer")
	if err != nil {
		return err
	}
	parser, err := privateField[*replication.BinlogParser](*syncer, "parser")
	if err != nil {
		return err
	}
	decode, err := privateField[func(*replication.RowsEvent, []byte) error](*parser, "rowsEventDecodeFunc")
	if err != nil {
		return err
	}
	inner := *decode
	if inner == nil {
		return fmt.Errorf("the binlog library decodes rows in a way this does not know")
	}
	(*parser).SetRowsEventDecodeFunc(func(e *replication.RowsEvent, data []byte) error {
		if err := inner(e, data); err != nil {
			return err
		}
		for i, columns := range e.SkippedColumns {
			for _, column := range columns {
				e.Rows[i][column] = notLogged{}
			}
		}
		return nil
	})
	return nil
}

// privateField points at an unexported field of the struct that from points to.
func privateField[T any](from any, name string) (*T, error) {
	field := reflect.ValueOf(from).Elem().FieldByName(name)
	if !field.IsValid() || field.Type() != reflect.TypeFor[T]() {
		return nil, fmt.Errorf("the binlog library no longer has the field %s this reads", name)
	}
	return (*T)(unsafe.Pointer(field.UnsafeAddr())), nil
}

// omitted takes the marks out of a row again and names the first column that
// had one.
func (t *tracked) omitted(row []interface{}) string {
	name := ""
	for i, value := range row {
		if _, marked := value.(notLogged); !marked {
			continue
		}
		row[i] = nil
		if name == "" {
			name = fmt.Sprintf("column %d", i+1)
			if t != nil && i < len(t.shape.Columns) {
				name = t.shape.Columns[i].Name
			}
		}
	}
	return name
}
