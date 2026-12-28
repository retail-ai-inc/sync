package mysqlmongo

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/schema"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/security"
)

// rawSuffix names the field that keeps what a BSON date cannot hold.
//
// A BSON date counts milliseconds and a DATETIME(6) counts microseconds, so the
// date alone loses three digits with nothing to show for it. A hash computed
// over the original value could then never be checked against the archive. The
// date stays for querying; the companion holds the value as MySQL prints it.
const rawSuffix = "Raw"

// shape is how one table's rows become documents. The copy and the stream build
// it from the same description of the table and convert with the same code, so a
// row reads the same whichever of the two carried it.
type shape struct {
	name    string
	columns []column
	// identity holds the indexes of the columns a document is addressed by.
	identity []int
	policy   security.TableSecurity
}

type column struct {
	schema.TableColumn
	// labels are the values an ENUM or a SET may take, in the order the binlog
	// numbers them.
	labels []string
	// digits is the fractional precision of a DATETIME or a TIMESTAMP.
	digits int
	// secured says the task's field security has a rule for this column.
	secured bool
}

// keepsRaw reports whether a column is finer than a BSON date.
func (c column) keepsRaw() bool {
	return (c.Type == schema.TYPE_DATETIME || c.Type == schema.TYPE_TIMESTAMP) && c.digits > 3
}

// isBlob reports whether a column holds bytes. The library calls it a string, as
// it does a text.
func (c column) isBlob() bool {
	return c.Type == schema.TYPE_STRING && strings.Contains(strings.ToLower(c.RawType), "blob")
}

// shapeOf works out how a table's rows become documents, refusing a table they
// cannot.
func shapeOf(table *schema.Table, policy security.TableSecurity) (*shape, error) {
	s := &shape{name: table.Schema + "." + table.Name, policy: policy}

	names := map[string]bool{}
	for _, c := range table.Columns {
		names[c.Name] = true
	}

	for _, c := range table.Columns {
		col := column{TableColumn: c}
		switch c.Type {
		case schema.TYPE_ENUM, schema.TYPE_SET:
			// Read again from the declaration: the library's own list splits on every
			// comma and drops every quote, including the ones inside a value.
			labels, err := labelsOf(c.RawType)
			if err != nil {
				return nil, domain.Unrecoverable("read the values %s.%s may take: %v",
					s.name, c.Name, err)
			}
			col.labels = labels
		case schema.TYPE_DATETIME, schema.TYPE_TIMESTAMP:
			col.digits = digitsOf(c.RawType)
		case schema.TYPE_POINT:
			return nil, domain.Unrecoverable("%s.%s is a %s, which has no conversion to a "+
				"document field", s.name, c.Name, c.RawType)
		case schema.TYPE_STRING:
			if !readsAsUTF8(c.Collation) {
				return nil, domain.Unrecoverable("%s.%s is stored as %s. The binlog carries a "+
					"text value in the bytes of its own character set and MongoDB stores "+
					"UTF-8, so the stream would write something other than the text. "+
					"Convert the column to utf8mb4 first", s.name, c.Name, c.Collation)
			}
		}
		if col.keepsRaw() && names[c.Name+rawSuffix] {
			return nil, domain.Unrecoverable("%s has a column named %s%s, which is where the "+
				"full precision of %s is kept", s.name, c.Name, rawSuffix, c.Name)
		}
		s.columns = append(s.columns, col)
	}

	s.identity = identityOf(table)
	if len(s.identity) == 0 {
		return nil, domain.Unrecoverable("%s has no primary key, so its rows cannot be matched "+
			"to documents", s.name)
	}
	for _, i := range s.identity {
		if c := s.columns[i]; c.keepsRaw() {
			return nil, domain.Unrecoverable("%s.%s is a %s and part of what a row's document is "+
				"found by. A MongoDB date holds milliseconds, so two rows within one would share "+
				"a document", s.name, c.Name, c.RawType)
		}
	}
	if err := s.secure(table.PKColumns); err != nil {
		return nil, err
	}
	return s, nil
}

// identityOf reports the columns a row's document is addressed by.
//
// The primary key, except that a key holding the table's auto-increment column
// is reduced to it. MySQL makes a partitioned table put the partitioning column
// in its primary key, so a key of (Id, BookedOn) says how the table is
// stored and not what identifies a row. Addressing by both would also go wrong
// on a replay: a row whose date has since changed would be looked for under the
// old one, not found, and inserted a second time.
func identityOf(table *schema.Table) []int {
	for _, i := range table.PKColumns {
		if table.Columns[i].IsAuto {
			return []int{i}
		}
	}
	return append([]int(nil), table.PKColumns...)
}

// newKey reports whether the documents of a table are found by something else
// after a change to it: other columns, or values of another kind.
func newKey(before, after *schema.Table) bool {
	return !slices.Equal(keyKinds(before), keyKinds(after))
}

// newOrder reports whether the first copy, which goes through a table by its whole
// primary key, could not go on from where it was before a change to it.
func newOrder(before, after *schema.Table) bool {
	return !slices.Equal(kindsOf(before, before.PKColumns), kindsOf(after, after.PKColumns))
}

// lostColumn reports whether a table has no column any more of a name it had. A
// field of a document is another one when its letters are in another case.
func lostColumn(before, now *schema.Table) bool {
	return slices.ContainsFunc(before.Columns, func(had schema.TableColumn) bool {
		return !slices.ContainsFunc(now.Columns, func(has schema.TableColumn) bool { return had.Name == has.Name })
	})
}

// keyKinds names the columns of a table's identity and what their values become.
// A wider integer or a longer text is still the same value.
func keyKinds(table *schema.Table) []string { return kindsOf(table, identityOf(table)) }

func kindsOf(table *schema.Table, columns []int) []string {
	var kinds []string
	for _, i := range columns {
		c := table.Columns[i]
		kind := c.Type
		if kind == schema.TYPE_MEDIUM_INT {
			kind = schema.TYPE_NUMBER
		}
		col := column{TableColumn: c, digits: digitsOf(c.RawType)}
		kinds = append(kinds, fmt.Sprintf("%s %d %t %t", c.Name, kind, col.keepsRaw(), col.isBlob()))
	}
	return kinds
}

// The kinds of field security rule.
const (
	masked    = "masked"
	encrypted = "encrypted"
)

func kindOf(rule security.FieldSecurityConfig) string {
	return strings.ToLower(strings.TrimSpace(rule.SecurityType))
}

// kindFor is the kind of the first rule that names the column, which is the one
// ProcessValue applies.
func (s *shape) kindFor(name string) string {
	for _, rule := range s.policy.FieldSecurity {
		if strings.EqualFold(rule.Field, name) {
			return kindOf(rule)
		}
	}
	return ""
}

// secure marks the columns the task's field security covers, refusing a rule
// that could not be honoured.
func (s *shape) secure(primaryKey []int) error {
	if !s.policy.SecurityEnabled {
		return nil
	}
	for _, rule := range s.policy.FieldSecurity {
		if kind := kindOf(rule); kind != masked && kind != encrypted {
			return domain.Unrecoverable("field security gives %s.%s the type %q, which is neither "+
				"%q nor %q", s.name, rule.Field, rule.SecurityType, masked, encrypted)
		}
		found := false
		for i := range s.columns {
			if !strings.EqualFold(s.columns[i].Name, rule.Field) {
				continue
			}
			found = true
			s.columns[i].secured = true
			if slices.Contains(s.identity, i) {
				return domain.Unrecoverable("%s.%s is to be %s and is also what a row's "+
					"document is found by, so no change could be matched to its document",
					s.name, rule.Field, rule.SecurityType)
			}
			if slices.Contains(primaryKey, i) {
				// See tableProgress.After. A key that is stored in another form is
				// none the source could be asked to go on from.
				return domain.Unrecoverable("%s.%s is to be %s and is part of the primary key, "+
					"which the first copy keeps in MongoDB as it is to go on from after a stop",
					s.name, rule.Field, rule.SecurityType)
			}
		}
		if !found {
			// Carrying on would write the value in the clear while the configuration
			// says it is protected.
			return domain.Unrecoverable("field security names %s.%s, and the table has no such "+
				"column", s.name, rule.Field)
		}
	}
	return nil
}

// foundByText reports whether a text is part of what a document is found by.
func (s *shape) foundByText() bool {
	return slices.ContainsFunc(s.identity, func(i int) bool { return s.columns[i].Type == schema.TYPE_STRING })
}

// typeName is a column's type without the values an ENUM or a SET may take, for
// an error: they are written by whoever made the table, as a default is.
func typeName(rawType string) string {
	name, _, _ := strings.Cut(rawType, "(")
	if strings.EqualFold(name, "enum") || strings.EqualFold(name, "set") {
		return name
	}
	return rawType
}

func (s *shape) identityNames() []string {
	names := make([]string, len(s.identity))
	for i, at := range s.identity {
		names[i] = s.columns[at].Name
	}
	return names
}

func readsAsUTF8(collation string) bool {
	collation = strings.ToLower(collation)
	return collation == "" || collation == "binary" ||
		strings.HasPrefix(collation, "utf8") || strings.HasPrefix(collation, "ascii")
}

// digitsOf reads the fractional precision out of "datetime(6)".
func digitsOf(rawType string) int {
	_, rest, ok := strings.Cut(rawType, "(")
	if !ok {
		return 0
	}
	inside, _, _ := strings.Cut(rest, ")")
	n, err := strconv.Atoi(strings.TrimSpace(inside))
	if err != nil {
		return 0
	}
	return n
}

// labelsOf reads the values out of "enum('a','b')". A quote inside a value is
// written twice.
func labelsOf(rawType string) ([]string, error) {
	open := strings.IndexByte(rawType, '(')
	if open < 0 {
		return nil, fmt.Errorf("its type lists none")
	}

	var labels []string
	rest := rawType[open+1:]
	for {
		if !strings.HasPrefix(rest, "'") {
			return nil, fmt.Errorf("its type does not read as a list of quoted values")
		}
		rest = rest[1:]

		var label strings.Builder
		for {
			end := strings.IndexByte(rest, '\'')
			if end < 0 {
				return nil, fmt.Errorf("its type ends inside a value")
			}
			label.WriteString(rest[:end])
			rest = rest[end+1:]
			if !strings.HasPrefix(rest, "'") {
				break
			}
			label.WriteByte('\'')
			rest = rest[1:]
		}
		labels = append(labels, label.String())

		if !strings.HasPrefix(rest, ",") {
			return labels, nil
		}
		rest = rest[1:]
	}
}
