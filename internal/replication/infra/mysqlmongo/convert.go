package mysqlmongo

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-mysql-org/go-mysql/schema"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/security"
)

// One value arrives in different Go types depending on what carried it: an ENUM
// is a number in the binlog and its text in a SELECT, a DECIMAL is a string in
// one and bytes in the other. Each conversion below takes every form and gives
// one answer.
//
// A value with no exact equivalent is an error, and the task stops on it.
// Writing something close, or leaving the field out, produces an archive that is
// wrong in a way no row count shows.

// document converts one row, in the table's column order.
func (s *shape) document(row []interface{}) (bson.D, error) {
	if len(row) != len(s.columns) {
		return nil, domain.Unrecoverable("a row of %s carries %d values for %d columns",
			s.name, len(row), len(s.columns))
	}

	doc := make(bson.D, 0, len(row)+2)
	for i, c := range s.columns {
		value, raw, err := c.convert(row[i])
		if err != nil {
			// The column and the reason, never the value: it goes to a log.
			return nil, domain.Unrecoverable("%s.%s (%s) of the row with %s cannot be stored in "+
				"MongoDB: %v", s.name, c.Name, typeName(c.RawType), s.describe(row), err)
		}
		if c.secured {
			value = s.protect(c, value)
			// The companion is the same value in another form, so the rule covers it.
			raw = security.ProcessValue(raw, c.Name, s.policy)
		}
		doc = append(doc, bson.E{Key: c.Name, Value: value})
		if c.keepsRaw() {
			doc = append(doc, bson.E{Key: c.Name + rawSuffix, Value: raw})
		}
	}
	return doc, nil
}

// protect applies the column's field security rule. What is encrypted is the
// value as MySQL prints it, or a binary column's own bytes, so that decrypting
// gives the value back; a masked amount or binary keeps the type a validator
// asks of the field.
func (s *shape) protect(c column, value interface{}) interface{} {
	encrypts := s.kindFor(c.Name) == encrypted
	switch v := value.(type) {
	case bson.Binary:
		value = v.Data
	case time.Time:
		if encrypts {
			value = c.print(v)
		}
	case bson.Decimal128:
		if !encrypts {
			return bson.NewDecimal128(0x3040000000000000, 0)
		}
	}
	return security.ProcessValue(value, c.Name, s.policy)
}

// print writes a date or a time as MySQL does.
func (c column) print(at time.Time) string {
	switch {
	case c.Type == schema.TYPE_DATE:
		return at.Format("2006-01-02")
	case c.digits == 0:
		return at.Format("2006-01-02 15:04:05")
	}
	return at.Format("2006-01-02 15:04:05." + strings.Repeat("0", c.digits))
}

// address builds the filter that finds a row's document, and the same thing as
// text for ordering and comparison.
func (s *shape) address(row []interface{}) (bson.D, string, error) {
	filter := make(bson.D, 0, len(s.identity))
	var key strings.Builder
	for _, i := range s.identity {
		if i >= len(row) {
			return nil, "", domain.Unrecoverable("a row of %s carries %d values and its key is "+
				"in column %d", s.name, len(row), i+1)
		}
		value, _, err := s.columns[i].convert(row[i])
		if err != nil {
			return nil, "", domain.Unrecoverable("the key %s.%s cannot be stored in MongoDB: %v",
				s.name, s.columns[i].Name, err)
		}
		filter = append(filter, bson.E{Key: s.columns[i].Name, Value: value})
		if text, ok := value.(string); ok {
			// Its length, or the end of one text and the start of the next could be
			// read as either's.
			fmt.Fprintf(&key, "%d:", len(text))
		}
		fmt.Fprintf(&key, "%v\x00", value)
	}
	return filter, key.String(), nil
}

// describe names a row by its key, for an error an operator has to act on.
func (s *shape) describe(row []interface{}) string {
	parts := make([]string, 0, len(s.identity))
	for _, i := range s.identity {
		// One that cannot be converted is not shown either.
		value, _, _ := s.columns[i].convert(row[i])
		parts = append(parts, keyPart(s.columns[i].Name, value))
	}
	return strings.Join(parts, ", ")
}

// keyPart shows one column of a key, as it is stored in MongoDB, in an error. A
// number or a date finds the row and says nothing else. A text can be somebody's
// e-mail address or telephone number, and an error ends in the log.
func keyPart(name string, value interface{}) string {
	switch v := value.(type) {
	case int64, float64, bson.Decimal128:
		return fmt.Sprintf("%s=%v", name, v)
	case time.Time:
		return name + "=" + strings.TrimSuffix(v.Format("2006-01-02 15:04:05.999999"), " 00:00:00")
	}
	return name + "=<not shown>"
}

// convert gives a column's value as MongoDB stores it, and beside it the
// full-precision text for a column that keeps one.
func (c column) convert(value interface{}) (converted, raw interface{}, err error) {
	if value == nil {
		return nil, nil, nil
	}

	switch c.Type {
	case schema.TYPE_NUMBER, schema.TYPE_MEDIUM_INT:
		converted, err = toLong(value)
	case schema.TYPE_BIT:
		converted, err = bitToLong(value)
	case schema.TYPE_FLOAT:
		converted, err = toDouble(value)
	case schema.TYPE_DECIMAL:
		converted, err = toDecimal(value)
	case schema.TYPE_DATE:
		converted, err = parseTime("2006-01-02", value)
	case schema.TYPE_DATETIME, schema.TYPE_TIMESTAMP:
		var at time.Time
		if at, err = parseTime("2006-01-02 15:04:05", value); err != nil {
			return nil, nil, err
		}
		if c.keepsRaw() {
			raw = c.print(at)
		}
		converted = at
	case schema.TYPE_ENUM:
		converted, err = c.enumText(value)
	case schema.TYPE_SET:
		converted, err = c.setText(value)
	case schema.TYPE_JSON:
		converted, err = canonicalJSON(value)
	case schema.TYPE_BINARY:
		converted, err = c.toBinary(value)
	default:
		if strings.Contains(strings.ToLower(c.RawType), "blob") {
			converted, err = c.toBinary(value)
		} else {
			converted, err = toText(value)
		}
	}
	if err != nil {
		return nil, nil, err
	}
	return converted, raw, nil
}

// textOf reads a value either side delivers as text.
func textOf(value interface{}) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, true
	case []byte:
		return string(v), true
	}
	return "", false
}

func unexpected(value interface{}) error {
	return fmt.Errorf("it arrived as a %T, which is not a form this column is read in", value)
}

// toLong gives every integer column the same BSON type. The driver would
// otherwise pick int or long by the size of the value, and a validator that
// asks for long refuses the small ones.
func toLong(value interface{}) (int64, error) {
	switch v := value.(type) {
	case int:
		return int64(v), nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case int64:
		return v, nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case uint:
		return fromUnsigned(uint64(v))
	case uint64:
		return fromUnsigned(v)
	}
	text, ok := textOf(value)
	if !ok {
		return 0, unexpected(value)
	}
	if n, err := strconv.ParseInt(text, 10, 64); err == nil {
		return n, nil
	}
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("it does not read as an integer")
	}
	return fromUnsigned(n)
}

func fromUnsigned(n uint64) (int64, error) {
	if n > math.MaxInt64 {
		return 0, fmt.Errorf("it is larger than %d, the largest integer MongoDB holds", math.MaxInt64)
	}
	return int64(n), nil
}

func bitToLong(value interface{}) (int64, error) {
	raw, ok := value.([]byte)
	if !ok {
		return toLong(value)
	}
	if len(raw) > 8 {
		return 0, fmt.Errorf("it is %d bytes long", len(raw))
	}
	var n uint64
	for _, b := range raw {
		n = n<<8 | uint64(b)
	}
	return fromUnsigned(n)
}

func toDouble(value interface{}) (float64, error) {
	switch v := value.(type) {
	case float64:
		return v, nil
	case float32:
		// By way of the shortest text, so a FLOAT holding 1.1 is 1.1 here and not
		// 1.10000002384.
		return strconv.ParseFloat(strconv.FormatFloat(float64(v), 'g', -1, 32), 64)
	}
	text, ok := textOf(value)
	if !ok {
		return 0, unexpected(value)
	}
	number, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, fmt.Errorf("it does not read as a number")
	}
	return number, nil
}

// toDecimal takes the digits as text and nothing else. An amount that has been
// a float on the way is no longer the amount.
func toDecimal(value interface{}) (bson.Decimal128, error) {
	text, ok := textOf(value)
	if !ok {
		return bson.Decimal128{}, unexpected(value)
	}
	decimal, err := bson.ParseDecimal128(text)
	if err != nil {
		return bson.Decimal128{}, fmt.Errorf("it has more digits than a Decimal128 holds")
	}
	return decimal, nil
}

// parseTime reads a value as UTC, which is the zone both the binlog reader and
// the source session are pinned to. A zero date is no instant at all and is
// refused with everything else that does not parse.
func parseTime(layout string, value interface{}) (time.Time, error) {
	if at, ok := value.(time.Time); ok {
		return at.UTC(), nil
	}
	text, ok := textOf(value)
	if !ok {
		return time.Time{}, unexpected(value)
	}
	at, err := time.ParseInLocation(layout, text, time.UTC)
	if err != nil {
		return time.Time{}, fmt.Errorf("it is not a date that exists")
	}
	return at, nil
}

func (c column) enumText(value interface{}) (string, error) {
	if text, ok := textOf(value); ok {
		return text, nil
	}
	n, err := toLong(value)
	if err != nil {
		return "", err
	}
	if n == 0 {
		// What MySQL stores for a value it did not recognise, and prints as this.
		return "", nil
	}
	if n < 0 || n > int64(len(c.labels)) {
		return "", fmt.Errorf("the binlog gives its value as number %d of %d", n, len(c.labels))
	}
	return c.labels[n-1], nil
}

func (c column) setText(value interface{}) (string, error) {
	if text, ok := textOf(value); ok {
		return text, nil
	}
	mask, ok := value.(int64)
	if !ok {
		return "", unexpected(value)
	}
	var chosen []string
	for i, label := range c.labels {
		if uint64(mask)&(1<<uint(i)) != 0 {
			chosen = append(chosen, label)
		}
	}
	return strings.Join(chosen, ","), nil
}

// canonicalJSON stores a JSON column as text with one spelling. MySQL puts a
// space after every colon and the binlog decoder does not, so the same row
// would otherwise differ by which of the two carried it.
func canonicalJSON(value interface{}) (string, error) {
	text, ok := textOf(value)
	if !ok {
		return "", unexpected(value)
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	var parsed interface{}
	if err := decoder.Decode(&parsed); err != nil {
		return "", fmt.Errorf("it does not read as JSON")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return "", fmt.Errorf("it holds more than one JSON value")
	}

	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(parsed); err != nil {
		return "", err
	}
	return strings.TrimSuffix(out.String(), "\n"), nil
}

// toBinary restores the zero bytes a BINARY(n) is padded with: the binlog leaves
// them off and a SELECT does not.
func (c column) toBinary(value interface{}) (bson.Binary, error) {
	text, ok := textOf(value)
	if !ok {
		return bson.Binary{}, unexpected(value)
	}
	data := []byte(text)
	if short := int(c.FixedSize) - len(data); short > 0 {
		data = append(data, make([]byte, short)...)
	}
	return bson.Binary{Data: data}, nil
}

func toText(value interface{}) (string, error) {
	text, ok := textOf(value)
	if !ok {
		return "", unexpected(value)
	}
	if !utf8.ValidString(text) {
		return "", fmt.Errorf("it is not valid UTF-8")
	}
	return text, nil
}
