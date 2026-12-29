package mysqlmongo

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/schema"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/security"
)

// ledgerLines describes the replicated table as canal does.
func ledgerLines() *schema.Table {
	table := &schema.Table{Schema: "shop", Name: "LedgerLines"}
	table.AddColumn("Id", "bigint unsigned", "", "auto_increment")
	table.AddColumn("Direction", "enum('DEBIT','CREDIT')", "utf8mb4_unicode_ci", "")
	table.AddColumn("Amount", "decimal(20,4)", "", "")
	table.AddColumn("BookedOn", "date", "", "")
	table.AddColumn("SettledAt", "datetime(6)", "", "")
	table.PKColumns = []int{0, 3}
	return table
}

func shapeFor(t *testing.T, table *schema.Table, policy security.TableSecurity) *shape {
	t.Helper()

	s, err := shapeOf(table, policy)
	if err != nil {
		t.Fatalf("shapeOf: %v", err)
	}
	return s
}

func decimal(t *testing.T, text string) bson.Decimal128 {
	t.Helper()

	d, err := bson.ParseDecimal128(text)
	if err != nil {
		t.Fatalf("parse %q: %v", text, err)
	}
	return d
}

// The error names the row, the column and the reason, and ends in the log.
func TestAValueThatCannotBeStoredIsReportedWithoutAnyOfTheRow(t *testing.T) {
	table := &schema.Table{Schema: "shop", Name: "Members"}
	table.AddColumn("Email", "varchar(64)", "utf8mb4_bin", "")
	table.AddColumn("Number", "bigint", "", "")
	table.AddColumn("JoinedOn", "date", "", "")
	table.AddColumn("Score", "double", "", "")
	table.PKColumns = []int{0, 1}
	s := shapeFor(t, table, security.TableSecurity{})

	for want, row := range map[string][]interface{}{
		"shop.Members.JoinedOn (date) of the row with Email=<not shown>, Number=7 cannot be stored in MongoDB: " +
			"it is not a date that exists": {"private@example.com", int64(7), "2026-02-31", 1.5},
		"shop.Members.Score (double) of the row with Email=<not shown>, Number=7 cannot be stored in MongoDB: " +
			"it does not read as a number": {[]byte("private@example.com"), []byte("7"), []byte("2026-02-28"), []byte("31 private")},
		// The key itself is what cannot be read.
		"shop.Members.Number (bigint) of the row with Email=<not shown>, Number=<not shown> cannot be stored in " +
			"MongoDB: it does not read as an integer": {"private@example.com", "31 private", "2026-02-28", 1.5},
	} {
		if _, err := s.document(row); !domain.IsUnrecoverable(err) || !strings.HasSuffix(err.Error(), want) {
			t.Errorf("err = %v\nwant %s", err, want)
		}
	}
}

// A failure means a row's document depends on whether the copy or the stream
// carried it, so a comparison would report differences that are not in the data.
func TestTheCopyAndTheStreamGiveOneDocument(t *testing.T) {
	s := shapeFor(t, ledgerLines(), security.TableSecurity{})

	streamed, err := s.document([]interface{}{
		uint64(7), int64(2), "1234567890123456.7800", "2026-12-31", "2026-12-31 23:59:59.123456"})
	if err != nil {
		t.Fatalf("the stream's row: %v", err)
	}
	copied, err := s.document([]interface{}{
		int64(7), []byte("CREDIT"), []byte("1234567890123456.7800"), []byte("2026-12-31"),
		[]byte("2026-12-31 23:59:59.123456")})
	if err != nil {
		t.Fatalf("the copy's row: %v", err)
	}

	want := bson.D{
		{Key: "Id", Value: int64(7)},
		{Key: "Direction", Value: "CREDIT"},
		{Key: "Amount", Value: decimal(t, "1234567890123456.7800")},
		{Key: "BookedOn", Value: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)},
		{Key: "SettledAt", Value: time.Date(2026, 12, 31, 23, 59, 59, 123456000, time.UTC)},
		{Key: "SettledAtRaw", Value: "2026-12-31 23:59:59.123456"},
	}
	if !reflect.DeepEqual(streamed, want) {
		t.Errorf("streamed = %v\nwant       %v", streamed, want)
	}
	if !reflect.DeepEqual(copied, want) {
		t.Errorf("copied = %v\nwant     %v", copied, want)
	}
}

func TestAbsentValuesStayAbsent(t *testing.T) {
	s := shapeFor(t, ledgerLines(), security.TableSecurity{})

	doc, err := s.document([]interface{}{uint64(1), int64(1), "0.0000", "2026-01-01", nil})
	if err != nil {
		t.Fatalf("document: %v", err)
	}
	for _, field := range doc {
		if strings.HasPrefix(field.Key, "SettledAt") && field.Value != nil {
			t.Errorf("%s = %v, want null", field.Key, field.Value)
		}
	}
}

func columnOf(t *testing.T, rawType string) column {
	t.Helper()

	table := &schema.Table{Schema: "shop", Name: "t"}
	table.AddColumn("id", "int", "", "")
	table.AddColumn("c", rawType, "", "")
	table.PKColumns = []int{0}
	return shapeFor(t, table, security.TableSecurity{}).columns[1]
}

func TestEveryColumnTypeReadsTheSameFromEitherSide(t *testing.T) {
	tests := []struct {
		rawType          string
		streamed, copied interface{}
		want             interface{}
	}{
		{"tinyint", int8(-1), int64(-1), int64(-1)},
		{"mediumint unsigned", uint32(16777215), int64(16777215), int64(16777215)},
		{"bigint unsigned", uint64(9223372036854775807), []byte("9223372036854775807"), int64(9223372036854775807)},
		{"year", int(2026), int64(2026), int64(2026)},
		{"float", float32(1.1), float32(1.1), 1.1},
		{"double", 1.1, 1.1, 1.1},
		{"decimal(65,30)", "-0.10", []byte("-0.10"), decimal(t, "-0.10")},
		{"timestamp", "2026-01-02 03:04:05", []byte("2026-01-02 03:04:05"),
			time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)},
		{"time", "12:34:56", []byte("12:34:56"), "12:34:56"},
		{"bit(9)", int64(257), []byte{1, 1}, int64(257)},
		{"set('a','b,c','d')", int64(6), []byte("b,c,d"), "b,c,d"},
		{"json", []byte(`{"b":1,"a":"<x>"}`), []byte(`{"a": "<x>", "b": 1}`), `{"a":"<x>","b":1}`},
		{"binary(4)", "ab", []byte("ab\x00\x00"), bson.Binary{Data: []byte("ab\x00\x00")}},
		{"blob", []byte{0xff}, []byte{0xff}, bson.Binary{Data: []byte{0xff}}},
		{"text", []byte("日本"), []byte("日本"), "日本"},
	}
	for _, tt := range tests {
		t.Run(tt.rawType, func(t *testing.T) {
			c := columnOf(t, tt.rawType)
			for side, value := range map[string]interface{}{"stream": tt.streamed, "copy": tt.copied} {
				got, _, err := c.convert(value)
				if err != nil {
					t.Fatalf("%s: %v", side, err)
				}
				if !reflect.DeepEqual(got, tt.want) {
					t.Errorf("%s = %#v, want %#v", side, got, tt.want)
				}
			}
		})
	}
}

// A value written as something close to it is an error nobody would find.
func TestAValueWithNoExactEquivalentStopsTheTask(t *testing.T) {
	tests := []struct {
		name, rawType string
		value         interface{}
	}{
		{"an integer past the largest long", "bigint unsigned", uint64(9223372036854775808)},
		{"a decimal past 34 digits", "decimal(65,0)", strings.Repeat("9", 40)},
		{"a decimal that has been a float", "decimal(20,4)", 1.1},
		{"a zero date", "date", "0000-00-00"},
		{"a zero datetime", "datetime(6)", "0000-00-00 00:00:00.000000"},
		{"an enum number the column does not have", "enum('a')", int64(2)},
		{"text that is not UTF-8", "varchar(10)", "\xff\xfe"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := &schema.Table{Schema: "shop", Name: "t"}
			table.AddColumn("id", "int", "", "")
			table.AddColumn("c", tt.rawType, "", "")
			table.PKColumns = []int{0}

			_, err := shapeFor(t, table, security.TableSecurity{}).
				document([]interface{}{int32(42), tt.value})
			if !errors.Is(err, domain.ErrUnrecoverable) {
				t.Fatalf("err = %v, want the task stopped", err)
			}
			if !strings.Contains(err.Error(), "shop.t.c") || !strings.Contains(err.Error(), "id=42") {
				t.Errorf("err = %v, want the column and the row named", err)
			}
		})
	}
}

func TestEnumValuesAreReadWithTheirQuotesAndCommas(t *testing.T) {
	got, err := labelsOf(`enum('a','it''s','b,c','')`)
	if err != nil {
		t.Fatalf("labelsOf: %v", err)
	}
	if want := []string{"a", "it's", "b,c", ""}; !reflect.DeepEqual(got, want) {
		t.Errorf("labels = %q, want %q", got, want)
	}
	for _, broken := range []string{"enum", "enum(a)", "enum('a"} {
		if _, err := labelsOf(broken); err == nil {
			t.Errorf("labelsOf(%q) was accepted", broken)
		}
	}
}

// A partitioned table has its partitioning column in the primary key, and a row
// whose date is corrected must still find the document it already has.
func TestAnAutoIncrementColumnIdentifiesARowByItself(t *testing.T) {
	table := ledgerLines()
	if got := shapeFor(t, table, security.TableSecurity{}).identityNames(); !reflect.DeepEqual(got, []string{"Id"}) {
		t.Errorf("identity = %v, want Id alone", got)
	}

	table.Columns[0].IsAuto = false
	want := []string{"Id", "BookedOn"}
	if got := shapeFor(t, table, security.TableSecurity{}).identityNames(); !reflect.DeepEqual(got, want) {
		t.Errorf("identity = %v, want the whole key %v", got, want)
	}
}

func TestATableThatCannotBeConvertedIsRefusedBeforeItIsRead(t *testing.T) {
	tests := []struct {
		name  string
		build func(*schema.Table)
	}{
		{"no primary key", func(t *schema.Table) { t.PKColumns = nil }},
		{"a column in the way of the raw companion", func(t *schema.Table) {
			t.AddColumn("SettledAtRaw", "varchar(30)", "utf8mb4_bin", "")
		}},
		{"text in another character set", func(t *schema.Table) {
			t.AddColumn("Note", "varchar(30)", "sjis_japanese_ci", "")
		}},
		{"a point", func(t *schema.Table) { t.AddColumn("Place", "point", "", "") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := ledgerLines()
			tt.build(table)
			if _, err := shapeOf(table, security.TableSecurity{}); !errors.Is(err, domain.ErrUnrecoverable) {
				t.Errorf("err = %v, want it refused", err)
			}
		})
	}
}

func rule(field string) security.TableSecurity {
	return security.TableSecurity{SecurityEnabled: true,
		FieldSecurity: []security.FieldSecurityConfig{{Field: field, SecurityType: "masked"}}}
}

// The companion field holds the same value, so masking only the date would leave
// it readable right beside it.
func TestMaskingAColumnMasksItsRawCompanionToo(t *testing.T) {
	doc, err := shapeFor(t, ledgerLines(), rule("settledat")).document([]interface{}{
		uint64(1), int64(1), "1.0000", "2026-01-01", "2026-01-02 03:04:05.123456"})
	if err != nil {
		t.Fatalf("document: %v", err)
	}
	for _, field := range doc {
		if field.Key == "SettledAtRaw" && strings.Contains(field.Value.(string), "2026") {
			t.Errorf("SettledAtRaw = %v, want it masked", field.Value)
		}
		if at, ok := field.Value.(time.Time); ok && field.Key == "SettledAt" && !at.IsZero() {
			t.Errorf("SettledAt = %v, want it masked", at)
		}
	}
}

func TestAFieldSecurityRuleThatCannotBeHonouredIsRefused(t *testing.T) {
	for name, field := range map[string]string{
		"the key itself": "Id", "no such column": "Amuont", "a path into a column": "Amount.value",
		// Documents are not addressed by it, but the copy's progress holds it.
		"the rest of the primary key": "BookedOn",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := shapeOf(ledgerLines(), rule(field)); !errors.Is(err, domain.ErrUnrecoverable) {
				t.Errorf("err = %v, want it refused", err)
			}
		})
	}
}

func TestAFieldSecurityRuleOfAnUnknownTypeIsRefused(t *testing.T) {
	policy := rule("Amount")
	policy.FieldSecurity[0].SecurityType = "encryptd"
	if _, err := shapeOf(ledgerLines(), policy); !errors.Is(err, domain.ErrUnrecoverable) {
		t.Errorf("err = %v, want it refused", err)
	}
}

// What comes back has to be the value, not how the program happened to print it.
func TestAnEncryptedColumnDecryptsToTheValueMySQLHolds(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	t.Setenv("SYNC_FIELD_KEY", hex.EncodeToString(key))
	block, _ := aes.NewCipher(key)
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}

	table := ledgerLines()
	table.PKColumns = []int{0} // no column of the key may be protected
	table.AddColumn("OpenedAt", "datetime", "", "")
	table.AddColumn("Seal", "varbinary(8)", "", "")
	row := []interface{}{uint64(1), int64(2), "-1.5000", "2026-01-02", "2026-01-02 03:04:05.123456",
		"2026-01-02 03:04:05", "\x00\xff\x10"}
	want := map[string]string{"Direction": "CREDIT", "Amount": "-1.5000", "BookedOn": "2026-01-02",
		"SettledAt": "2026-01-02 03:04:05.123456", "SettledAtRaw": "2026-01-02 03:04:05.123456",
		"OpenedAt": "2026-01-02 03:04:05", "Seal": "\x00\xff\x10"}

	policy := security.TableSecurity{SecurityEnabled: true}
	for _, c := range table.Columns[1:] {
		policy.FieldSecurity = append(policy.FieldSecurity,
			security.FieldSecurityConfig{Field: c.Name, SecurityType: "Encrypted"})
	}
	doc, err := shapeFor(t, table, policy).document(row)
	if err != nil {
		t.Fatalf("document: %v", err)
	}
	for _, field := range doc[1:] {
		text, _ := field.Value.(string)
		sealed, err := base64.StdEncoding.DecodeString(text)
		if err != nil || len(sealed) < gcm.NonceSize() {
			t.Errorf("%s = %v, want it encrypted", field.Key, field.Value)
			continue
		}
		plain, err := gcm.Open(nil, sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():], nil)
		if err != nil || string(plain) != want[field.Key] {
			t.Errorf("%s decrypts to %q (%v), want %q", field.Key, plain, err, want[field.Key])
		}
	}
}

// A validator asks for a type, so a masked amount written as text would stop the task.
func TestAMaskedAmountIsStillADecimal(t *testing.T) {
	doc, err := shapeFor(t, ledgerLines(), rule("Amount")).document([]interface{}{
		uint64(1), int64(1), "123.4500", "2026-01-01", nil})
	if err != nil {
		t.Fatalf("document: %v", err)
	}
	if doc[2].Value != decimal(t, "0") {
		t.Errorf("Amount = %#v, want a decimal zero", doc[2].Value)
	}
}

// Two rows a few microseconds apart have the same MongoDB date, so either would
// be written over the other and a delete of one would remove both.
func TestAKeyFinerThanAMongoDBDateIsRefused(t *testing.T) {
	keyed := func(kind string) *schema.Table {
		table := &schema.Table{Schema: "shop", Name: "Readings"}
		table.AddColumn("Sensor", "bigint", "", "")
		table.AddColumn("ReadAt", kind, "", "")
		table.PKColumns = []int{0, 1}
		return table
	}
	for _, kind := range []string{"datetime(6)", "timestamp(6)", "datetime(4)"} {
		_, err := shapeOf(keyed(kind), security.TableSecurity{})
		if !errors.Is(err, domain.ErrUnrecoverable) || !strings.Contains(err.Error(), "shop.Readings.ReadAt") {
			t.Errorf("%s: err = %v, want the column refused by name", kind, err)
		}
	}

	s := shapeFor(t, keyed("datetime(3)"), security.TableSecurity{})
	_, first, err := s.address([]interface{}{int64(1), "2026-01-02 03:04:05.001"})
	if err != nil {
		t.Fatal(err)
	}
	_, second, err := s.address([]interface{}{int64(1), "2026-01-02 03:04:05.002"})
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Errorf("two rows a millisecond apart are both found by %q", first)
	}

	// Found by the auto-increment column alone, so the time is no part of it.
	keyedByID := keyed("datetime(6)")
	keyedByID.Columns[0].IsAuto = true
	shapeFor(t, keyedByID, security.TableSecurity{})
}

func TestTheValuesOfAnEnumStayOutOfAnError(t *testing.T) {
	table := ledgerLines()
	s := shapeFor(t, table, security.TableSecurity{})
	_, err := s.document([]interface{}{int64(1), int64(9), "1.0", "2026-01-01", nil})
	if err == nil || !strings.Contains(err.Error(), "Direction (enum)") || strings.Contains(err.Error(), "DEBIT") {
		t.Errorf("err = %v, want the column and its kind without its values", err)
	}
	if _, err := labelsOf("enum('a-secret'"); err != nil && strings.Contains(err.Error(), "a-secret") {
		t.Errorf("err = %v, shows a value", err)
	}
	for raw, want := range map[string]string{"enum('a')": "enum", "SET('a')": "SET", "datetime(6)": "datetime(6)"} {
		if got := typeName(raw); got != want {
			t.Errorf("typeName(%q) = %q, want %q", raw, got, want)
		}
	}
}

// Taken for one row, its old document would be left behind when the key changes.
func TestTwoTextKeysAreNotTakenForOne(t *testing.T) {
	table := &schema.Table{Schema: "shop", Name: "Codes"}
	table.AddColumn("A", "varchar(9)", "utf8mb4_bin", "")
	table.AddColumn("B", "varchar(9)", "utf8mb4_bin", "")
	table.PKColumns = []int{0, 1}
	s := shapeFor(t, table, security.TableSecurity{})
	_, one, err := s.address([]interface{}{"x\x00y", "z"})
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := s.address([]interface{}{"x", "y\x00z"})
	if err != nil {
		t.Fatal(err)
	}
	if one == other {
		t.Errorf("both are %q", one)
	}
}

func TestWhatChangesHowADocumentIsFound(t *testing.T) {
	table := func(key string, columns ...string) *schema.Table {
		made := &schema.Table{Schema: "shop", Name: "Lines"}
		for i, c := range columns {
			name, rest, _ := strings.Cut(c, " ")
			kind, auto := strings.CutSuffix(rest, " auto")
			extra := ""
			if auto {
				extra = "auto_increment"
			}
			made.AddColumn(name, kind, "", extra)
			if strings.Contains(key, name) {
				made.PKColumns = append(made.PKColumns, i)
			}
		}
		return made
	}
	before := table("Id Day", "Id int", "Day date", "N int")
	for name, tt := range map[string]struct {
		after *schema.Table
		want  bool
	}{
		"the same":              {table("Id Day", "Id int", "Day date", "N int"), false},
		"a column added":        {table("Id Day", "M int", "Id int", "Day date", "N int"), false},
		"another column's type": {table("Id Day", "Id int", "Day date", "N varchar(9)"), false},
		"a wider integer":       {table("Id Day", "Id bigint", "Day date", "N int"), false},
		"a medium integer":      {table("Id Day", "Id mediumint", "Day date", "N int"), false},
		"AUTO_INCREMENT":        {table("Id Day", "Id int auto", "Day date", "N int"), true},
		"a text":                {table("Id Day", "Id varchar(9)", "Day date", "N int"), true},
		"another column":        {table("Id N", "Id int", "Day date", "N int"), true},
	} {
		if got := newKey(before, tt.after); got != tt.want {
			t.Errorf("%s: %t, want %t", name, got, tt.want)
		}
	}
	auto := table("Id Day", "Id int auto", "Day date", "N int")
	if newKey(auto, table("Id Day", "Id int auto", "Day datetime", "N int")) {
		t.Error("a column beside the AUTO_INCREMENT one was minded, and no document is found by it")
	}
	if !newKey(table("Id", "Id int"), table("id", "id int")) {
		t.Error("a key that became another field was not minded")
	}
	if !newKey(table("Hash", "Hash varchar(16)"), table("Hash", "Hash blob")) {
		t.Error("a text that became bytes was not minded")
	}
	if !newKey(table("At", "At datetime(3)"), table("At", "At datetime(6)")) {
		t.Error("a time finer than a document holds was not minded")
	}
}

func TestAColumnThatIsGoneIsNoticed(t *testing.T) {
	table := func(columns ...string) *schema.Table {
		made := &schema.Table{Schema: "shop", Name: "Lines"}
		for _, c := range columns {
			made.AddColumn(c, "int", "", "")
		}
		return made
	}
	before := table("Id", "Note")
	if lostColumn(before, table("more", "Note", "Id")) {
		t.Error("a column was missed that is still there")
	}
	if !lostColumn(before, table("Id", "Memo")) || !lostColumn(before, table("Id", "note")) {
		t.Error("a renamed column was not noticed")
	}
}
