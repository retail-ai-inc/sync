package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/retail-ai-inc/sync/internal/platform/resilience"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

// The value every refusal below was made with. It may be in none of the texts.
const refusedValue = "taro@example.com"

// document reads the relaxed JSON a server's answer was recorded in.
func document(t *testing.T, text string) bson.Raw {
	t.Helper()
	var read bson.Raw
	if err := bson.UnmarshalExtJSON([]byte(text), false, &read); err != nil {
		t.Fatalf("read %s: %v", text, err)
	}
	return read
}

// What MongoDB 6.0 and 8.0 answer to writes they refuse, with other values, and
// one answer that is made up to mislead.
func TestARefusedWriteIsToldWithoutItsValues(t *testing.T) {
	for _, tc := range []struct {
		name, message, details string
		code                   int
		want                   string
	}{
		{"a duplicate key", `E11000 duplicate key error collection: shop.users index: Email_1 dup key: { Email: "taro@example.com" }`, "", 11000,
			"E11000 duplicate key error collection: shop.users index: Email_1 (code 11000)"},
		{"one with a collation", `E11000 duplicate key error collection: shop.users index: my index collation: { locale: "en", strength: 2 } dup key: { Email: "taro@example.com" }`, "", 11000,
			"E11000 duplicate key error collection: shop.users index: my index (code 11000)"},
		{"one in a clustered collection", `E11000 duplicate key error collection: shop.users dup key: { _id: "taro@example.com" } found value: {}`, "", 11000,
			"E11000 duplicate key error collection: shop.users (code 11000)"},
		{"one met while a document was changed", `Plan executor error during update :: caused by :: E11000 duplicate key error collection: shop.users index: Email_1 dup key: { Email: "taro@example.com" }`, "", 11000,
			"Plan executor error during update :: caused by :: E11000 duplicate key error collection: shop.users index: Email_1 (code 11000)"},
		{"a value that reads like one", `bad value: "E11000 duplicate key error taro@example.com dup key:"`, "", 2, "bad value (code 2)"},
		{"an index with a value twice", `Index build failed: 9a5af338-a79c-436e-b0e6-461b0ed612a9: Collection shop.users ( 1c873d34-9be2-4487-b0b0-1cf0acb0c96e ) :: caused by :: E11000 duplicate key error collection: shop.users index: Email_1 dup key: { Email: "taro@example.com" }`, "", 11000,
			"Index build failed :: caused by :: E11000 duplicate key error collection: shop.users index: Email_1 (code 11000)"},
		{"an index that a value does not fit", `Index build failed: 3bfbca45-c36d-4908-a3eb-49b07283a410: Collection shop.users ( 65e74d5c-1a54-4a3b-a03f-289a579713c1 ) :: caused by :: language override unsupported: taro@example.com`, "", 17262,
			"Index build failed :: caused by :: language override unsupported (code 17262)"},
		{"a value that reads like that one", `bad value: "Index build failed: a: Collection b ( c ) :: caused by :: taro@example.com"`, "", 2, "bad value (code 2)"},
		{"a schema", "Document failed validation", `{"failingDocumentId": "taro@example.com", "details": {"operatorName": "$jsonSchema", "schemaRulesNotSatisfied": [
			{"operatorName": "properties", "propertiesNotSatisfied": [
				{"propertyName": "Email", "description": "an address", "details": [{"operatorName": "maxLength", "specifiedAs": {"maxLength": 4}, "reason": "specified string length was not satisfied", "consideredValue": "taro@example.com"}]},
				{"propertyName": "Contact", "details": [{"operatorName": "properties", "propertiesNotSatisfied": [
					{"propertyName": "Phone", "details": [{"operatorName": "bsonType", "specifiedAs": {"bsonType": "int"}, "reason": "type did not match", "consideredValue": "taro@example.com", "consideredType": "string"}]}]}]}]},
			{"operatorName": "additionalProperties", "specifiedAs": {"additionalProperties": false}, "additionalProperties": ["Extra"]},
			{"operatorName": "required", "specifiedAs": {"required": ["Amount"]}, "missingProperties": ["Amount"]}]}}`, 121,
			"Document failed validation: Email specified string length was not satisfied (maxLength), " +
				"Contact.Phone type did not match (bsonType, found string), Extra is not allowed, Amount is missing (code 121)"},
		{"a schema that holds many fields to be wrong", "Document failed validation",
			`{"details": {"operatorName": "$jsonSchema", "schemaRulesNotSatisfied": [{"operatorName": "required", "missingProperties": ["a", "b", "c", "d", "e", "f", "g"]}]}}`, 121,
			"Document failed validation: a is missing, b is missing, c is missing, d is missing, e is missing, and 2 more (code 121)"},
		{"a list with a value twice", "Document failed validation", `{"details": {"operatorName": "$jsonSchema", "schemaRulesNotSatisfied": [{"operatorName": "properties", "propertiesNotSatisfied": [
			{"propertyName": "Tags", "details": [{"operatorName": "uniqueItems", "specifiedAs": {"uniqueItems": true}, "reason": "found a duplicate item", "consideredValue": ["taro@example.com", "taro@example.com"], "duplicatedValue": "taro@example.com"}]}]}]}}`, 121,
			"Document failed validation: Tags found a duplicate item (uniqueItems) (code 121)"},
		{"a rule written as a query", "Document failed validation", `{"details": {"operatorName": "$and", "clausesNotSatisfied": [
			{"index": 0, "details": {"operatorName": "$ne", "specifiedAs": {"Email": {"$ne": "taro@example.com"}}, "reason": "comparison succeeded", "consideredValue": "taro@example.com"}}]}}`, 121,
			"Document failed validation: comparison succeeded ($ne) (code 121)"},
		{"another _id", `After applying the update, the (immutable) field '_id' was found to have been altered to _id: "taro@example.com"`, "", 66,
			"After applying the update, the (immutable) field (code 66)"},
		{"a path through a value", `Cannot create field 'x' in element {Email: "taro@example.com"}`, "", 28, "Cannot create field (code 28)"},
		{"a place that is none", `Can't extract geo keys: { _id: 1, loc: { type: "taro@example.com" } }  unknown GeoJSON type: { type: "taro@example.com" }`, "", 16755,
			"Can't extract geo keys (code 16755)"},
		{"a value without quotes", "language override unsupported: taro@example.com", "", 17262, "language override unsupported (code 17262)"},
		{"a document that is too large", "BSONObj size: 37888939 (0x24223AB) is invalid. Size must be between 0 and 16793600(16MB) First element: _id: taro@example.com", "", 10334,
			"BSONObj size: 37888939 (0x24223AB) is invalid. Size must be between 0 and 16793600(16MB) (code 10334)"},
		{"a write that met another", "Caused by :: Write conflict during plan execution and yielding is disabled. :: Please retry your operation or multi-document transaction.", "", 112,
			"Caused by :: Write conflict during plan execution and yielding is disabled. :: Please retry your operation or multi-document transaction. (code 112)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write := mongo.WriteError{Code: tc.code, Message: tc.message}
			if tc.details != "" {
				write.Details = document(t, tc.details)
			}
			users := &domain.Event{NS: domain.Namespace{DB: "shop", Object: "users"}}

			// Each shape a driver call gives a refusal in, and what is put before it.
			for shape, given := range map[string]struct {
				err    error
				before string
			}{
				"insert":        {mongo.WriteException{WriteErrors: mongo.WriteErrors{write}}, "a change to shop.users: "},
				"many":          {mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{{WriteError: write}}}, "a change to shop.users: "},
				"several":       {mongo.ClientBulkWriteException{WriteErrors: map[int]mongo.WriteError{0: write}}, "a change to shop.users: "},
				"whole request": {mongo.ClientBulkWriteException{WriteError: &write}, ""},
			} {
				told := WithoutValues(fmt.Errorf("copy rows: %w", given.err), []*domain.Event{users}, nil)
				if want := "copy rows: " + given.before + tc.want; told.Error() != want {
					t.Errorf("%s:\n got %q\nwant %q", shape, told, want)
				}
				if strings.Contains(told.Error(), refusedValue) {
					t.Errorf("%s: the refused value is in %q", shape, told)
				}
				if codes := mongo.ErrorCodes(told); len(codes) != 1 || codes[0] != tc.code {
					t.Errorf("%s: the codes read %v, want %d still there for whatever goes by it", shape, codes, tc.code)
				}
			}
		})
	}
}

// A privilege that is missing is refused with the command, documents and all.
func TestACommandThatIsRefusedIsNotRepeated(t *testing.T) {
	told := WithoutValues(mongo.CommandError{Code: 13, Name: "Unauthorized", Message: `not authorized on shop to execute command { insert: "users", ` +
		`documents: [ { Email: "taro@example.com" } ], $db: "shop" }`}, nil, nil)
	if want := "not authorized on shop to execute command (Unauthorized, code 13)"; told.Error() != want {
		t.Errorf("got %q, want %q", told, want)
	}
	if resilience.IsConnectionError(told) {
		t.Error("a missing privilege is taken for a connection that broke")
	}
}

func TestEveryRefusedWriteOfARequestIsNamed(t *testing.T) {
	var sent []*domain.Event
	var refused []mongo.BulkWriteError
	for i := range 6 {
		sent = append(sent, &domain.Event{Key: fmt.Sprint(100 + i)})
		if i > 0 {
			refused = append(refused, mongo.BulkWriteError{WriteError: mongo.WriteError{Index: i, Code: 121, Message: "Document failed validation"}})
		}
	}
	told := WithoutValues(mongo.BulkWriteException{WriteErrors: refused}, sent,
		func(event *domain.Event) string { return "row " + event.Key })
	const want = "row 101: Document failed validation (code 121); row 102: Document failed validation (code 121); " +
		"row 103: Document failed validation (code 121); and 2 more"
	if told.Error() != want {
		t.Errorf("got  %q\nwant %q", told, want)
	}

	// An index the request does not have names nothing, and takes nothing down.
	refused[0].Index = 99
	if told := WithoutValues(mongo.BulkWriteException{WriteErrors: refused[:1]}, sent, nil); told.Error() != "Document failed validation (code 121)" {
		t.Errorf("got %q", told)
	}
}

// Nothing here comes from a document, and somebody has to be able to read it.
func TestAnErrorThatIsNotARefusalIsLeftAsItIs(t *testing.T) {
	for _, err := range []error{
		nil,
		errors.New("anything else"),
		mongo.CommandError{Message: "connection(db:27017[-5]) socket was unexpectedly closed: EOF", Labels: []string{"NetworkError"}},
		fmt.Errorf("apply: %w", context.DeadlineExceeded),
	} {
		if got := WithoutValues(err, nil, nil); fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", err) {
			t.Errorf("%v came back as %v", err, got)
		}
	}

	concern := mongo.BulkWriteException{WriteConcernError: &mongo.WriteConcernError{Name: "WriteConcernTimeout", Code: 64, Message: "waiting for replication timed out"}}
	if got := WithoutValues(concern, nil, nil); got.Error() != "waiting for replication timed out (WriteConcernTimeout, code 64)" {
		t.Errorf("got %q", got)
	}

	once := WithoutValues(mongo.CommandError{Code: 13, Message: "not authorized"}, nil, nil)
	if twice := WithoutValues(fmt.Errorf("apply the batch: %w", once), nil, nil); twice.Error() != "apply the batch: not authorized (code 13)" {
		t.Errorf("told twice it reads %q", twice)
	}
}

// The one-request path, from the server's answer to the error the runner logs.
func TestABatchTheTargetRefusesIsReportedWithoutItsValues(t *testing.T) {
	_, client := newBulkWriteTarget(t, bulkWriteReply(0, 0, bson.D{
		{Key: "ok", Value: 0.0},
		{Key: "idx", Value: int32(1)},
		{Key: "code", Value: int32(121)},
		{Key: "errmsg", Value: "Document failed validation"},
		{Key: "errInfo", Value: document(t, `{"failingDocumentId": "taro@example.com", "details": {"operatorName": "$jsonSchema", "schemaRulesNotSatisfied": [
			{"operatorName": "properties", "propertiesNotSatisfied": [{"propertyName": "Email", "details": [
				{"operatorName": "maxLength", "reason": "specified string length was not satisfied", "consideredValue": "taro@example.com"}]}]}]}}`)},
	}))
	applier := oneRequestApplier(client)
	applier.Name = func(event *domain.Event) string { return "the row of " + event.NS.Object }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := applier.Apply(ctx, [][]*domain.Event{{deltaTo("orders", "a"), writeEvent("payments", "b")}}, domain.Position{})
	if err == nil {
		t.Fatal("a refused write went unreported")
	}
	if strings.Contains(err.Error(), refusedValue) {
		t.Errorf("the refused value is in %q", err)
	}
	for _, want := range []string{"the row of payments", "Email", "Document failed validation"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%q does not say %q", err, want)
		}
	}
}
