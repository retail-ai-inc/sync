package mongodb

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

// What a failed write may say.
//
// A server explains a refusal by quoting what it was sent: a duplicate key with
// the value that is taken, a validator with every value it looked at, a missing
// privilege with the whole command, documents and all. An error ends in the
// log, which is kept and read elsewhere than the tables. So what is told is
// which write was refused, by what, and why.

// refusal is a server's error told without the values it quotes. The error
// itself stays reachable, for whatever goes by its type or its code.
type refusal struct {
	text  string
	cause error
}

func (r *refusal) Error() string { return r.text }
func (r *refusal) Unwrap() error { return r.cause }

// WithoutValues tells a failed write without the values of its documents.
//
// sent holds the changes the writes of the request were made from, in their
// order, and name says which row or document one is about, so that somebody can
// find it. Without a name the collection has to do, and without sent the
// server's words. An error no server gave is returned as it is: it is about a
// connection and holds no document.
func WithoutValues(err error, sent []*domain.Event, name func(event *domain.Event) string) error {
	var told *refusal
	if err == nil || errors.As(err, &told) {
		return err
	}
	text, raw := retold(err, func(i int) string {
		switch {
		case i < 0 || i >= len(sent):
			return ""
		case name == nil:
			return "a change to " + sent[i].NS.String() + ": "
		}
		return name(sent[i]) + ": "
	})
	if raw == nil {
		return err
	}
	// What was put around the server's words is kept when it can be told apart.
	if before, after, found := strings.Cut(err.Error(), raw.Error()); found {
		text = before + text + after
	}
	return &refusal{text: text, cause: err}
}

// How many refused writes, and how many fields of one, are told one by one. A
// batch can hold a thousand that were refused alike.
const (
	retoldWrites = 3
	retoldFields = 5
)

// retold finds the server's error in a chain and tells it anew.
func retold(err error, which func(i int) string) (text string, raw error) {
	var (
		several  mongo.ClientBulkWriteException
		bulk     mongo.BulkWriteException
		single   mongo.WriteException
		command  mongo.CommandError
		writes   []string
		refused  int
		concerns []mongo.WriteConcernError
	)
	tell := func(i int, e mongo.WriteError) {
		if refused++; refused <= retoldWrites {
			writes = append(writes, which(i)+sentence(e.Message, e.Details, "", e.Code))
		}
	}

	switch {
	case errors.As(err, &several):
		raw, concerns = several, several.WriteConcernErrors
		if several.WriteError != nil {
			tell(-1, *several.WriteError)
		}
		at := make([]int, 0, len(several.WriteErrors))
		for i := range several.WriteErrors {
			at = append(at, i)
		}
		slices.Sort(at)
		for _, i := range at {
			tell(i, several.WriteErrors[i])
		}
	case errors.As(err, &bulk):
		raw = bulk
		for _, e := range bulk.WriteErrors {
			tell(e.Index, e.WriteError)
		}
		if bulk.WriteConcernError != nil {
			concerns = append(concerns, *bulk.WriteConcernError)
		}
	case errors.As(err, &single):
		raw = single
		for _, e := range single.WriteErrors {
			tell(e.Index, e)
		}
		if single.WriteConcernError != nil {
			concerns = append(concerns, *single.WriteConcernError)
		}
	case errors.As(err, &command) && command.Code != 0:
		return sentence(command.Message, nil, command.Name, int(command.Code)), command
	default:
		return "", nil
	}

	if refused > retoldWrites {
		writes = append(writes, fmt.Sprintf("and %d more", refused-retoldWrites))
	}
	for _, e := range concerns {
		writes = append(writes, sentence(e.Message, nil, e.Name, e.Code))
	}
	if len(writes) == 0 {
		return "the server named no reason", raw
	}
	return strings.Join(writes, "; "), raw
}

// sentence is one error of a server: its words as far as they hold no value,
// the fields a validator turned down, and the code to look up.
func sentence(message string, details bson.Raw, name string, code int) string {
	said := beforeQuote(message)
	if fields := turnedDown(details, ""); len(fields) > 0 {
		if more := len(fields) - retoldFields; more > 0 {
			fields = append(fields[:retoldFields], fmt.Sprintf("and %d more", more))
		}
		said += ": " + strings.Join(fields, ", ")
	}
	if name != "" {
		return strings.TrimSpace(fmt.Sprintf("%s (%s, code %d)", said, name, code))
	}
	return strings.TrimSpace(fmt.Sprintf("%s (code %d)", said, code))
}

// knownSentences go on past a colon with something other than a value: the
// index of a duplicate key, and the size of a document that is too large. The
// server can put what it was doing in front of either.
var knownSentences = regexp.MustCompile(
	`(E1100[01] duplicate key error .*?)(?: collation:| dup key:)|` +
		`(BSONObj size: \d+ \(0x[0-9A-Fa-f]+\) is invalid\. Size must be between 0 and \d+\(\d+MB\))`)

// indexBuild is what the server says before the reason why an index could not be
// built. It names the build and the collection by numbers, after a colon each.
var indexBuild = regexp.MustCompile(`Index build failed: \S+: Collection .+? \( \S+ \) :: caused by :: `)

// beforeQuote is a server's sentence up to where it begins to quote. A brace or
// a bracket opens a document and a quotation mark a text; a colon leads up to
// one of them, or to the bare value.
func beforeQuote(message string) string {
	message = indexBuild.ReplaceAllString(message, "Index build failed :: caused by :: ")
	starts, ends := -1, 0
	if at := knownSentences.FindStringSubmatchIndex(message); at != nil {
		starts, ends = at[0], max(at[3], at[5])
	}
	letter := func(i int) bool {
		return i >= 0 && i < len(message) &&
			(message[i] >= 'a' && message[i] <= 'z' || message[i] >= 'A' && message[i] <= 'Z')
	}
	for i := range len(message) {
		if i == starts {
			return message[:ends]
		}
		quotes := false
		switch message[i] {
		case '{', '[', '"':
			quotes = true
		case '\'':
			// Not the apostrophe of "can't".
			quotes = !letter(i-1) || !letter(i+1)
		case ':':
			// Not the "::" the server puts between a failure and its cause.
			quotes = !strings.HasPrefix(message[i+1:], ":") && !strings.HasSuffix(message[:i], ":")
		}
		if quotes {
			return strings.TrimSpace(message[:i])
		}
	}
	return message
}

// turnedDown lists the fields a validator refused and why. The server puts the
// value next to each reason, so only the names and its own phrases are read,
// from the places known to hold them.
func turnedDown(details bson.Raw, field string) []string {
	elements, err := details.Elements()
	if err != nil {
		return nil
	}
	text := func(name string) string {
		found, _ := details.Lookup(name).StringValueOK()
		return found
	}
	if name := text("propertyName"); name != "" {
		field = strings.TrimPrefix(field+"."+name, ".")
	}

	var found []string
	if reason := text("reason"); reason != "" {
		rule := text("operatorName")
		if kind := text("consideredType"); kind != "" {
			rule += ", found " + kind
		}
		found = append(found, strings.TrimSpace(fmt.Sprintf("%s %s (%s)", field, beforeQuote(reason), rule)))
	}
	for _, element := range elements {
		switch element.Key() {
		case "missingProperties":
			for _, name := range namesIn(element.Value()) {
				found = append(found, strings.TrimPrefix(field+"."+name, ".")+" is missing")
			}
		case "additionalProperties":
			for _, name := range namesIn(element.Value()) {
				found = append(found, strings.TrimPrefix(field+"."+name, ".")+" is not allowed")
			}
		case "details", "schemaRulesNotSatisfied", "propertiesNotSatisfied", "clausesNotSatisfied":
			if one, ok := element.Value().DocumentOK(); ok {
				found = append(found, turnedDown(one, field)...)
			} else if many, ok := element.Value().ArrayOK(); ok {
				values, _ := many.Values()
				for _, value := range values {
					if one, ok := value.DocumentOK(); ok {
						found = append(found, turnedDown(one, field)...)
					}
				}
			}
		}
	}
	return found
}

// namesIn reads a list of field names.
func namesIn(list bson.RawValue) []string {
	many, ok := list.ArrayOK()
	if !ok {
		return nil
	}
	values, _ := many.Values()
	var names []string
	for _, value := range values {
		if name, ok := value.StringValueOK(); ok {
			names = append(names, name)
		}
	}
	return names
}
