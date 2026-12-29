package export

import (
	"encoding/json"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/retail-ai-inc/sync/internal/platform/timex"
)

// masker takes the credentials out of a text on its way to the log, and the texts
// a job filters by, such as an e-mail address. A command that fails can repeat
// all it was given: the address, password and all, and the whole statement.
type masker struct{ replacer *strings.Replacer }

func newMasker(config ExecutorBackupConfig) masker {
	// What to look for, and what stands there instead.
	forms := map[string]string{}
	for _, value := range []string{passwordIn(config.Database.URL),
		config.Database.Password, config.Destination.ServiceAccount} {
		if value == "" {
			continue
		}
		plain := value
		if decoded, err := url.PathUnescape(value); err == nil {
			plain = decoded
		}
		// As it is, as an address holds it, and as a quoted error does.
		for _, form := range []string{value, plain} {
			forms[form] = "***"
			forms[url.QueryEscape(form)] = "***"
			// What buildMongoDBConnectionString makes of it.
			forms[strings.ReplaceAll(url.QueryEscape(form), "+", "%20")] = "***"
			forms[url.PathEscape(form)] = "***"
			forms[strings.TrimPrefix(url.UserPassword("", form).String(), ":")] = "***"
			quoted := strconv.Quote(form)
			forms[quoted[1:len(quoted)-1]] = "***"
		}
	}
	delete(forms, "")
	for _, conditions := range config.Query {
		for _, part := range []map[string]interface{}{conditions, cleanQueryStringValues(conditions)} {
			for _, value := range part {
				for _, text := range textsIn(value) {
					// Only in its quotes, or a short one would be taken out of other words.
					// A server repeats the text itself, and not what stood for it.
					forms["'"+escapeMySQLString(text)+"'"] = "'***'"
					forms["'"+text+"'"] = "'***'"
					forms[strconv.Quote(text)] = `"***"`
					if quoted, err := json.Marshal(text); err == nil {
						forms[string(quoted)] = `"***"`
					}
				}
			}
		}
	}

	// The longest first, so that no form is cut short by one it contains.
	ordered := make([]string, 0, len(forms))
	for form := range forms {
		ordered = append(ordered, form)
	}
	sort.Slice(ordered, func(i, j int) bool { return len(ordered[i]) > len(ordered[j]) })

	var pairs []string
	for _, form := range ordered {
		pairs = append(pairs, form, forms[form])
	}
	return masker{strings.NewReplacer(pairs...)}
}

// textsIn are the texts of a condition. A number or a date is not one, whoever
// looks for the reason of an empty backup needs the dates.
func textsIn(value interface{}) []string {
	var texts []string
	switch v := value.(type) {
	case string:
		if v != "" && !timex.IsDate(v) {
			texts = append(texts, v)
		}
	case []interface{}:
		for _, one := range v {
			texts = append(texts, textsIn(one)...)
		}
	case map[string]interface{}:
		for _, one := range v {
			texts = append(texts, textsIn(one)...)
		}
	}
	return texts
}

// mask takes out the job's own credentials, once a job has been read, and then
// what stands where a password or a token does. A command says more than it was
// given: the token it fetched, or the settings it found by itself.
func (m masker) mask(text string) string {
	if m.replacer != nil {
		text = m.replacer.Replace(text)
	}
	var masked strings.Builder
	for text != "" {
		line := upTo(text, "\r\n")
		maskLine(&masked, equalsText.ReplaceAllStringFunc(line, func(found string) string {
			from := strings.Index(found, "'")
			if timex.IsDate(strings.Trim(found[from:], "'")) {
				return found
			}
			return found[:from] + "'***'"
		}))
		if text = text[len(line):]; text != "" {
			masked.WriteByte(text[0])
			text = text[1:]
		}
	}
	return masked.String()
}

func maskLine(masked *strings.Builder, line string) {
	host := lastHost(line)
	rest := line
	for {
		at := announced.FindStringSubmatchIndex(rest)
		if at == nil {
			masked.WriteString(rest)
			return
		}
		masked.WriteString(rest[:at[1]])
		rest = rest[at[1]:]

		kind := inAddress
		for at[2*kind] < 0 {
			kind++
		}
		secret := 0
		if kind != inAddress {
			secret = secretLength(kind, rest)
		} else if !strings.HasPrefix(rest, "***@") {
			// Up to the last host of the line. When there is one further on, an address
			// without a password loses all that is between them, which is better than to
			// take a password that begins with digits for a port.
			secret = host - (len(line) - len(rest))
		}
		if secret > 0 {
			masked.WriteString("***")
			rest = rest[secret:]
		}
	}
}

// lastHost is where the last @ stands that can have an address's host after it,
// or -1. In MySQL's 'user'@'host' a quotation mark follows.
func lastHost(line string) int {
	for i := len(line) - 1; i >= 0; i-- {
		if line[i] == '@' && !strings.HasPrefix(line[i+1:], "'") {
			return i
		}
	}
	return -1
}

// The groups of announced, by where the secret after them stands.
const (
	inAddress = iota + 1
	inQuery
	inLine
	inWord
)

const (
	named = `(?:password|passwd|passphrase|pwd|secret|(?:api|access|private)[_-]?key)`
	is    = `[\\"']*[ \t]*[=:][ \t]*`
)

var (
	// announced finds what stands before a secret.
	announced = regexp.MustCompile(`(?im)(://[^\s/:@]*:)` +
		`|([?&][\w.%-]*(?:` + named + `|token)=)` +
		`|((?:` + named + `|authorization)` + is + `|--password[ \t]+)` +
		`|(token` + is + `(?:bearer[ \t]+)?|\bbearer[ \t]+(?:tokens?(?:[ \t=:]+|$))?)`)

	// equalsText is a text in the WHERE that convertTimeRangeQueryForMySQL writes, or
	// one that MySQL cannot make a date or a number of. MySQL repeats only the first
	// 80 or 128 characters, so the text can be cut short, and is then not the one that
	// the job holds. One that is masked already or a date ends at its quote: the next
	// can be the message's own.
	equalsText = regexp.MustCompile("(?:` = |value: )'(?:\\*{3}'|\\d{4}-[0-9T:.Z+ -]*'|(?:[^'\\\\]|\\\\.|'')*'?)")

	// closed is a secret whose end is known: one in quotes that nothing follows
	// directly, or one that has been masked already.
	closed = regexp.MustCompile(`^("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|\*{3})(?:[\s,;:)}\]&]|$)`)
)

// secretLength is how much of what follows an announcement is the secret. Where
// nothing tells, it is the rest of the line: a password can hold spaces, and
// anything else that would seem to end it.
func secretLength(kind int, line string) int {
	if whole := closed.FindStringSubmatchIndex(line); whole != nil {
		return whole[3]
	}
	quoted := strings.TrimLeft(line, `\`)
	switch {
	case strings.HasPrefix(quoted, `"`), strings.HasPrefix(quoted, "'"):
		// In quotes, and where they end does not tell.
		return len(line)
	case kind != inLine:
		return len(upTo(line, " \t&"))
	case strings.HasPrefix(line, "YES)"), strings.HasPrefix(line, "NO)"):
		// "Access denied for user (using password: NO)" is the reason itself.
		return 0
	}
	return len(line)
}

// upTo is a text up to the first of some characters.
func upTo(text, characters string) string {
	if at := strings.IndexAny(text, characters); at >= 0 {
		return text[:at]
	}
	return text
}

// passwordIn reads the password out of an address by hand, because one that does
// not parse is the one a command complains about. It ends at the last @: an
// address with one after its host is not used, see dsn.go.
func passwordIn(address string) string {
	if scheme, rest, found := strings.Cut(address, "://"); found && !strings.Contains(scheme, ":") {
		address = rest
	}
	user, rest, _ := strings.Cut(address, ":")
	at := strings.Index(rest, "@")
	if at < 0 || strings.ContainsAny(user, "/?") {
		return "" // no password: the colon is one further on
	}
	servers := withoutTextOptions(rest[at:])
	return rest[:at] + servers[:strings.LastIndex(servers, "@")]
}

// Masked is a text about this run without the credentials of its job and the texts
// it filters by.
func (e *BackupExecutor) Masked(text string) string { return e.credentials.mask(text) }
