package export

import (
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// masker takes the credentials out of a text on its way to the log. A command
// that fails can repeat the address it was given, password and all.
type masker struct{ replacer *strings.Replacer }

func newMasker(config ExecutorBackupConfig) masker {
	forms := map[string]bool{}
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
			forms[form] = true
			forms[url.QueryEscape(form)] = true
			// What buildMongoDBConnectionString makes of it.
			forms[strings.ReplaceAll(url.QueryEscape(form), "+", "%20")] = true
			forms[url.PathEscape(form)] = true
			forms[strings.TrimPrefix(url.UserPassword("", form).String(), ":")] = true
			quoted := strconv.Quote(form)
			forms[quoted[1:len(quoted)-1]] = true
		}
	}
	delete(forms, "")

	// The longest first, so that no form is cut short by one it contains.
	ordered := make([]string, 0, len(forms))
	for form := range forms {
		ordered = append(ordered, form)
	}
	sort.Slice(ordered, func(i, j int) bool { return len(ordered[i]) > len(ordered[j]) })

	var pairs []string
	for _, form := range ordered {
		pairs = append(pairs, form, "***")
	}
	return masker{strings.NewReplacer(pairs...)}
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
		maskLine(&masked, line)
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

// Masked is a text about this run without the credentials of its job.
func (e *BackupExecutor) Masked(text string) string { return e.credentials.mask(text) }
