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
	for _, value := range append(passwordsIn(config.Database.URL),
		config.Database.Password, config.Destination.ServiceAccount) {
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
	text = inAddress.ReplaceAllString(text, "${1}***@")
	text = bearer.ReplaceAllString(text, "${1}***")
	return named.ReplaceAllStringFunc(text, func(found string) string {
		name := named.FindStringSubmatch(found)[1]
		switch strings.TrimRight(strings.TrimPrefix(found, name), ").,") {
		case "YES", "NO":
			// "Access denied for user (using password: NO)" is the reason itself.
			return found
		}
		return name + "***"
	})
}

// Each goes on until the next space, wherever the password in it seems to end:
// one that was not escaped can hold any of what would end it.
var (
	inAddress = regexp.MustCompile(`(://[^\s/:@]*:)\S*@`)
	bearer    = regexp.MustCompile(`(?i)(\bbearer\s+)\S{16,}`)
	named     = regexp.MustCompile(`(?i)((?:password|passwd|passphrase|pwd|secret|token|` +
		`(?:api|access|private)[_-]?key)[\\"']*[ \t]*[=:][ \t]*)` +
		`(?:"(?:[^"\\]|\\.)*"|'[^']*'|[^\s&]+)`)
)

// passwordsIn reads what may be the password out of an address by hand, because
// one that does not parse is the one a command complains about. It ends at the
// last @ before the path, or, holding a slash that was not escaped, at the last
// there is.
func passwordsIn(address string) []string {
	_, rest, found := strings.Cut(address, "://")
	if !found {
		rest = address
	}
	user, rest, _ := strings.Cut(rest, ":")
	if strings.ContainsAny(user, "@/?") {
		return nil // no password: the colon is one further on
	}
	beforePath := rest
	if at := strings.IndexAny(rest, "/?"); at >= 0 {
		beforePath = rest[:at]
	}
	var passwords []string
	for _, part := range []string{beforePath, rest} {
		if at := strings.LastIndex(part, "@"); at >= 0 {
			passwords = append(passwords, part[:at])
		}
	}
	return passwords
}

// Masked is a text about this run without the credentials of its job.
func (e *BackupExecutor) Masked(text string) string { return e.credentials.mask(text) }
