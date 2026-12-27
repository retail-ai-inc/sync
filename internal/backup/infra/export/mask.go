package export

import (
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// masker takes a job's own credentials out of a text on its way to the log. A
// command that fails can repeat the address it was given, password and all.
type masker struct{ replacer *strings.Replacer }

func newMasker(config ExecutorBackupConfig) masker {
	forms := map[string]bool{}
	for _, value := range []string{
		config.Database.Password,
		passwordIn(config.Database.URL),
		config.Destination.ServiceAccount,
	} {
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

	pairs := make([]string, 0, 2*len(ordered))
	for _, form := range ordered {
		pairs = append(pairs, form, "***")
	}
	return masker{strings.NewReplacer(pairs...)}
}

// mask leaves a text as it is before there are credentials to look for.
func (m masker) mask(text string) string {
	if m.replacer == nil {
		return text
	}
	return m.replacer.Replace(text)
}

// passwordIn reads the password out of an address by hand, because one that does
// not parse is the one a command complains about.
func passwordIn(address string) string {
	_, rest, found := strings.Cut(address, "://")
	if !found {
		rest = address
	}
	at := strings.LastIndex(rest, "@")
	if at < 0 {
		return ""
	}
	_, password, _ := strings.Cut(rest[:at], ":")
	return password
}

// Masked is a text about this run without the credentials of its job.
func (e *BackupExecutor) Masked(text string) string { return e.credentials.mask(text) }
