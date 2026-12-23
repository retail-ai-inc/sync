package dsn

import (
	"strings"
	"testing"
)

func TestConnectionCredentialsAreRedacted(t *testing.T) {
	for _, raw := range []string{
		"mysql://user:private-secret@host:3306/db",
		"mongodb://user:private-secret@host/db",
		"postgres://user:private-secret@host/db",
		"user:private-secret@tcp(host:3306)/db",
		"user:private-secret@invalid%host",
		"postgres://host/db?password=private-secret",
		"mongodb://host/db?access_token=private-secret",
		"host=host password=private-secret",
	} {
		redacted := RedactURL(raw)
		if strings.Contains(redacted, "private-secret") {
			t.Errorf("credential leaked: %s", redacted)
		}
	}
	if got := RedactURL("host:3306"); got != "host:3306" {
		t.Fatal("ordinary address changed")
	}
}

func TestEditingRedactedConnectionURLsKeepsCredentials(t *testing.T) {
	for _, tc := range []struct{ stored, edit, want string }{
		{"mysql://u:secret@old/db", "mysql://u:********@new/db", "mysql://u:secret@new/db"},
		{"postgres://u@old/db?password=secret", "postgres://u@new/db?password=%2A%2A%2A%2A%2A%2A%2A%2A", "postgres://u@new/db?password=secret"},
		{"u:secret@tcp(old:3306)/db", "u:********@tcp(new:3306)/db", "u:secret@tcp(new:3306)/db"},
		{"mysql://u:secret@old/db", "mysql://u:replacement@new/db", "mysql://u:replacement@new/db"},
	} {
		if got := RestoreRedactedURL(tc.edit, tc.stored); got != tc.want {
			t.Errorf("edited URL = %q, want %q", got, tc.want)
		}
	}
}
