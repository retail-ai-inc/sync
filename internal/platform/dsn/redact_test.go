package dsn

import (
	"net/url"
	"strings"
	"testing"
)

func TestURLPasswordPresenceSurvivesRedactionAndHostEdit(t *testing.T) {
	for _, credential := range []string{"user", "user:", "user:secret"} {
		t.Run(credential, func(t *testing.T) {
			original := "mongodb://" + credential + "@h1/db"
			before, err := url.Parse(original)
			if err != nil {
				t.Fatal(err)
			}
			want, present := before.User.Password()
			redacted, err := url.Parse(RedactURL(original))
			if err != nil {
				t.Fatal(err)
			}
			if _, hasPassword := redacted.User.Password(); hasPassword != present {
				t.Fatal("redaction changed password presence")
			}
			redacted.Host = "h2"
			edited, err := url.Parse(RestoreRedactedURL(redacted.String(), original))
			if err != nil {
				t.Fatal(err)
			}
			if got, hasPassword := edited.User.Password(); got != want || hasPassword != present || edited.Host != "h2" {
				t.Fatal("host edit changed credentials")
			}
		})
	}
	// Existing edit forms may still carry the mask invented by older versions.
	if got := RestoreRedactedURL("mongodb://user:********@h2/db", "mongodb://user@h1/db"); got != "mongodb://user@h2/db" {
		t.Fatalf("legacy mask became a password: %s", got)
	}
}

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
