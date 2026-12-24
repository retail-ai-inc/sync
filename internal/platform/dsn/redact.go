package dsn

import (
	"net/url"
	"strings"

	mysql "github.com/go-sql-driver/mysql"
)

// RedactURL removes credentials from supported connection URLs and MySQL DSNs.
// Unrecognised strings containing userinfo are hidden entirely.
func RedactURL(raw string) string {
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "********"
		}
		if u.User != nil {
			if _, hasPassword := u.User.Password(); hasPassword {
				u.User = url.UserPassword(u.User.Username(), "********")
			}
		}
		query, err := url.ParseQuery(u.RawQuery)
		if err != nil {
			return "********"
		}
		for key := range query {
			switch strings.ToLower(key) {
			case "password", "passwd", "pwd", "pass", "token", "access_token", "secret":
				query.Set(key, "********")
			}
		}
		u.RawQuery = query.Encode()
		return u.String()
	}
	if !strings.Contains(raw, "@") {
		// A keyword DSN may carry credentials outside URI userinfo.
		lower := strings.ToLower(raw)
		for _, key := range []string{"password=", "passwd=", "token=", "secret="} {
			if strings.Contains(lower, key) {
				return "********"
			}
		}
		return raw
	}
	if c, err := mysql.ParseDSN(raw); err == nil && c.Passwd != "" {
		c.Passwd = "********"
		return c.FormatDSN()
	}
	return "********"
}

// RestoreRedactedURL keeps credential placeholders when other URL parts are edited.
func RestoreRedactedURL(incoming, stored string) string {
	if incoming == RedactURL(stored) {
		return stored
	}
	if strings.Contains(incoming, "://") && strings.Contains(stored, "://") {
		next, err := url.Parse(incoming)
		if err != nil {
			return incoming
		}
		old, err := url.Parse(stored)
		if err != nil {
			return incoming
		}
		if next.User != nil && old.User != nil {
			if password, _ := next.User.Password(); password == "********" {
				if password, ok := old.User.Password(); ok {
					next.User = url.UserPassword(next.User.Username(), password)
				} else {
					// Recover masks emitted by older versions for passwordless URLs.
					next.User = url.User(next.User.Username())
				}
			}
		}
		query, err := url.ParseQuery(next.RawQuery)
		if err != nil {
			return incoming
		}
		previous, err := url.ParseQuery(old.RawQuery)
		if err != nil {
			return incoming
		}
		for key, values := range query {
			if len(values) == 1 && values[0] == "********" && previous.Has(key) {
				query[key] = previous[key]
			}
		}
		next.RawQuery = query.Encode()
		return next.String()
	}
	if next, err := mysql.ParseDSN(incoming); err == nil && next.Passwd == "********" {
		if old, err := mysql.ParseDSN(stored); err == nil {
			next.Passwd = old.Passwd
			return next.FormatDSN()
		}
	}
	return incoming
}
