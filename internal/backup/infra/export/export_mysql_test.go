package export

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"
)

var whereRE = regexp.MustCompile(`>= '([^']+)' AND ` + "`?" + `\w+` + "`?" + ` < '([^']+)'`)

func parseWhereBounds(t *testing.T, where string) (time.Time, time.Time) {
	t.Helper()

	m := whereRE.FindStringSubmatch(where)
	if m == nil {
		t.Fatalf("condition %q does not look like a time range", where)
	}
	start, err := time.Parse("2006-01-02 15:04:05", m[1])
	if err != nil {
		t.Fatalf("start %q does not parse: %v", m[1], err)
	}
	end, err := time.Parse("2006-01-02 15:04:05", m[2])
	if err != nil {
		t.Fatalf("end %q does not parse: %v", m[2], err)
	}
	return start, end
}

func dailyQuery(start, end interface{}) map[string]interface{} {
	q := map[string]interface{}{"type": "daily"}
	if start != nil {
		q["startOffset"] = start
	}
	if end != nil {
		q["endOffset"] = end
	}
	return q
}

func mustClause(t *testing.T, query map[string]interface{}) string {
	t.Helper()

	where, err := newExecutor().convertTimeRangeQueryForMySQL(query)
	if err != nil {
		t.Fatalf("convertTimeRangeQueryForMySQL(%v): %v", query, err)
	}
	return where
}

func TestConvertTimeRangeQueryForMySQLDailyRange(t *testing.T) {
	where := mustClause(t, map[string]interface{}{"created_at": dailyQuery(float64(-1), float64(0))})

	start, end := parseWhereBounds(t, where)

	// Both bounds are JST midnight expressed in UTC, i.e. 15:00 the day before.
	for name, ts := range map[string]time.Time{"start": start, "end": end} {
		if ts.Hour() != 15 || ts.Minute() != 0 || ts.Second() != 0 {
			t.Errorf("%s = %v, want 15:00:00 (JST midnight in UTC)", name, ts)
		}
	}
	// endOffset is exclusive here, so -1..0 covers exactly one day.
	if got := end.Sub(start); got != 24*time.Hour {
		t.Errorf("range spans %v, want 24h", got)
	}
}

// Table selection added one to endOffset and truncated against UTC rather than
// JST — forty-eight hours, aligned to the wrong day for the nine hours each
// day when the UTC and JST dates differ, which is when the backup cron usually
// runs.
func TestTheRowWindowAndTheTableWindowAgree(t *testing.T) {
	query := map[string]interface{}{"created_at": dailyQuery(float64(-1), float64(0))}

	rowStart, rowEnd := parseWhereBounds(t, mustClause(t, query))

	tableWindow := newExecutor().extractTimeRange(query)
	if tableWindow == nil {
		t.Fatal("extractTimeRange returned nil")
	}

	if !rowStart.Equal(tableWindow.Start.UTC()) || !rowEnd.Equal(tableWindow.End.UTC()) {
		t.Errorf("rows are filtered on %v..%v but tables are selected on %v..%v",
			rowStart, rowEnd, tableWindow.Start.UTC(), tableWindow.End.UTC())
	}
	if got := rowEnd.Sub(rowStart); got != 24*time.Hour {
		t.Errorf("the window spans %v, want 24h", got)
	}
}

// TestAnEmptyWindowIsRefused covers the intuitive spelling of "just today".
// endOffset is exclusive, so 0..0 produced `col >= X AND col < X`, which no row
// can satisfy: the export succeeded, wrote an empty file, and reported a
// successful backup.
func TestAnEmptyWindowIsRefused(t *testing.T) {
	_, err := newExecutor().convertTimeRangeQueryForMySQL(
		map[string]interface{}{"created_at": dailyQuery(float64(0), float64(0))})

	if err == nil {
		t.Error("convertTimeRangeQueryForMySQL accepted a window no row can fall in")
	}
}

// Anything other than a JSON number used to fall back to the default -1..0
// with no error and no log line, so a task asking for the last week quietly
// backed up yesterday.
func TestOffsetsNeedNotBeJSONNumbers(t *testing.T) {
	fromNumbers := mustClause(t, map[string]interface{}{
		"created_at": dailyQuery(float64(-7), float64(0))})
	fromStrings := mustClause(t, map[string]interface{}{
		"created_at": dailyQuery("-7", "0")})

	if fromNumbers != fromStrings {
		t.Errorf("quoted offsets produced %q, want the same as %q", fromStrings, fromNumbers)
	}
	start, end := parseWhereBounds(t, fromStrings)
	if got := end.Sub(start); got != 7*24*time.Hour {
		t.Errorf("the window spans %v, want 168h", got)
	}
}

func TestConvertTimeRangeQueryForMySQLEqualityConditions(t *testing.T) {
	tests := []struct {
		name  string
		query map[string]interface{}
		want  string
	}{
		{"string", map[string]interface{}{"status": "active"}, "`status` = 'active'"},
		{"float", map[string]interface{}{"score": float64(1.5)}, "`score` = 1.5"},
		{"int", map[string]interface{}{"count": 3}, "`count` = 3"},
		{"bool", map[string]interface{}{"active": true}, "`active` = true"},
		{"quote is doubled", map[string]interface{}{"name": "O'Brien"}, "`name` = 'O''Brien'"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mustClause(t, tt.query); got != tt.want {
				t.Errorf("convertTimeRangeQueryForMySQL = %q, want %q", got, tt.want)
			}
		})
	}
}

// An unrecognised condition used to be logged and dropped, which leaves the
// WHERE clause empty — so the archive was far larger than intended, held rows
// it was not meant to, and the job still reported success.
func TestAConditionThatCannotBeRenderedIsAnError(t *testing.T) {
	tests := []struct {
		name  string
		query map[string]interface{}
	}{
		{"non-daily range", map[string]interface{}{"created_at": map[string]interface{}{"type": "weekly"}}},
		{"capitalised daily", map[string]interface{}{"created_at": map[string]interface{}{"type": "Daily"}}},
		{"nil value", map[string]interface{}{"deleted_at": nil}},
		{"nested object", map[string]interface{}{"meta": map[string]interface{}{"a": 1}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := newExecutor().convertTimeRangeQueryForMySQL(tt.query); err == nil {
				t.Errorf("convertTimeRangeQueryForMySQL = %q, want a refusal", got)
			}
		})
	}
}

// Column names were pasted into the SQL with no escaping and no validation,
// and values were escaped only by doubling the single quote — which MySQL's
// default backslash handling defeats.
func TestTheClauseCannotBeUsedToInjectSQL(t *testing.T) {
	t.Run("a column name that is not one is refused", func(t *testing.T) {
		for _, name := range []string{"1=1 OR id", "id`", "id; DROP TABLE orders", "", "id name"} {
			if got, err := newExecutor().convertTimeRangeQueryForMySQL(
				map[string]interface{}{name: "x"}); err == nil {
				t.Errorf("the column name %q was accepted: %q", name, got)
			}
		}
	})

	t.Run("a backslash cannot escape the closing quote", func(t *testing.T) {
		got := mustClause(t, map[string]interface{}{"name": `back\slash`})

		if strings.Contains(got, `back\slash'`) {
			t.Errorf("clause = %q; the backslash still reaches the statement intact", got)
		}
		if !strings.Contains(got, `back\\slash`) {
			t.Errorf("clause = %q, want the backslash doubled", got)
		}
	})

	t.Run("a value ending in a backslash cannot open the statement", func(t *testing.T) {
		got := mustClause(t, map[string]interface{}{"name": `x\`})

		// Unescaped this would read as ... = 'x\' AND ..., with the closing
		// quote consumed and the rest of the clause inside the literal.
		if !strings.HasSuffix(got, `= 'x\\'`) {
			t.Errorf("clause = %q, want the trailing backslash doubled", got)
		}
	})
}

func TestBuildMySQLSelectQuery(t *testing.T) {
	base := func() ExecutorBackupConfig {
		var c ExecutorBackupConfig
		c.Database.Fields = map[string][]string{}
		c.Query = map[string]map[string]interface{}{}
		return c
	}

	mustQuery := func(t *testing.T, table string, c ExecutorBackupConfig) string {
		t.Helper()
		q, err := newExecutor().buildMySQLSelectQuery(table, c)
		if err != nil {
			t.Fatalf("buildMySQLSelectQuery: %v", err)
		}
		return q
	}

	t.Run("all columns by default", func(t *testing.T) {
		got := mustQuery(t, "orders", base())
		if want := "SELECT * FROM orders"; got != want {
			t.Errorf("query = %q, want %q", got, want)
		}
	})

	t.Run("explicit field list", func(t *testing.T) {
		c := base()
		c.Database.Fields["orders"] = []string{"id", "created_at"}
		got := mustQuery(t, "orders", c)
		if want := "SELECT id, created_at FROM orders"; got != want {
			t.Errorf("query = %q, want %q", got, want)
		}
	})

	t.Run("the all sentinel means every column", func(t *testing.T) {
		c := base()
		c.Database.Fields["orders"] = []string{"all"}
		got := mustQuery(t, "orders", c)
		if want := "SELECT * FROM orders"; got != want {
			t.Errorf("query = %q, want %q", got, want)
		}
	})

	t.Run("query conditions become a WHERE clause", func(t *testing.T) {
		c := base()
		c.Query["orders"] = map[string]interface{}{"status": "active"}
		got := mustQuery(t, "orders", c)
		if want := "SELECT * FROM orders WHERE `status` = 'active'"; got != want {
			t.Errorf("query = %q, want %q", got, want)
		}
	})

	t.Run("a condition that cannot be rendered stops the export", func(t *testing.T) {
		// Dropping it would turn a filtered export into a full-table one, which
		// is a much larger archive holding rows the job was not asked for.
		c := base()
		c.Query["orders"] = map[string]interface{}{"created_at": map[string]interface{}{"type": "weekly"}}
		if got, err := newExecutor().buildMySQLSelectQuery("orders", c); err == nil {
			t.Errorf("query = %q, want a refusal", got)
		}
	})
}

func TestParseMySQLConnectionURL(t *testing.T) {
	tests := []struct {
		name       string
		url        string
		host, port string
	}{
		{"host and port", "db.example.com:3307", "db.example.com", "3307"},
		{"host only", "db.example.com", "db.example.com", "3306"},
		{"empty falls back to defaults", "", "localhost", "3306"},
		{"empty port keeps the default", "db.example.com:", "db.example.com", "3306"},
		// The field is labelled a connection URL in the interface, so this is what
		// an operator fills in.
		{"a URL", "mysql://u:p@db.example.com:3307/orders", "db.example.com", "3307"},
		{"a go-sql-driver DSN", "root:secret@tcp(db:3306)/orders", "db", "3306"},
		{"credentials and no port", "root:secret@db.example.com", "db.example.com", "3306"},
		{"a scheme and no credentials", "mysql://db.example.com:3307", "db.example.com", "3307"},
		// The host is on the command line and in the log.
		{"an @ in the password", "mysql://u:hun@ter2@db:3307/orders", "db", "3307"},
		{"a slash and an @ in it", "u:hun/te@r2@tcp(db:3307)/orders", "db", "3307"},
		{"an @ and then a slash in it", "u:hun@te: r/%w&2@db:3307/orders?tls=true", "db", "3307"},
		{"a number and a slash in it", "u:12/ter2@db:3307", "db", "3307"},
		{"options without a path", "db:3307?password=hunter2", "db", "3307"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			host, port, err := parseMySQLConnectionURL(tt.url)
			if err != nil || host != tt.host || port != tt.port {
				t.Errorf("parseMySQLConnectionURL(%q) = %q/%q (%v), want %q/%q",
					tt.url, host, port, err, tt.host, tt.port)
			}
		})
	}
}

// In each of these a part of a password could be taken for the host or the port.
func TestAMySQLAddressThatCannotBeReadDoesNotReachTheCommandLine(t *testing.T) {
	for _, address := range []string{
		"mysql://u:hun@ter2/a?b=c@db:3307/orders", "u:hun@ter2?b=c@db:3307", "db:3307/orders?password=hun@ter2",
		"u:pw@db:3307/orders?password=hun@ter2", "u:pw@tcp(db:3307)/orders?password=hun@ter2", "u:hunter2",
		"db:3307/a/orders?password=hun@ter2", "u:pw@unix(/tmp/my.sock)/orders?password=hun@ter2",
		"[::1]:3307/orders?password=hun@ter2", "u:123)hunter2",
	} {
		t.Run(address, func(t *testing.T) {
			binDir := stubPATH(t)
			for _, name := range []string{"mysqldump", "mysql", "python3"} {
				stubBin(t, binDir, name, "echo a", 0)
			}
			e := newExecutor()
			for name, run := range map[string]func(cfg ExecutorBackupConfig) error{
				"one table": func(cfg ExecutorBackupConfig) error {
					return e.executeExternalMySQLBackupSimple(context.Background(), address, "app", "orders", t.TempDir(), cfg)
				},
				"several": func(cfg ExecutorBackupConfig) error {
					return e.exportMySQLMergedTables(context.Background(), address, "app", []string{"orders", "users"}, t.TempDir(), cfg)
				},
				"a pattern": func(cfg ExecutorBackupConfig) error {
					cfg.Database.URL = address
					_, err := e.getMySQLTables(context.Background(), &cfg, "orders.*")
					return err
				},
			} {
				for _, format := range []string{"sql", "csv"} {
					err := run(mysqlBackupConfig(format, "", "gs://bucket/path"))
					if err == nil || !strings.HasSuffix(err.Error(), "it has to be host:port") {
						t.Errorf("%s as %s: err = %v, want one that says what the address has to be", name, format, err)
					}
				}
			}
			stubWasNotInvoked(t, binDir, "mysqldump")
			stubWasNotInvoked(t, binDir, "mysql")
		})
	}
}

func TestBuildMySQLConnectionString(t *testing.T) {
	host, port, user, pass, err := buildMySQLConnectionString("db.example.com:3307", "root", "secret")

	if err != nil || host != "db.example.com" || port != "3307" {
		t.Errorf("host/port = %q/%q (%v)", host, port, err)
	}
	// Credentials are passed through, not parsed out of the URL.
	if user != "root" || pass != "secret" {
		t.Errorf("credentials = %q/%q, want root/secret", user, pass)
	}
}

func TestIsCompressionDisabled(t *testing.T) {
	for _, in := range []string{"none", "NONE", "None", "  none  "} {
		if !isCompressionDisabled(in) {
			t.Errorf("isCompressionDisabled(%q) = false, want true", in)
		}
	}
	for _, in := range []string{"", "gzip", "zip", "no", "none.", "nonetheless"} {
		if isCompressionDisabled(in) {
			t.Errorf("isCompressionDisabled(%q) = true, want false", in)
		}
	}
}

func TestMaskMySQLPassword(t *testing.T) {
	// The masker has to match the argument form the callers actually build,
	// which is "-p" concatenated with the password.
	got := newExecutor().maskMySQLPassword([]string{
		"mysqldump", "-h", "db", "-P", "3306", "-u", "root", "-psecret", "orders",
	})

	if strings.Contains(got, "secret") {
		t.Errorf("masked command still contains the password: %q", got)
	}
	if !strings.Contains(got, "-p***") {
		t.Errorf("masked command = %q, want it to contain -p***", got)
	}
	// Non-password arguments survive untouched, including the uppercase port flag.
	for _, want := range []string{"mysqldump", "-h db", "-P 3306", "-u root", "orders"} {
		if !strings.Contains(got, want) {
			t.Errorf("masked command = %q, want it to contain %q", got, want)
		}
	}
}

func TestMaskMySQLPasswordLeavesInputUnchanged(t *testing.T) {
	args := []string{"mysqldump", "-psecret"}

	newExecutor().maskMySQLPassword(args)

	if args[1] != "-psecret" {
		t.Errorf("the input slice was mutated: %v", args)
	}
}
