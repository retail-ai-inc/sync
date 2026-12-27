package export

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
)

// The conditions of a job can hold an e-mail address or a customer's number. The
// log names the field, and shows the dates and the numbers.
func TestTheLogDoesNotHoldTheTextsAJobFiltersBy(t *testing.T) {
	const statement = "SELECT * FROM `orders` WHERE `mail` = 'it''s@example.com' AND `n` = 41"
	const refused = "': Unknown column 'nosuch' in 'where clause' (n = 41)"
	conditions := map[string]interface{}{
		"mail": "it's@example.com", "code": "0901<2", "quoted": `"in quotes"`, "short": "a", "n": float64(41),
		"since": "2026-12-24", "at": map[string]interface{}{"type": "daily", "startOffset": float64(-1), "endOffset": float64(0)},
	}
	nested := map[string]interface{}{
		"mail": map[string]interface{}{"$in": []interface{}{"it's@example.com", "other@example.com"}},
		"code": map[string]interface{}{"$gte": "0901<2"}, "n": float64(41),
		"at": conditions["at"], "since": map[string]interface{}{"$date": "2026-12-24T00:00:00.000Z"},
	}

	for _, tt := range []struct {
		name, tool, says string
		exit             int
		conditions       map[string]interface{}
	}{
		{"nothing found", "mysql", "", 0, conditions},
		{"nothing found", "mongoexport", "", 0, nested},
		{"nothing found", "mongoexport", "", 0, conditions},
		{"found", "mysqldump", "", 0, conditions},
		// What the clients say of a column that is not there.
		{"refused", "mysqldump", "mysqldump: Couldn't execute '" + statement + refused, 1, conditions},
		{"refused, a text at the end", "mysqldump", "mysqldump: Couldn't execute 'SELECT 1 FROM `orders` WHERE `mail` = 'it''s@example.com'" + refused, 1, conditions},
		{"refused, a date at the end", "mysqldump", "mysqldump: Couldn't execute 'SELECT 1 FROM `orders` WHERE `since` = '2026-12-24'" + refused, 1, conditions},
		{"refused", "mysql", "--------------\n" + statement + "\n--------------\n" + refused, 1, conditions},
		// And of a statement that they cannot read, or a date.
		{"cut short", "mysql", "near 'order WHERE `n` = 41 AND `mail` = 'it''s@exam' at line 1", 1, conditions},
		{"not a date", "mysql", "Incorrect DATETIME value: 'it's@example.com', n = 41", 1, conditions},
		{"not a date, and cut short", "mysql", "Incorrect DATETIME value: 'other@exam' at row 41", 1, conditions},
		{"MongoDB refuses", "mongoexport", "cannot compare to \"0901<2\" 41", 1, nested},
	} {
		t.Run(tt.tool+", "+tt.name, func(t *testing.T) {
			binDir := stubPATH(t)
			body := "cat >&2 <<'END'\n" + tt.says + "\nEND"
			if tt.says == "" {
				body = "echo heading"
			}
			if tt.tool == "mongoexport" && tt.exit == 0 {
				body = mongoexportStubBody
			}
			stubBin(t, binDir, tt.tool, body, tt.exit)
			linkRealBinary(t, binDir, "python3")

			var logged bytes.Buffer
			previous := logrus.StandardLogger().Out
			logrus.SetOutput(&logged)
			t.Cleanup(func() { logrus.SetOutput(previous) })

			cfg := mysqlBackupConfig("", "", "")
			cfg.Query = map[string]map[string]interface{}{"orders": tt.conditions}
			e := newExecutor()
			e.credentials = newMasker(cfg)
			out := filepath.Join(t.TempDir(), "orders.json")
			var err error
			said := passedOn(t, func() {
				switch tt.tool {
				case "mysqldump":
					err = e.executeExternalMySQLDump(context.Background(), "tokyo", "3306", "svc", "hunter2", "app", "orders", out, cfg)
				case "mysql":
					err = e.executeExternalMySQLCSV(context.Background(), "tokyo", "3306", "svc", "hunter2", "app", "orders", out, cfg)
				default:
					err = e.executeExternalMongoExportWithOptions(context.Background(), "mongodb://tokyo:27017/app", "app", "orders", out, cfg)
				}
			})
			if tt.tool == "mongoexport" && err != nil {
				said = err.Error()
			}
			all := logged.String() + said
			if (err != nil) != (tt.exit != 0) {
				t.Fatalf("the export ended with %v", err)
			}
			if err != nil {
				all += err.Error()
			}
			for _, text := range []string{"s@exam", "other@", "0901", "in quotes", "'a'", `"a"`} {
				if strings.Contains(strings.ReplaceAll(all, `\"`, `"`), text) {
					t.Errorf("the log holds %q: %s", text, all)
				}
			}
			for _, want := range []string{"mail", "code", "41", "2026-12-24", "tokyo"} {
				if !strings.Contains(logged.String(), want) {
					t.Errorf("the log does not say %q: %s", want, logged.String())
				}
			}
			if tt.says != "" && !strings.Contains(said, "41") ||
				strings.HasPrefix(tt.name, "refused") && !strings.Contains(said, refused) ||
				strings.HasSuffix(tt.name, "a date at the end") && !strings.Contains(said, "2026-12-24") {
				t.Errorf("the reason is gone: %s", said)
			}
			if tt.name == "nothing found" && !strings.Contains(logged.String(), "produced 0 records") {
				t.Errorf("no warning of an empty export: %s", logged.String())
			}

			// The command itself gets the conditions as they are.
			if args := strings.Join(stubArgs(t, binDir, tt.tool), " "); strings.Contains(args, "***") || !strings.Contains(args, "@example.com") {
				t.Errorf("the command was given %s", args)
			}
		})
	}
}

// A condition that looks like a range of days, and the kind of one that is not
// known, are texts of the job as well.
func TestTextsInAnUnusualPlaceAreMasked(t *testing.T) {
	cfg := mongoBackupConfig("")
	cfg.Query = map[string]map[string]interface{}{"orders": {
		"$and": []interface{}{map[string]interface{}{"type": "daily", "mail": "other@example.com"}},
		"mail": map[string]interface{}{"type": "someone@example.com"},
	}}
	e := newExecutor()
	e.credentials = newMasker(cfg)
	if got := e.Masked(`{"$and":[{"mail":"other@example.com"}]}`); got != `{"$and":[{"mail":"***"}]}` {
		t.Errorf("masked as %s", got)
	}
	_, err := e.convertTimeRangeQueryForMySQL(map[string]interface{}{"mail": cfg.Query["orders"]["mail"]})
	if err == nil || strings.Contains(err.Error(), "someone") || !strings.Contains(err.Error(), "mail") {
		t.Errorf("the refusal is %v", err)
	}
}
