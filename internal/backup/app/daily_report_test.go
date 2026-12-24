package app

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/backup/domain"
	"github.com/retail-ai-inc/sync/internal/backup/infra"
	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/slack"
)

func tokyo(clock string) time.Time {
	at, err := time.ParseInLocation("2006-01-02 15:04", clock, japan)
	if err != nil {
		panic(err)
	}
	return at
}

func inTokyo(t *testing.T) {
	t.Helper()
	previous := time.Local
	time.Local = japan
	t.Cleanup(func() { time.Local = previous })
}

// ran stores a run that took a minute. A run without a status never ended.
func ran(t *testing.T, id int64, start, status, message string, tables ...domain.TableRows) {
	t.Helper()
	run := domain.RunRecord{BackupID: int(id), StartedAt: tokyo(start), Status: domain.RunRunning}
	record, err := infra.StartRunRecord(run)
	if err != nil {
		t.Fatal(err)
	}
	if status == "" {
		return
	}
	run.FinishedAt, run.Status, run.Message = run.StartedAt.Add(time.Minute), status, message
	run.Files, run.Bytes, run.Tables = 1, 2048, tables
	if err := infra.FinishRunRecord(record, run); err != nil {
		t.Fatal(err)
	}
}

func reportAt(t *testing.T, at string) (string, slack.SlackAlertType) {
	t.Helper()
	title, text, alert, err := backupReport(tokyo(at))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(title + "\n" + text), alert
}

func TestTheReportCoversTheWholeNight(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	good := insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)
	bad := insertJob(t, db, 1, `{"name":"users","schedule":"0 2 * * *"}`)
	insertJob(t, db, 1, `{"name":"stock","schedule":"0 3 * * *"}`)
	insertJob(t, db, 0, `{"name":"paused","schedule":"0 3 * * *"}`)
	insertJob(t, db, 1, `{"name":"monthly","schedule":"0 3 1 * *"}`)
	cut := insertJob(t, db, 1, `{"name":"logs","schedule":"0 4 * * *"}`)
	slow := insertJob(t, db, 1, `{"name":"events","schedule":"0 6 * * *"}`)

	ran(t, good, "2026-12-23 01:00", domain.RunFailed, "yesterday's failure")
	ran(t, good, "2026-12-24 01:00", domain.RunCompleted, "",
		domain.TableRows{Table: "orders", Rows: 1234567}, domain.TableRows{Table: "items", Rows: 0})
	ran(t, bad, "2026-12-24 02:00", domain.RunFailed, "mongoexport failed:\n mongodb://root:p@ss@db:27017 refused")
	ran(t, cut, "2026-12-24 04:00", "", "")
	ran(t, slow, "2026-12-24 06:00", "", "")
	ran(t, 99, "2026-12-23 12:00", domain.RunCompleted, "")

	got, alert := reportAt(t, "2026-12-24 07:00")
	want := `⚠️ Backup report · Dec 24
2 of 6 backups completed
❌ *users*: failed, mongodb://***@db:27017 refused
❌ *stock*: did not run
❌ *logs*: did not finish
⏳ *events*: still running
✅ *Backup Task 99 (deleted)*: 2.0 KB, rows not counted
✅ *orders*: 1,234,567 rows, 2.0 KB`
	if got != want {
		t.Errorf("the report is\n%s\n\nwant\n%s", got, want)
	}
	if alert != slack.SlackAlertWarning {
		t.Errorf("the alert is %q", alert)
	}
}

func TestEachTimeOfAJobIsChecked(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	id := insertJob(t, db, 1, `{"name":"orders","schedule":"0 1,2,3 * * *"}`)
	ran(t, id, "2026-12-24 01:00", domain.RunCompleted, "")
	ran(t, id, "2026-12-24 03:00", domain.RunCompleted, "")

	got, _ := reportAt(t, "2026-12-24 07:00")
	if !strings.Contains(got, "\n2 of 3 backups completed\n❌ *orders* 02:00: did not run\n✅ *orders* 01:00: ") {
		t.Errorf("a run missed between two others is not reported:\n%s", got)
	}

	// A change moves the start of what is expected to the time of the change.
	if _, err := db.Exec(`UPDATE backup_tasks SET last_update_time = '2026-12-23 17:30:00'`); err != nil {
		t.Fatal(err)
	}
	if got, alert := reportAt(t, "2026-12-24 07:00"); strings.Contains(got, "id not run") || alert != slack.SlackAlertGood {
		t.Errorf("a time from before the job was changed is reported:\n%s", got)
	}
}

func TestAJobThatRunsAllDayTakesOneLine(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	id := insertJob(t, db, 1, `{"name":"orders","schedule":"0 * * * *"}`)
	for start := tokyo("2026-12-23 07:00"); !start.After(tokyo("2026-12-24 06:00")); start = start.Add(time.Hour) {
		ran(t, id, start.Format("2006-01-02 15:04"), domain.RunCompleted, "", domain.TableRows{Table: "orders", Rows: 5})
	}
	got, alert := reportAt(t, "2026-12-24 07:00")
	if !strings.Contains(got, "24 of 24 backups completed\n✅ *orders*: 24 runs, the last with 5 rows, 2.0 KB") || strings.Count(got, "\n") != 2 {
		t.Errorf("the report is\n%s", got)
	}
	if alert != slack.SlackAlertGood {
		t.Errorf("a run due at the time of the report is taken as missed:\n%s", got)
	}
}

func TestAQuietDay(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	if got, _ := reportAt(t, "2026-12-24 07:00"); got != "" {
		t.Errorf("without a job the report is\n%s", got)
	}
	insertJob(t, db, 1, `{"name":"monthly","schedule":"0 3 1 * *"}`)
	if got, _ := reportAt(t, "2026-12-24 07:00"); !strings.Contains(got, "No backup was due.") {
		t.Errorf("the report is\n%s", got)
	}
}

func TestTheReportIsSentOnceAtItsTime(t *testing.T) {
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)

	var sent []string
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !json.Valid(body) {
			t.Errorf("Slack was sent %s", body)
		}
		sent = append(sent, string(body))
	}))
	defer server.Close()

	log := logrus.New()
	log.SetOutput(io.Discard)
	settings := config.Notifications{BackupReportTime: "07:00", SlackWebhookURL: server.URL}
	// Saved now, so the days below are later ones.
	day := time.Now().In(japan).AddDate(0, 0, 2).Format("2006-01-02 ")
	at := func(clock string) { sendReportWhenDue(context.Background(), tokyo(day+clock), log) }
	save := func(on bool) {
		t.Helper()
		settings.BackupReport = on
		if err := config.SaveNotifications(settings); err != nil {
			t.Fatal(err)
		}
	}

	save(false)
	at("07:00")
	save(true)
	at("06:59")
	at("09:00")
	if len(sent) != 0 {
		t.Fatalf("sent while off, early or two hours late: %q", sent)
	}
	at("07:01")
	at("07:02")
	if len(sent) != 1 || !strings.Contains(sent[0], "Backup report") {
		t.Errorf("sent %d reports, want one: %q", len(sent), sent)
	}
}

func TestARunIsRecordedInTheHistory(t *testing.T) {
	db := useTempJobDB(t)
	id := insertJob(t, db, 1, `{"name":"broken","sourceType":"none","database":{"tables":["a"]}}`)
	execute("history", int(id))

	runs, err := infra.RunsStartedSince(time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].BackupID != int(id) || runs[0].Status != domain.RunFailed ||
		runs[0].Message == "" || runs[0].FinishedAt.IsZero() {
		t.Errorf("the history holds %+v", runs)
	}
}

// The minute of the report itself fell between two reports.
func TestARunDueAtTheTimeOfTheReportIsInTheNextOne(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 7 * * *"}`)
	if got, _ := reportAt(t, "2026-12-24 07:00"); !strings.Contains(got, "0 of 1 backups completed\n❌ *orders*: did not run") {
		t.Errorf("the report is\n%s", got)
	}
}

func TestARunAfterTheReportDoesNotHideAMissedOne(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	id := insertJob(t, db, 1, `{"name":"orders","schedule":"0 3 * * *"}`)
	ran(t, id, "2026-12-24 07:10", domain.RunCompleted, "")
	if got, _ := reportAt(t, "2026-12-24 07:00"); !strings.Contains(got, "❌ *orders*: did not run") {
		t.Errorf("the report is\n%s", got)
	}
}

func TestAJobThatCannotRunIsReported(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":`)
	insertJob(t, db, 1, `{"name":"never","schedule":"0 0 30 2 *"}`)
	insertJob(t, db, 1, `{"name":"by hand"}`)
	insertJob(t, db, 0, `{"name":"paused","schedule":"nonsense"}`)
	got, alert := reportAt(t, "2026-12-24 07:00")
	if strings.Count(got, "cannot run") != 2 || !strings.Contains(got, "❌ *never*: cannot run") || alert != slack.SlackAlertWarning {
		t.Errorf("the report is\n%s", got)
	}
}

func TestAJobThatMissedSeveralTimesNamesThem(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 2,3 * * *"}`)
	if got, _ := reportAt(t, "2026-12-24 07:00"); !strings.HasSuffix(got, "\n0 of 2 backups completed\n❌ *orders* 02:00, 03:00: did not run") {
		t.Errorf("the report is\n%s", got)
	}
}

func TestTheReasonOfAFailureIsItsCause(t *testing.T) {
	for message, want := range map[string]string{
		"": "",
		`failed to connect to MySQL: lookup "crm-db": no such host`:                                                    "no such host",
		"mysqldump failed: exit status 2: Access denied for user 'a'@'b' (using password: YES) when trying to connect": "Access denied for user 'a'@'b' (using password: YES) when trying to connect",
		"mongoexport failed: exit status 1":                                                                            "mongoexport failed: exit status 1",
		"zip failed: exit status 9, output: ":                                                                          "zip failed: exit status 9, output:",
		"dial: mysql://root:secret@db:3306 unreachable":                                                                "mysql://***@db:3306 unreachable",
		"upload failed: " + strings.Repeat("x", 300):                                                                   strings.Repeat("x", 200) + "…",
	} {
		if got := reason(message); got != want {
			t.Errorf("reason(%q) = %q, want %q", message, got, want)
		}
	}
}

func TestAReportThatCouldNotBeSentIsTriedAgain(t *testing.T) {
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)
	status, posted := http.StatusInternalServerError, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		posted++
		w.WriteHeader(status)
	}))
	defer server.Close()
	log := logrus.New()
	log.SetOutput(io.Discard)
	if err := config.SaveNotifications(config.Notifications{
		BackupReport: true, BackupReportTime: "07:00", SlackWebhookURL: server.URL,
	}); err != nil {
		t.Fatal(err)
	}
	at := tokyo(time.Now().In(japan).AddDate(0, 0, 2).Format("2006-01-02 ") + "07:01")

	stopping, stop := context.WithCancel(context.Background())
	stop()
	sendReportWhenDue(stopping, at, log)
	sendReportWhenDue(context.Background(), at, log)
	status = http.StatusOK
	sendReportWhenDue(context.Background(), at, log)
	sendReportWhenDue(context.Background(), at, log)
	if posted != 2 {
		t.Errorf("posted %d times, want the refused one and one more", posted)
	}
}
