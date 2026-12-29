package app

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/backup/domain"
	"github.com/retail-ai-inc/sync/internal/backup/infra"
	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/slack"
	"github.com/retail-ai-inc/sync/internal/platform/slack/slacktest"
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
	ran(t, bad, "2026-12-24 02:00", domain.RunFailed, "mongoexport failed:\n mongodb://root:p@ss@db:27017 connection refused")
	ran(t, cut, "2026-12-24 04:00", "", "")
	ran(t, slow, "2026-12-24 06:00", "", "")
	ran(t, 99, "2026-12-23 12:00", domain.RunCompleted, "")

	got, alert := reportAt(t, "2026-12-24 07:00")
	want := `⚠️ Backup report · Dec 24
2 of 6 backups completed
❌ *users*: failed, MongoDB export: the server could not be reached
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
	if got, alert := reportAt(t, "2026-12-24 07:00"); strings.Contains(got, "did not run") || alert != slack.SlackAlertGood {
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
	slacktest.Serve(t, func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !json.Valid(body) {
			t.Errorf("Slack was sent %s", body)
		}
		sent = append(sent, string(body))
	})

	log := logrus.New()
	log.SetOutput(io.Discard)
	settings := config.Notifications{BackupReportTime: "07:00", SlackWebhookURL: slacktest.Webhook}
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
		!summaries[runs[0].Message] || runs[0].FinishedAt.IsZero() {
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
	if strings.Count(got, "cannot run") != 2 || !strings.Contains(got, "❌ *never*: cannot run, its schedule") ||
		!strings.Contains(got, "❌ *Backup Task 1*: cannot run, its configuration") || alert != slack.SlackAlertWarning {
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

func TestAFailureIsSummedUp(t *testing.T) {
	for message, want := range map[string]string{
		"":                  "see the log",
		"something unheard": "see the log",
		`failed to expand table patterns: failed to connect to MySQL: lookup "crm-db": no such host`:                                         "listing the tables: the host was not found",
		"back up task 1: a: external MySQL export failed: mysqldump failed: exit status 2: Access denied for user 'a' (using password: YES)": "MySQL export: access denied",
		"back up task 1: a: external mongoexport failed: mongoexport failed: exit status 1, output: ":                                        "MongoDB export, see the log",
		"back up task 1: a: external GCS upload failed: gsutil upload failed: exit status 1, output: AccessDeniedException: 403":             "upload: access denied",
		"back up task 1: a: the job's MySQL address cannot be used: it has to be host:port":                                                  "the address is not host:port",
		"no table was selected for backup": "no table was selected",
		// The cause of the second table is not that of the first.
		"back up task 1: a: external zip failed: zip failed: exit status 9, output: \nb: external mongoexport failed: connection refused": "compression, see the log",
	} {
		if got := failureSummary(message); got != want {
			t.Errorf("failureSummary(%q) = %q, want %q", message, got, want)
		}
		// The history holds the summary, which the report sums up again.
		if again := failureSummary(want); again != want {
			t.Errorf("failureSummary(%q) = %q", want, again)
		}
	}
}

// The output of a command can hold a secret in any form.
func TestASecretInAFailureIsNotReported(t *testing.T) {
	inTokyo(t)
	for _, output := range []string{
		"mongodb://root:pa ss SYNTHETIC word@db:27017 connection refused",
		"GET https://storage.example.com/o?access_token=SYNTHETIC 403",
		"password=SYNTHETIC rejected",
		`{"private_key": "SYNTHETIC"}`,
		"SYNTHETIC",
	} {
		db := useTempJobDB(t)
		id := insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)
		ran(t, id, "2026-12-24 01:00", domain.RunFailed, "mongoexport failed: exit status 1, output: "+output)
		if got, _ := reportAt(t, "2026-12-24 07:00"); strings.Contains(got, "SYNTHETIC") || !strings.Contains(got, "failed, MongoDB export") {
			t.Errorf("for the output %q the report is\n%s", output, got)
		}
	}
}

func TestWhatRanBeforeTheHistoryIsNotMissed(t *testing.T) {
	inTokyo(t)
	db := useTempJobDB(t)
	id := insertJob(t, db, 1, `{"name":"orders","schedule":"0 1,2,3 * * *"}`)
	// Upgraded at 01:30 in Japan. The run of 01:00 is known to the job alone, and
	// only until the next one.
	knowRunsSince(t, db, "2026-12-23 16:30:00")
	if err := infra.RecordRunOutcome(int(id), "2026-12-23 16:00:05", domain.RunCompleted, ""); err != nil {
		t.Fatal(err)
	}
	ran(t, id, "2026-12-24 02:00", domain.RunCompleted, "")

	got, _ := reportAt(t, "2026-12-24 07:00")
	if strings.Contains(got, "01:00") {
		t.Errorf("a run from before the history is reported as missed:\n%s", got)
	}
	if !strings.Contains(got, "1 of 2 backups completed") || !strings.Contains(got, "03:00: did not run") {
		t.Errorf("a run missed after the upgrade is not reported:\n%s", got)
	}
	if got, _ := reportAt(t, "2026-12-25 07:00"); !strings.Contains(got, "01:00, 02:00, 03:00: did not run") {
		t.Errorf("the next day is not checked as a whole:\n%s", got)
	}
}

// reportsDue turns the report on. It answers a day to come, and how to look
// whether it is time at a time on that day.
func reportsDue(t *testing.T) (day string, look func(clock string)) {
	t.Helper()
	log := logrus.New()
	log.SetOutput(io.Discard)
	if err := config.SaveNotifications(config.Notifications{
		BackupReport: true, BackupReportTime: "07:00", SlackWebhookURL: slacktest.Webhook,
	}); err != nil {
		t.Fatal(err)
	}
	day = time.Now().In(japan).AddDate(0, 0, 2).Format("2006-01-02 ")
	return day, func(clock string) { sendReportWhenDue(context.Background(), tokyo(day+clock), log) }
}

func TestAReportOutlivesTheProcessThatClaimedIt(t *testing.T) {
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)
	posted := 0
	slacktest.Serve(t, func(http.ResponseWriter, *http.Request) { posted++ })
	day, look := reportsDue(t)

	// A process claims the report and goes away.
	due := tokyo(day + "07:00")
	if _, mine, err := config.ClaimBackupReport(due, reportLease); err != nil || !mine {
		t.Fatalf("the report is not claimed: %v, %v", mine, err)
	}
	look("07:01")
	if posted != 0 {
		t.Fatal("a report was sent that another process had claimed")
	}
	// Its lease ends, and later that of the process that sent the report. Only the
	// first leaves something to send.
	for _, clock := range []string{"07:03", "07:06"} {
		if _, err := db.Exec(`UPDATE config_global SET backup_report_claimed_until = datetime('now', '-1 second')`); err != nil {
			t.Fatal(err)
		}
		look(clock)
		if posted != 1 {
			t.Errorf("at %s %d reports had been sent, want one", clock, posted)
		}
	}
}

// The claim of a process runs out while it posts, the report is moved, and
// another process claims it. The first one finishing must not free that claim.
func TestALateFinishLeavesTheClaimOfAnother(t *testing.T) {
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)
	day, look := reportsDue(t)
	moved, posted := tokyo(day+"07:05"), 0
	slacktest.Serve(t, func(http.ResponseWriter, *http.Request) {
		posted++
		// Claims are told apart by the second they end in. A real one lasts for
		// minutes before another can follow.
		time.Sleep(1100 * time.Millisecond)
		if _, err := db.Exec(`UPDATE config_global SET backup_report_claimed_until = datetime('now', '-1 second')`); err != nil {
			t.Error(err)
		}
		if _, mine, err := config.ClaimBackupReport(moved, reportLease); err != nil || !mine {
			t.Errorf("the moved report is not claimed: %v, %v", mine, err)
		}
	})
	look("07:01")
	if posted != 1 {
		t.Fatalf("posted %d reports, want one", posted)
	}
	if _, mine, err := config.ClaimBackupReport(moved, reportLease); err != nil || mine {
		t.Errorf("the claim of another was given up: %v, %v", mine, err)
	}
}

func TestAReportWithNothingInItIsDoneWith(t *testing.T) {
	db := useTempJobDB(t)
	posted := 0
	slacktest.Serve(t, func(http.ResponseWriter, *http.Request) { posted++ })
	day, look := reportsDue(t)
	// Of a job that was deleted, and over before the day began.
	early := tokyo(day+"06:30").AddDate(0, 0, -1).UTC().Format("2006-01-02 15:04:05")
	if _, err := db.Exec(`INSERT INTO backup_runs (backup_id, started_at, finished_at, status) VALUES (9, ?, ?, 'completed')`,
		early, early); err != nil {
		t.Fatal(err)
	}
	look("07:01")
	if posted != 0 {
		t.Errorf("posted %d reports with nothing in them", posted)
	}
	due := tokyo(day + "07:00")
	if _, mine, err := config.ClaimBackupReport(due, reportLease); err != nil || mine {
		t.Errorf("the report is still to be sent: %v, %v", mine, err)
	}
	if _, mine, err := config.ClaimBackupReport(due.AddDate(0, 0, 1), reportLease); err != nil || !mine {
		t.Errorf("the claim is still held, so the next report is not to be had: %v, %v", mine, err)
	}
}

func TestOverlappingProcessesSendOneReport(t *testing.T) {
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)
	var posted atomic.Int32
	slacktest.Serve(t, func(http.ResponseWriter, *http.Request) {
		posted.Add(1)
		time.Sleep(100 * time.Millisecond)
	})
	_, look := reportsDue(t)

	var workers sync.WaitGroup
	for range 6 {
		workers.Go(func() { look("07:01") })
	}
	workers.Wait()
	look("07:02")
	if posted.Load() != 1 {
		t.Errorf("%d reports were sent, want one", posted.Load())
	}
}

func TestAReportThatCouldNotBeSentIsTriedAgain(t *testing.T) {
	db := useTempJobDB(t)
	insertJob(t, db, 1, `{"name":"orders","schedule":"0 1 * * *"}`)
	status, posted := http.StatusInternalServerError, 0
	slacktest.Serve(t, func(w http.ResponseWriter, _ *http.Request) {
		posted++
		w.WriteHeader(status)
	})
	log := logrus.New()
	log.SetOutput(io.Discard)
	if err := config.SaveNotifications(config.Notifications{
		BackupReport: true, BackupReportTime: "07:00", SlackWebhookURL: slacktest.Webhook,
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
