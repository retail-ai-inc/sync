package app

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/backup/domain"
	"github.com/retail-ai-inc/sync/internal/backup/infra"
	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/slack"
	"github.com/retail-ai-inc/sync/internal/platform/timex"
)

// The daily report on the backups: one Slack message for the day that ended at
// the report time, with what failed, what should have run and did not, and how
// much each run wrote.

const (
	reportWindow = 24 * time.Hour
	// reportLateness is how long after its time a report is still sent, which
	// covers a restart around that time.
	reportLateness = time.Hour
	// startGrace is how long after its time a run may start. The scheduler looks
	// every scheduleEvery.
	startGrace = 2 * scheduleEvery
	// reportLines and reportTables bound the lists, because Slack cuts a long
	// message short.
	reportLines  = 20
	reportTables = 10
	// separateRuns is how many runs of one job get a line each.
	separateRuns = 4
)

var japan = time.FixedZone("JST", 9*60*60)

// StartBackupReport sends the report each day until the context is cancelled.
// The settings are read each time, so a change needs no restart. The returned
// function waits for it to stop.
func StartBackupReport(ctx context.Context, log *logrus.Logger) (stop func()) {
	var done sync.WaitGroup
	done.Add(1)
	go func() {
		defer done.Done()
		ticker := time.NewTicker(scheduleEvery)
		defer ticker.Stop()
		for {
			sendReportWhenDue(ctx, time.Now(), log)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return done.Wait
}

func sendReportWhenDue(ctx context.Context, now time.Time, log *logrus.Logger) {
	settings, err := config.LoadNotifications()
	if err != nil {
		log.Warnf("[Backup] Could not read when to send the backup report: %v", err)
		return
	}
	if !settings.BackupReport {
		return
	}
	hour, minute, err := config.ParseDailyReportTime(settings.BackupReportTime)
	if err != nil {
		log.Warnf("[Backup] The backup report has no usable time: %v", err)
		return
	}
	at := lastReportTime(now, hour, minute)
	if now.Sub(at) > reportLateness {
		return
	}
	notifier := slack.NewSlackNotifier(settings.SlackWebhookURL, settings.SlackChannel, log)
	if !notifier.IsConfigured() {
		return
	}
	if mine, err := config.ClaimBackupReport(at); err != nil || !mine {
		if err != nil {
			log.Warnf("[Backup] Did not send the backup report: %v", err)
		}
		return
	}

	message, alert, err := backupReport(at)
	if err != nil {
		message = fmt.Sprintf("⚠️ Backup Report\nThe backup history could not be read: %v", err)
		alert = slack.SlackAlertWarning
	}
	if message == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := notifier.SendNotification(ctx, message, &slack.SlackNotificationOptions{
		AlertType: alert,
		Trigger:   "daily-backup-report",
	}); err != nil {
		log.Warnf("[Backup] Failed to send the backup report to Slack: %v", err)
		return
	}
	log.Info("[Backup] Backup report sent to Slack")
}

// lastReportTime is the latest moment, up to now, that the clock in Japan read
// hour:minute.
func lastReportTime(now time.Time, hour, minute int) time.Time {
	now = now.In(japan)
	at := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, japan)
	if at.After(now) {
		at = at.AddDate(0, 0, -1)
	}
	return at
}

// backupReport describes the day that ended at a time. It is empty when there
// is no job and nothing ran.
func backupReport(at time.Time) (string, slack.SlackAlertType, error) {
	from := at.Add(-reportWindow)
	jobs, err := infra.ListJobs()
	if err != nil {
		return "", "", err
	}
	// A run that began before the window may have ended in it.
	runs, err := infra.RunsStartedSince(from.Add(-runTimeout))
	if err != nil {
		return "", "", err
	}
	if len(jobs) == 0 && len(runs) == 0 {
		return "", "", nil
	}

	names := map[int]string{}
	var missed []string
	for _, job := range jobs {
		// The error is about credentials or an unreadable document. The scheduler
		// reports it, and does not run such a job.
		jobConfig, err := job.Config()
		names[job.ID()] = job.DisplayName(jobConfig)
		times := missedTimes(job, jobConfig, runs, from, at)
		if len(times) == 0 {
			continue
		}
		line := fmt.Sprintf("• %s, due at %s", names[job.ID()], clockTimes(times))
		if err != nil {
			line += ": its configuration cannot be read"
		}
		missed = append(missed, line)
	}
	name := func(id int) string {
		if known := names[id]; known != "" {
			return known
		}
		return fmt.Sprintf("Backup Task %d (deleted)", id)
	}

	var failed, unfinished, running []string
	var order []int
	completed, total := map[int][]domain.RunRecord{}, 0
	for _, run := range runs {
		line := fmt.Sprintf("• %s, %s", name(run.BackupID), clock(run.StartedAt))
		switch {
		case run.StartedAt.After(at):
		case run.FinishedAt.IsZero() || run.FinishedAt.After(at):
			if at.Sub(run.StartedAt) > runTimeout {
				unfinished = append(unfinished, line)
			} else {
				running = append(running, line)
			}
		case !run.FinishedAt.After(from):
		case run.Status == domain.RunCompleted:
			if completed[run.BackupID] == nil {
				order = append(order, run.BackupID)
			}
			completed[run.BackupID] = append(completed[run.BackupID], run)
			total++
		default:
			failed = append(failed, line+": "+reason(run.Message))
		}
	}
	var done []string
	for _, id := range order {
		done = append(done, completedLines(name(id), completed[id])...)
	}

	status, alert := "✅", slack.SlackAlertGood
	if len(failed)+len(missed)+len(unfinished) > 0 {
		status, alert = "⚠️", slack.SlackAlertWarning
	}
	sections := []string{fmt.Sprintf("%s Backup Report\n%s to %s (JST)", status,
		from.In(japan).Format("2006-01-02 15:04"), at.In(japan).Format("2006-01-02 15:04"))}
	for _, list := range []struct {
		title string
		count int
		lines []string
	}{
		{"Failed", len(failed), failed},
		{"Did not run", len(missed), missed},
		{"Did not finish", len(unfinished), unfinished},
		{"Still running", len(running), running},
		{"Completed", total, done},
	} {
		if list.count > 0 {
			sections = append(sections, fmt.Sprintf("%s: %d\n%s", list.title, list.count,
				slack.FirstLines(list.lines, reportLines)))
		}
	}
	if len(sections) == 1 {
		sections = append(sections, "No backup was due.")
	}
	return strings.Join(sections, "\n\n"), alert, nil
}

// missedTimes are the times in the window at which a job was due and no run of
// it began before the next one.
func missedTimes(job domain.BackupJob, jobConfig domain.Config, runs []domain.RunRecord, from, to time.Time) []time.Time {
	if job.Enable() != 1 {
		return nil
	}
	schedule, err := domain.ParseSchedule(jobConfig.Schedule)
	if err != nil {
		return nil
	}
	// Before its last change a job may have been paused, or due at another time.
	if changed, err := timex.ParseDatabaseTimestamp(job.LastUpdateTime()); err == nil && changed.After(from) {
		from = changed
	}
	runs = slices.DeleteFunc(slices.Clone(runs), func(run domain.RunRecord) bool { return run.BackupID != job.ID() })
	if len(runs) == 0 {
		// A run from before there was a history is known by its outcome alone.
		if last, err := timex.ParseDatabaseTimestamp(job.LastRun().At); err == nil && last.After(from) {
			from = last
		}
	}

	var missed []time.Time
	// The scheduler reads a schedule in the process's own zone.
	for due := schedule.Next(from.Local()); !due.IsZero() && !due.After(to.Add(-startGrace)); {
		next := schedule.Next(due)
		ran := false
		for _, run := range runs {
			// The history holds whole seconds, and so does a schedule.
			if !run.StartedAt.Before(due) && (next.IsZero() || run.StartedAt.Before(next)) {
				ran = true
				break
			}
		}
		if !ran {
			missed = append(missed, due)
		}
		if next.IsZero() {
			break
		}
		due = next
	}
	return missed
}

// completedLines gives each run a line, or one line for all of them when a job
// runs many times a day.
func completedLines(name string, runs []domain.RunRecord) []string {
	if len(runs) > separateRuns {
		last := runs[len(runs)-1]
		return []string{fmt.Sprintf("• %s, %d runs, the last at %s: %s",
			name, len(runs), clock(last.StartedAt), contents(last))}
	}
	lines := make([]string, 0, len(runs))
	for _, run := range runs {
		lines = append(lines, fmt.Sprintf("• %s, %s: %s", name, clock(run.StartedAt), contents(run)))
	}
	return lines
}

func contents(run domain.RunRecord) string {
	size := slack.FormatFileSize(run.Bytes)
	took := run.FinishedAt.Sub(run.StartedAt).Round(time.Second)
	if len(run.Tables) == 0 {
		return fmt.Sprintf("%s in %s, rows not counted", size, took)
	}
	var total int64
	tables := make([]string, 0, len(run.Tables))
	for _, table := range run.Tables {
		total += table.Rows
		tables = append(tables, fmt.Sprintf("%s %s", table.Table, thousands(table.Rows)))
	}
	if extra := len(tables) - reportTables; extra > 0 {
		tables = append(tables[:reportTables], fmt.Sprintf("and %d more", extra))
	}
	return fmt.Sprintf("%s rows, %s in %s (%s)", thousands(total), size, took, strings.Join(tables, ", "))
}

func clock(at time.Time) string { return at.In(japan).Format("15:04") }

func clockTimes(times []time.Time) string {
	const shown = 3
	words := make([]string, 0, shown+1)
	for i, at := range times {
		if i == shown {
			words = append(words, fmt.Sprintf("and %d more", len(times)-shown))
			break
		}
		words = append(words, clock(at))
	}
	return strings.Join(words, ", ")
}

func thousands(n int64) string {
	digits := strconv.FormatInt(n, 10)
	for i := len(digits) - 3; i > 0; i -= 3 {
		digits = digits[:i] + "," + digits[i:]
	}
	return digits
}

// credentials is the user and password part of a URL or of a MySQL address.
var credentials = regexp.MustCompile(`(\w+://)?[^\s/:@"']+:\S+@`)

// reason shortens an error for a chat message. A failed command repeats its
// output, which can hold the address it was given.
func reason(message string) string {
	const limit = 200
	text := []rune(strings.Join(strings.Fields(credentials.ReplaceAllString(message, "$1***@")), " "))
	if len(text) > limit {
		return string(text[:limit]) + "…"
	}
	return string(text)
}
