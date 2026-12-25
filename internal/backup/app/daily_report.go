package app

import (
	"context"
	"fmt"
	"slices"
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
	// reportLease is how long a process has a report to itself. It covers reading
	// the history and posting, and what is left of reportLateness covers the wait
	// for the lease of a process that went away.
	reportLease = 2 * time.Minute
	// startGrace is how long after its time a run may start. The scheduler looks
	// every scheduleEvery.
	startGrace = 2 * scheduleEvery
	// reportLines bounds each list, because Slack cuts a long message short.
	reportLines = 20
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
	// A process that is stopping leaves the report to the next one.
	if !notifier.IsConfigured() || ctx.Err() != nil {
		return
	}
	until, mine, err := config.ClaimBackupReport(at, reportLease)
	if err != nil || !mine {
		if err != nil {
			log.Warnf("[Backup] Did not send the backup report: %v", err)
		}
		return
	}

	title, message, alert, err := backupReport(at)
	if err != nil {
		log.Errorf("[Backup] Could not read the backup history for the report: %v", err)
		title, message = "⚠️ Backup report", "The backup history could not be read, see the log"
		alert = slack.SlackAlertWarning
	}
	if message == "" {
		if err := config.SkipBackupReport(at, until); err != nil {
			log.Warnf("[Backup] The empty backup report is looked at again: %v", err)
		}
		return
	}
	// Nothing is posted after the claim has ended, when it may be another's.
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	if err := notifier.SendNotification(ctx, message, &slack.SlackNotificationOptions{
		AlertType: alert,
		Title:     title,
		Bold:      true,
	}); err != nil {
		log.Warnf("[Backup] Failed to send the backup report to Slack: %v", err)
		if err := config.ReleaseBackupReport(until); err != nil {
			log.Warnf("[Backup] The backup report is tried again only after %s: %v", reportLease, err)
		}
		return
	}
	if err := config.FinishBackupReport(at, until); err != nil {
		log.Errorf("[Backup] The backup report may be sent again: %v", err)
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

// reportLine is what the report says about one run, or about the times at which
// one job did not run.
type reportLine struct {
	icon, name, times, text string
	// showTimes is for a line that covers several times.
	showTimes bool
}

// backupReport answers the title and the text of the message on the day that
// ended at a time. They are empty when there is no job and nothing ran.
func backupReport(at time.Time) (title, text string, alert slack.SlackAlertType, err error) {
	from := at.Add(-reportWindow)
	jobs, err := infra.ListJobs()
	if err != nil {
		return "", "", "", err
	}
	// A run that began before the window may have ended in it.
	runs, err := infra.RunsStartedSince(from.Add(-runTimeout))
	if err != nil {
		return "", "", "", err
	}
	known, err := infra.RunsKnownSince()
	if err != nil {
		return "", "", "", err
	}
	names := map[int]string{}
	var missed []reportLine
	due := 0
	for _, job := range jobs {
		// The error is about credentials or an unreadable document. The scheduler
		// does not run such a job, nor one whose schedule it cannot use.
		jobConfig, err := job.Config()
		names[job.ID()] = job.DisplayName(jobConfig)
		if job.Enable() == 1 && (err != nil || jobConfig.Schedule != "") && !usable(jobConfig.Schedule, at) {
			what := "schedule"
			if err != nil {
				what = "configuration"
			}
			missed = append(missed, reportLine{icon: "❌", name: names[job.ID()], text: "cannot run, its " + what + " cannot be read"})
			due++
			continue
		}
		times := missedTimes(job, jobConfig, runs, known, from, at)
		if len(times) == 0 {
			continue
		}
		line := reportLine{icon: "❌", name: names[job.ID()], times: clockTimes(times), text: "did not run", showTimes: len(times) > 1}
		if err != nil {
			line.text += ", its configuration cannot be read"
		}
		missed = append(missed, line)
		due += len(times)
	}
	name := func(id int) string {
		if known := names[id]; known != "" {
			return known
		}
		return fmt.Sprintf("Backup Task %d (deleted)", id)
	}

	var failed, unfinished, running []reportLine
	var order []int
	completed, total := map[int][]domain.RunRecord{}, 0
	for _, run := range runs {
		line := reportLine{icon: "❌", name: name(run.BackupID), times: clock(run.StartedAt)}
		switch {
		case run.StartedAt.After(at):
		case run.FinishedAt.IsZero() || run.FinishedAt.After(at):
			if at.Sub(run.StartedAt) > runTimeout {
				line.text = "did not finish"
				unfinished = append(unfinished, line)
			} else {
				line.icon, line.text = "⏳", "still running"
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
			line.text = "failed, " + failureSummary(run.Message)
			failed = append(failed, line)
		}
	}
	var done []reportLine
	for _, id := range order {
		done = append(done, completedLines(name(id), completed[id])...)
	}

	title, alert = "✅", slack.SlackAlertGood
	if len(failed)+len(missed)+len(unfinished) > 0 {
		title, alert = "⚠️", slack.SlackAlertWarning
	}
	title += " Backup report · " + at.In(japan).Format("Jan 2")

	due += len(failed) + len(unfinished) + len(running) + total
	if due == 0 && len(jobs) == 0 {
		return "", "", "", nil
	}
	if due == 0 {
		return title, "No backup was due.", alert, nil
	}
	sections := [][]reportLine{failed, missed, unfinished, running, done}
	mentions := map[string]int{}
	for _, lines := range sections {
		for _, line := range lines {
			mentions[line.name]++
		}
	}
	text = fmt.Sprintf("%d of %d backups completed", total, due)
	for _, lines := range sections {
		if len(lines) == 0 {
			continue
		}
		shown := make([]string, 0, len(lines))
		for _, line := range lines {
			who := slack.Bold(line.name)
			// The time only tells lines about the same backup apart.
			if line.times != "" && (line.showTimes || mentions[line.name] > 1) {
				who += " " + line.times
			}
			shown = append(shown, fmt.Sprintf("%s %s: %s", line.icon, who, line.text))
		}
		text += "\n" + slack.FirstLines(shown, reportLines)
	}
	return title, text, alert, nil
}

// usable says whether a schedule names a time that comes round.
func usable(expression string, now time.Time) bool {
	schedule, err := domain.ParseSchedule(expression)
	return err == nil && !schedule.Next(now).IsZero()
}

// missedTimes are the times at which a job was due and no run of it began
// before the next one. Runs get startGrace to begin, so the times of the last
// moments before a report are left to the next report. Whether anything ran
// before the history is known is not something it can tell.
func missedTimes(job domain.BackupJob, jobConfig domain.Config, runs []domain.RunRecord, known, from, to time.Time) []time.Time {
	if job.Enable() != 1 {
		return nil
	}
	schedule, err := domain.ParseSchedule(jobConfig.Schedule)
	if err != nil {
		return nil
	}
	from = from.Add(-startGrace)
	if known.After(from) {
		from = known
	}
	// Before its last change a job may have been paused, or due at another time.
	if changed, err := timex.ParseDatabaseTimestamp(job.LastUpdateTime()); err == nil && changed.After(from) {
		from = changed
	}
	runs = slices.DeleteFunc(slices.Clone(runs), func(run domain.RunRecord) bool { return run.BackupID != job.ID() })
	if len(runs) == 0 {
		// A run that could not be added to the history is known by its outcome alone.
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
			// One that began after the report is in the next report.
			if !run.StartedAt.Before(due) && !run.StartedAt.After(to) && (next.IsZero() || run.StartedAt.Before(next)) {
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
func completedLines(name string, runs []domain.RunRecord) []reportLine {
	if len(runs) > separateRuns {
		return []reportLine{{icon: "✅", name: name,
			text: fmt.Sprintf("%d runs, the last with %s", len(runs), contents(runs[len(runs)-1]))}}
	}
	lines := make([]reportLine, 0, len(runs))
	for _, run := range runs {
		lines = append(lines, reportLine{icon: "✅", name: name, times: clock(run.StartedAt), text: contents(run)})
	}
	return lines
}

func contents(run domain.RunRecord) string {
	size := slack.FormatFileSize(run.Bytes)
	if len(run.Tables) == 0 {
		return size + ", rows not counted"
	}
	var total int64
	for _, table := range run.Tables {
		total += table.Rows
	}
	return slack.FormatRows(total) + ", " + size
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
