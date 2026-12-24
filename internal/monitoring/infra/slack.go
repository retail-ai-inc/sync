package infra

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/slack"
	"github.com/sirupsen/logrus"
)

// DailyCount is one table's count of the day that ended, on both ends. A count
// of -1 is one that could not be taken.
type DailyCount struct {
	TaskID                   int
	Source, Target           string
	SourceCount, TargetCount int64
}

func (c DailyCount) failed() bool { return c.SourceCount < 0 || c.TargetCount < 0 }

func (c DailyCount) differs() bool { return !c.failed() && c.SourceCount != c.TargetCount }

// dailyReportLines bounds each list in the report. Slack cuts a long message
// short, and a day when everything differs is described by the total.
const dailyReportLines = 20

// SendDailyReport sends one message for the whole day: what differs, what could
// not be counted, and how many tables match.
func SendDailyReport(ctx context.Context, day time.Time, counts []DailyCount, log *logrus.Logger) {
	if len(counts) == 0 {
		return
	}

	cfg, err := config.NewConfig()
	if err != nil {
		log.Warnf("[Monitor] Could not read the Slack settings, so the daily report was not sent: %v", err)
		return
	}
	if !cfg.DailyReport {
		log.Info("[Monitor] The daily report to Slack is turned off")
		return
	}
	message, alert := dailyReport(day, counts)
	notifier := slack.NewSlackNotifierFromConfig(cfg, log)
	if !notifier.IsConfigured() {
		if alert != slack.SlackAlertGood {
			log.Errorf("[Monitor] There is no Slack webhook configured to report this with: %s", message)
		}
		return
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := notifier.SendNotification(ctx, message, &slack.SlackNotificationOptions{
		AlertType: alert,
		Trigger:   "daily-data-comparison",
	}); err != nil {
		log.Warnf("[Monitor] Failed to send the daily report to Slack: %v", err)
		return
	}
	log.Infof("[Monitor] Daily report on %d table(s) sent to Slack", len(counts))
}

func dailyReport(day time.Time, counts []DailyCount) (string, slack.SlackAlertType) {
	var differing, failed []string
	for _, c := range counts {
		name := fmt.Sprintf("• Task %d: %s → %s", c.TaskID, c.Source, c.Target)
		switch {
		case c.failed():
			failed = append(failed, fmt.Sprintf("%s (source %s, target %s)",
				name, countOrFailed(c.SourceCount), countOrFailed(c.TargetCount)))
		case c.differs():
			differing = append(differing, fmt.Sprintf("%s (source %d, target %d, difference %d)",
				name, c.SourceCount, c.TargetCount, c.SourceCount-c.TargetCount))
		}
	}
	matching := len(counts) - len(differing) - len(failed)

	status, alert := "✅", slack.SlackAlertGood
	if matching < len(counts) {
		status, alert = "⚠️", slack.SlackAlertWarning
	}
	sections := []string{fmt.Sprintf("%s Daily Data Comparison\nDate: %s (JST)", status, day.Format("2006-01-02"))}
	if len(differing) > 0 {
		sections = append(sections, fmt.Sprintf("Different: %d\n%s", len(differing), firstLines(differing)))
	}
	if len(failed) > 0 {
		sections = append(sections, fmt.Sprintf("Could not be counted: %d\n%s", len(failed), firstLines(failed)))
	}
	sections = append(sections, fmt.Sprintf("Matching: %d of %d", matching, len(counts)))
	return strings.Join(sections, "\n\n"), alert
}

func countOrFailed(count int64) string {
	if count < 0 {
		return "failed"
	}
	return fmt.Sprint(count)
}

func firstLines(lines []string) string {
	if extra := len(lines) - dailyReportLines; extra > 0 {
		lines = append(lines[:dailyReportLines:dailyReportLines], fmt.Sprintf("… and %d more, listed in the log", extra))
	}
	return strings.Join(lines, "\n")
}
