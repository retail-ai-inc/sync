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
// not be counted, and how many tables match. It is dated the day it is sent, like
// the backup report, and the counts are of the day before.
func SendDailyReport(ctx context.Context, sent time.Time, counts []DailyCount, log *logrus.Logger) {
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
	title, message, alert := dailyReport(sent, counts)
	notifier := slack.NewSlackNotifierFromConfig(cfg, log)
	if !notifier.IsConfigured() {
		if alert != slack.SlackAlertGood {
			log.Errorf("[Monitor] There is no Slack webhook configured to report this with: %s\n%s", title, message)
		}
		return
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := notifier.SendNotification(ctx, message, &slack.SlackNotificationOptions{
		AlertType: alert,
		Title:     title,
		Bold:      true,
	}); err != nil {
		log.Warnf("[Monitor] Failed to send the daily report to Slack: %v", err)
		return
	}
	log.Infof("[Monitor] Daily report on %d table(s) sent to Slack", len(counts))
}

// dailyReport answers the title and the text of the message. A table is named
// with its task only when another task has a table of that name.
func dailyReport(sent time.Time, counts []DailyCount) (title, text string, alert slack.SlackAlertType) {
	tables := map[string]int{}
	for _, c := range counts {
		tables[c.Source]++
	}
	var differing, failed []string
	for _, c := range counts {
		name := slack.Bold(c.Source)
		if tables[c.Source] > 1 {
			name += fmt.Sprintf(" (task %d)", c.TaskID)
		}
		switch {
		case c.failed():
			failed = append(failed, fmt.Sprintf("❔ %s: could not be counted", name))
		case c.TargetCount > c.SourceCount:
			differing = append(differing, fmt.Sprintf("❌ %s: %s extra", name, slack.FormatRows(c.TargetCount-c.SourceCount)))
		case c.differs():
			differing = append(differing, fmt.Sprintf("❌ %s: %s missing", name, slack.FormatRows(c.SourceCount-c.TargetCount)))
		}
	}

	matching := len(counts) - len(differing) - len(failed)
	title, alert = "✅", slack.SlackAlertGood
	if matching < len(counts) {
		title, alert = "⚠️", slack.SlackAlertWarning
	}
	sections := []string{fmt.Sprintf("%d of %d tables match", matching, len(counts))}
	for _, lines := range [][]string{differing, failed} {
		if len(lines) > 0 {
			sections = append(sections, slack.FirstLines(lines, dailyReportLines))
		}
	}
	return title + " Daily summary · " + sent.Format("Jan 2"), strings.Join(sections, "\n"), alert
}
