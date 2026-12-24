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
	title, message, alert := dailyReport(day, counts)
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
	}); err != nil {
		log.Warnf("[Monitor] Failed to send the daily report to Slack: %v", err)
		return
	}
	log.Infof("[Monitor] Daily report on %d table(s) sent to Slack", len(counts))
}

// dailyReport answers the title and the text of the message.
func dailyReport(day time.Time, counts []DailyCount) (title, text string, alert slack.SlackAlertType) {
	var differing, failed []string
	for _, c := range counts {
		name := fmt.Sprintf("%s (task %d)", c.Source, c.TaskID)
		switch {
		case c.failed():
			failed = append(failed, fmt.Sprintf("❔ %s: %s could not be counted", name, c.uncounted()))
		case c.differs():
			difference := slack.FormatCount(c.SourceCount-c.TargetCount) + " missing"
			if c.TargetCount > c.SourceCount {
				difference = slack.FormatCount(c.TargetCount-c.SourceCount) + " extra"
			}
			differing = append(differing, fmt.Sprintf("❌ %s: %s (%s → %s)", name, difference,
				slack.FormatCount(c.SourceCount), slack.FormatCount(c.TargetCount)))
		}
	}

	date := day.Format("Jan 2")
	matching := len(counts) - len(differing) - len(failed)
	if matching == len(counts) {
		return "✅ Daily summary · " + date, fmt.Sprintf("Matching: %d of %d tables", matching, len(counts)), slack.SlackAlertGood
	}
	sections := []string{fmt.Sprintf("Matching: %d of %d tables", matching, len(counts))}
	for _, lines := range [][]string{differing, failed} {
		if len(lines) > 0 {
			sections = append(sections, slack.FirstLines(lines, dailyReportLines))
		}
	}
	return "⚠️ Daily summary · " + date, strings.Join(sections, "\n"), slack.SlackAlertWarning
}

// uncounted names the ends that could not be counted.
func (c DailyCount) uncounted() string {
	switch {
	case c.TargetCount >= 0:
		return "source"
	case c.SourceCount >= 0:
		return "target"
	}
	return "source and target"
}
