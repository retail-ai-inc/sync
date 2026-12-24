package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"github.com/retail-ai-inc/sync/internal/platform/sqlite"
)

// DefaultDailyReportTime is when the daily report was sent before it could be set.
const DefaultDailyReportTime = "00:05"

// Notifications is what decides whether, when and where Slack is told about the
// row counts. The webhook and the channel also carry the lag and consistency
// alerts.
type Notifications struct {
	// RowCountMonitoring turns on the periodic counts and the daily one. There
	// is no daily report without it.
	RowCountMonitoring bool
	// DailyReport sends the daily count to Slack, rather than only logging it.
	DailyReport bool
	// DailyReportTime is a time of day in Japan, as "15:04".
	DailyReportTime string
	// SlackWebhookURL is a credential: whoever holds it can post to the channel.
	SlackWebhookURL string
	// SlackChannel may be empty, which leaves the webhook's own channel.
	SlackChannel string
}

// ParseDailyReportTime reads a time of day, taking an empty one as the default.
func ParseDailyReportTime(value string) (hour, minute int, err error) {
	if value = strings.TrimSpace(value); value == "" {
		value = DefaultDailyReportTime
	}
	at, err := time.Parse("15:04", value)
	if err != nil {
		return 0, 0, fmt.Errorf("%q is not a time of day such as 09:30", value)
	}
	return at.Hour(), at.Minute(), nil
}

// LoadNotifications reads them from the control database.
func LoadNotifications() (Notifications, error) {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return Notifications{}, err
	}
	defer db.Close()

	var (
		n                Notifications
		enabled, reports int
		webhook          string
	)
	err = db.QueryRow(`SELECT enable_table_row_count_monitoring, daily_report_enabled, daily_report_time,
		COALESCE(slackWebhookURL, ''), COALESCE(slackChannel, '')
		FROM config_global WHERE id = 1`).
		Scan(&enabled, &reports, &n.DailyReportTime, &webhook, &n.SlackChannel)
	if err != nil {
		return Notifications{}, fmt.Errorf("read the notification settings: %w", err)
	}
	if n.SlackWebhookURL, err = secret.Default.Open(webhook); err != nil {
		return Notifications{}, fmt.Errorf("read the Slack webhook: %w", err)
	}
	n.RowCountMonitoring = enabled != 0
	n.DailyReport = reports != 0
	return n, nil
}

// SaveNotifications writes them back, encrypting the webhook when a key is set.
// A running process takes them up at its next configuration reload.
func SaveNotifications(n Notifications) error {
	webhook, err := secret.Default.Seal(n.SlackWebhookURL)
	if err != nil {
		return fmt.Errorf("encrypt the Slack webhook: %w", err)
	}

	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return err
	}
	defer db.Close()

	if _, err := db.Exec(`UPDATE config_global SET enable_table_row_count_monitoring = ?,
		daily_report_enabled = ?, daily_report_time = ?, slackWebhookURL = ?, slackChannel = ? WHERE id = 1`,
		boolToInt(n.RowCountMonitoring), boolToInt(n.DailyReport), n.DailyReportTime, webhook, n.SlackChannel); err != nil {
		return fmt.Errorf("write the notification settings: %w", err)
	}
	return nil
}
