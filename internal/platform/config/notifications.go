package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"github.com/retail-ai-inc/sync/internal/platform/sqlite"
)

// DefaultDailyReportTime is when the daily report was sent before it could be set.
const DefaultDailyReportTime = "00:05"

// DefaultBackupReportTime is after the usual night-time backups.
const DefaultBackupReportTime = "07:00"

// Notifications is what decides whether, when and where Slack is told about the
// row counts and the backups. The webhook and the channel also carry the lag and consistency
// alerts.
type Notifications struct {
	// RowCountMonitoring turns on the periodic counts and the daily one. There
	// is no daily report without it.
	RowCountMonitoring bool
	// DailyReport sends the daily count to Slack, rather than only logging it.
	DailyReport bool
	// DailyReportTime is a time of day in Japan, as "15:04".
	DailyReportTime string
	// BackupReport sends how the backups of the last day went.
	BackupReport bool
	// BackupReportTime is a time of day in Japan, as "15:04".
	BackupReportTime string
	// SlackWebhookURL is a credential: whoever holds it can post to the channel.
	SlackWebhookURL string
	// SlackChannel may be empty, which leaves the webhook's own channel.
	SlackChannel string
}

// storedTime is how the control database holds a time, in UTC.
const storedTime = "2006-01-02 15:04:05"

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

// ErrWebhookUnreadable is a stored webhook that the key does not open.
var ErrWebhookUnreadable = errors.New("the stored Slack webhook cannot be read")

// LoadNotifications reads them from the control database. With
// ErrWebhookUnreadable it answers all but the webhook, so that a new one can be
// set.
func LoadNotifications() (Notifications, error) {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return Notifications{}, err
	}
	defer db.Close()

	var (
		n                         Notifications
		enabled, reports, backups int
		webhook                   string
	)
	err = db.QueryRow(`SELECT enable_table_row_count_monitoring, daily_report_enabled, daily_report_time,
		backup_report_enabled, backup_report_time,
		COALESCE(slackWebhookURL, ''), COALESCE(slackChannel, '')
		FROM config_global WHERE id = 1`).
		Scan(&enabled, &reports, &n.DailyReportTime, &backups, &n.BackupReportTime, &webhook, &n.SlackChannel)
	if err != nil {
		return Notifications{}, fmt.Errorf("read the notification settings: %w", err)
	}
	n.RowCountMonitoring = enabled != 0
	n.DailyReport = reports != 0
	n.BackupReport = backups != 0
	if n.SlackWebhookURL, err = secret.Default.Open(webhook); err != nil {
		n.SlackWebhookURL = ""
		return n, fmt.Errorf("%w: %w", ErrWebhookUnreadable, err)
	}
	return n, nil
}

// SaveNotifications writes them back, encrypting the webhook when a key is set.
// A running process takes them up at its next configuration reload.
//
// Turning the backup report on, or moving it, also marks every report until now
// as dealt with. One whose time has just passed would otherwise be sent at once.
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
		daily_report_enabled = ?, daily_report_time = ?, backup_report_enabled = ?, backup_report_time = ?,
		backup_report_last = CASE WHEN backup_report_enabled < ? OR backup_report_time <> ?
			THEN MAX(COALESCE(backup_report_last, ''), ?) ELSE backup_report_last END,
		slackWebhookURL = ?, slackChannel = ? WHERE id = 1`,
		boolToInt(n.RowCountMonitoring), boolToInt(n.DailyReport), n.DailyReportTime,
		boolToInt(n.BackupReport), n.BackupReportTime,
		boolToInt(n.BackupReport), n.BackupReportTime, time.Now().UTC().Format(storedTime),
		webhook, n.SlackChannel); err != nil {
		return fmt.Errorf("write the notification settings: %w", err)
	}
	return nil
}

// ClaimBackupReport takes the report of that time for as long as the lease, and
// answers when that ends. Two processes overlap during a rolling update, and only
// one of them may send it. A claim is not a delivery: when the process that holds
// one goes away, the report is free again once the lease has ended.
func ClaimBackupReport(at time.Time, lease time.Duration) (until time.Time, mine bool, err error) {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return time.Time{}, false, err
	}
	defer db.Close()

	now := time.Now()
	// The column holds whole seconds, and the holder has to stop no later.
	until = now.Add(lease).Truncate(time.Second)
	result, err := db.Exec(`UPDATE config_global SET backup_report_claimed_until = ?
		WHERE id = 1 AND COALESCE(backup_report_last, '') < ? AND COALESCE(backup_report_claimed_until, '') <= ?`,
		until.UTC().Format(storedTime), at.UTC().Format(storedTime), now.UTC().Format(storedTime))
	if err != nil {
		return time.Time{}, false, fmt.Errorf("claim the backup report: %w", err)
	}
	changed, err := result.RowsAffected()
	return until, changed == 1, err
}

// FinishBackupReport records that the report of that time was delivered, and
// gives up the claim that ends at until. One that finishes late, after its claim
// ran out, leaves the claim of another alone.
func FinishBackupReport(at, until time.Time) error {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return err
	}
	defer db.Close()

	if _, err := db.Exec(`UPDATE config_global SET
		backup_report_claimed_until = NULLIF(backup_report_claimed_until, ?),
		backup_report_last = MAX(COALESCE(backup_report_last, ''), ?) WHERE id = 1`,
		until.UTC().Format(storedTime), at.UTC().Format(storedTime)); err != nil {
		return fmt.Errorf("mark the backup report as sent: %w", err)
	}
	return nil
}

// SkipBackupReport records that the report of that time had nothing in it. Only
// the holder of the claim that ends at until can say so: another process may have
// claimed the report since, and found something to send.
func SkipBackupReport(at, until time.Time) error {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return err
	}
	defer db.Close()

	if _, err := db.Exec(`UPDATE config_global SET backup_report_claimed_until = NULL,
		backup_report_last = MAX(COALESCE(backup_report_last, ''), ?)
		WHERE id = 1 AND backup_report_claimed_until = ?`,
		at.UTC().Format(storedTime), until.UTC().Format(storedTime)); err != nil {
		return fmt.Errorf("mark the backup report as empty: %w", err)
	}
	return nil
}

// ReleaseBackupReport gives up the claim that ends at a time, so that a report
// that could not be sent is tried again at once.
func ReleaseBackupReport(until time.Time) error {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return err
	}
	defer db.Close()

	if _, err := db.Exec(`UPDATE config_global SET backup_report_claimed_until = NULL
		WHERE id = 1 AND backup_report_claimed_until = ?`, until.UTC().Format(storedTime)); err != nil {
		return fmt.Errorf("release the backup report: %w", err)
	}
	return nil
}
