package config

import (
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"github.com/retail-ai-inc/sync/internal/platform/sqlite"
)

func storedWebhook(t *testing.T) string {
	t.Helper()
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var stored string
	if err := db.QueryRow(`SELECT slackWebhookURL FROM config_global WHERE id = 1`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	return stored
}

func TestNotificationsReachTheRunningConfiguration(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))

	before, err := LoadNotifications()
	if err != nil {
		t.Fatal(err)
	}
	if before != (Notifications{DailyReport: true, DailyReportTime: DefaultDailyReportTime,
		BackupReportTime: DefaultBackupReportTime}) {
		t.Errorf("a new database holds %+v", before)
	}

	want := Notifications{RowCountMonitoring: true, DailyReport: false, DailyReportTime: "09:30",
		BackupReport: true, BackupReportTime: "08:00",
		SlackWebhookURL: "https://hooks.example.com/x", SlackChannel: "#sync"}
	if err := SaveNotifications(want); err != nil {
		t.Fatal(err)
	}
	if got, err := LoadNotifications(); err != nil || got != want {
		t.Errorf("read back %+v, %v", got, err)
	}
	cfg, err := NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.EnableTableRowCountMonitoring || cfg.DailyReport || cfg.DailyReportTime != "09:30" ||
		cfg.SlackWebhookURL != want.SlackWebhookURL || cfg.SlackChannel != "#sync" {
		t.Errorf("the process reads %+v", cfg)
	}
}

func TestTheWebhookIsEncryptedWhenThereIsAKey(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	t.Setenv("SYNC_CONFIG_KEY", base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))))
	keeper, err := secret.KeeperFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	previous := secret.Default
	secret.Default = keeper
	t.Cleanup(func() { secret.Default = previous })

	const webhook = "https://hooks.example.com/x"
	if err := SaveNotifications(Notifications{DailyReportTime: "00:05", SlackWebhookURL: webhook}); err != nil {
		t.Fatal(err)
	}
	if !secret.IsSealed(storedWebhook(t)) {
		t.Error("the webhook was stored in the clear")
	}
	if cfg, err := NewConfig(); err != nil || cfg.SlackWebhookURL != webhook {
		t.Errorf("the process reads %q, %v", cfg.SlackWebhookURL, err)
	}

	// Losing the key costs the notifications and not the replication.
	secret.Default = nil
	cfg, err := NewConfig()
	if err != nil {
		t.Fatalf("a webhook that cannot be read stopped the configuration: %v", err)
	}
	if cfg.SlackWebhookURL != "" {
		t.Errorf("an unreadable webhook came back as %q", cfg.SlackWebhookURL)
	}
}

func TestParseDailyReportTime(t *testing.T) {
	if hour, minute, err := ParseDailyReportTime(""); err != nil || hour != 0 || minute != 5 {
		t.Errorf("an unset time is %d:%d, %v", hour, minute, err)
	}
	if hour, minute, err := ParseDailyReportTime("23:59"); err != nil || hour != 23 || minute != 59 {
		t.Errorf("23:59 is %d:%d, %v", hour, minute, err)
	}
	for _, value := range []string{"24:00", "9", "09:60", "noon"} {
		if _, _, err := ParseDailyReportTime(value); err == nil {
			t.Errorf("%q was taken as a time", value)
		}
	}
}

func TestABackupReportIsClaimedOnce(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	claim := func(at time.Time) bool {
		t.Helper()
		mine, err := ClaimBackupReport(at)
		if err != nil {
			t.Fatal(err)
		}
		return mine
	}
	at := time.Now().Truncate(time.Second)
	if !claim(at) || claim(at) || claim(at.Add(-time.Hour)) || !claim(at.Add(24*time.Hour)) {
		t.Error("a report is not claimed exactly once")
	}

	// Saving the settings leaves out a report whose time has already passed.
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	if err := SaveNotifications(Notifications{BackupReport: true}); err != nil {
		t.Fatal(err)
	}
	if claim(at.Add(-time.Minute)) || !claim(at.Add(time.Minute)) {
		t.Error("saving did not mark the reports until now, and only those")
	}
}

func TestSavingAnotherSettingKeepsAReportThatIsDue(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	settings := Notifications{BackupReport: true, BackupReportTime: "07:00"}
	save := func() {
		t.Helper()
		if err := SaveNotifications(settings); err != nil {
			t.Fatal(err)
		}
	}
	save()
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE config_global SET backup_report_last = '2026-01-01 00:00:00'`); err != nil {
		t.Fatal(err)
	}

	due := time.Now().Add(-time.Minute)
	settings.SlackChannel = "#ops"
	save()
	if mine, err := ClaimBackupReport(due); err != nil || !mine {
		t.Errorf("a new channel dropped the report that was due: %v, %v", mine, err)
	}
}
