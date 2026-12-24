package config

import (
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"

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
	if before != (Notifications{DailyReport: true, DailyReportTime: DefaultDailyReportTime}) {
		t.Errorf("a new database holds %+v", before)
	}

	want := Notifications{RowCountMonitoring: true, DailyReport: false, DailyReportTime: "09:30",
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
