package config

import (
	"encoding/base64"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

func claimed(t *testing.T, at time.Time, lease time.Duration) (until time.Time, mine bool) {
	t.Helper()
	until, mine, err := ClaimBackupReport(at, lease)
	if err != nil {
		t.Fatal(err)
	}
	return until, mine
}

func TestABackupReportIsClaimedByOne(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	at := time.Now().Truncate(time.Second)
	until, first := claimed(t, at, time.Minute)
	if _, second := claimed(t, at, time.Minute); !first || second {
		t.Fatalf("claimed by the first %v, by the second %v", first, second)
	}
	if left := time.Until(until); left <= 0 || left > time.Minute {
		t.Errorf("a claim for a minute ends in %s", left)
	}

	// One that was given up, or that ran out, is free. The release of a claim
	// that ran out leaves the next one alone.
	if err := ReleaseBackupReport(until); err != nil {
		t.Fatal(err)
	}
	old, mine := claimed(t, at, 0)
	if !mine {
		t.Fatal("a claim that was given up still holds")
	}
	until, mine = claimed(t, at, time.Minute)
	if !mine {
		t.Fatal("a claim that ran out still holds")
	}
	if err := ReleaseBackupReport(old); err != nil {
		t.Fatal(err)
	}
	if _, mine := claimed(t, at, time.Minute); mine {
		t.Error("an old claim gave up the one after it")
	}

	// A delivery is final, and the next day has a report of its own.
	if err := FinishBackupReport(at, until); err != nil {
		t.Fatal(err)
	}
	if _, mine := claimed(t, at, time.Minute); mine {
		t.Error("a report that was delivered is claimed again")
	}
	if _, mine := claimed(t, at.Add(24*time.Hour), time.Minute); !mine {
		t.Error("the report of the next day is not to be had")
	}
}

// The time of the report may be moved while one is being sent, so the claim after
// it can be for another report.
func TestALateFinishLeavesTheNextClaimAlone(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	at := time.Now().Truncate(time.Second)
	moved := at.Add(5 * time.Minute)
	old, first := claimed(t, at, 0)
	until, second := claimed(t, moved, time.Minute)
	if !first || !second {
		t.Fatalf("claimed by the first %v, by the second %v", first, second)
	}

	if err := FinishBackupReport(at, old); err != nil {
		t.Fatal(err)
	}
	if _, third := claimed(t, moved, time.Minute); third {
		t.Fatal("a late finish gave up the claim after it")
	}

	// Its own finish does end it, and the delivery of the first is on record.
	if err := FinishBackupReport(moved, until); err != nil {
		t.Fatal(err)
	}
	if _, mine := claimed(t, moved, time.Minute); mine {
		t.Error("a report that was delivered is claimed again")
	}
	if _, mine := claimed(t, moved.Add(24*time.Hour), time.Minute); !mine {
		t.Error("a finish did not end its own claim")
	}
}

// A late finish still counts as a delivery.
func TestALateFinishIsRecorded(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	at := time.Now().Truncate(time.Second)
	old, _ := claimed(t, at, 0)
	next, _ := claimed(t, at, time.Minute)
	if err := FinishBackupReport(at, old); err != nil {
		t.Fatal(err)
	}
	if err := ReleaseBackupReport(next); err != nil {
		t.Fatal(err)
	}
	if _, mine := claimed(t, at, time.Minute); mine {
		t.Error("a report that was delivered late is claimed again")
	}
}

// A process that found nothing to send, and whose claim then ran out, does not
// speak for the one that holds the report now.
func TestOnlyTheHolderSkipsAReport(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	at := time.Now().Truncate(time.Second)
	old, _ := claimed(t, at, 0)
	next, _ := claimed(t, at, time.Minute)
	if err := SkipBackupReport(at, old); err != nil {
		t.Fatal(err)
	}
	if _, mine := claimed(t, at, time.Minute); mine {
		t.Fatal("a late skip gave up the claim after it")
	}
	// The holder could not send it, and tries again.
	if err := ReleaseBackupReport(next); err != nil {
		t.Fatal(err)
	}
	until, mine := claimed(t, at, time.Minute)
	if !mine {
		t.Fatal("a late skip took the report from the holder")
	}

	if err := SkipBackupReport(at, until); err != nil {
		t.Fatal(err)
	}
	if _, mine := claimed(t, at, time.Minute); mine {
		t.Error("a report that was skipped is claimed again")
	}
	if _, mine := claimed(t, at.Add(24*time.Hour), time.Minute); !mine {
		t.Error("a skip did not end its own claim")
	}
}

func TestOneOfManyClaimsTheBackupReport(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	at := time.Now()
	var (
		workers sync.WaitGroup
		won     atomic.Int32
	)
	for range 8 {
		workers.Go(func() {
			_, mine, err := ClaimBackupReport(at, time.Minute)
			if err != nil {
				t.Error(err)
			}
			if mine {
				won.Add(1)
			}
		})
	}
	workers.Wait()
	if won.Load() != 1 {
		t.Errorf("%d workers claimed the report", won.Load())
	}
}

func TestSavingLeavesOutTheReportsUntilNow(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "sync.db"))
	at := time.Now().Truncate(time.Second)
	if err := SaveNotifications(Notifications{BackupReport: true}); err != nil {
		t.Fatal(err)
	}
	if _, mine := claimed(t, at.Add(-time.Minute), time.Minute); mine {
		t.Error("a report from before the change is to be sent")
	}
	if _, mine := claimed(t, at.Add(time.Minute), time.Minute); !mine {
		t.Error("a report from after the change is not to be sent")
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
	if _, mine := claimed(t, due, time.Minute); !mine {
		t.Error("a new channel dropped the report that was due")
	}
}
