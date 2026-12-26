package httpapi

import (
	"encoding/base64"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/httpx"
	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"github.com/retail-ai-inc/sync/internal/platform/slack/slacktest"
	"github.com/retail-ai-inc/sync/internal/platform/sqlite"
)

const notificationsPath = "/settings/notifications"

func TestTheWebhookIsNeverAnswered(t *testing.T) {
	admin, guest := withUsers(t)
	const webhook = "https://hooks.slack.com/services/T0/B0/secret"

	saved := call(t, http.MethodPut, notificationsPath, `{"rowCountMonitoring":true,"dailyReportTime":"09:30",
		"slackWebhookUrl":"`+webhook+`","slackChannel":"#sync"}`, admin)
	if saved.Code != http.StatusOK {
		t.Fatalf("PUT = %d: %s", saved.Code, saved.Body)
	}
	read := call(t, http.MethodGet, notificationsPath, "", guest)
	for _, answer := range []string{saved.Body.String(), read.Body.String()} {
		if strings.Contains(answer, "secret") || !strings.Contains(answer, httpx.RedactedPassword) {
			t.Errorf("the webhook is not masked: %s", answer)
		}
	}

	// The mask means the stored one, and an empty string removes it.
	for _, step := range []struct{ sent, want string }{{httpx.RedactedPassword, webhook}, {"", ""}} {
		if rec := call(t, http.MethodPut, notificationsPath,
			`{"dailyReportTime":"10:00","slackWebhookUrl":"`+step.sent+`"}`, admin); rec.Code != http.StatusOK {
			t.Fatalf("PUT = %d: %s", rec.Code, rec.Body)
		}
		if got, err := config.LoadNotifications(); err != nil || got.SlackWebhookURL != step.want {
			t.Errorf("after sending %q the webhook is %q, %v", step.sent, got.SlackWebhookURL, err)
		}
	}
}

// The page has to open, and to take a new webhook, when the key was lost.
func TestAWebhookThatCannotBeReadIsReplaced(t *testing.T) {
	admin, _ := withUsers(t)
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	t.Setenv("SYNC_CONFIG_KEY", base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))))
	keeper, err := secret.KeeperFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := keeper.Seal(slacktest.Webhook)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE config_global SET slackWebhookURL = ?, backup_report_enabled = 1`, sealed); err != nil {
		t.Fatal(err)
	}

	if rec := call(t, http.MethodGet, notificationsPath, "", admin); rec.Code != http.StatusOK ||
		!strings.Contains(rec.Body.String(), httpx.RedactedPassword) {
		t.Errorf("GET = %d: %s", rec.Code, rec.Body)
	}
	if rec := call(t, http.MethodPut, notificationsPath, `{"slackWebhookUrl":"`+httpx.RedactedPassword+`"}`, admin); rec.Code != http.StatusInternalServerError {
		t.Errorf("keeping it, PUT = %d: %s", rec.Code, rec.Body)
	}
	const replacement = "https://hooks.slack.com/services/T0/B0/new"
	if rec := call(t, http.MethodPut, notificationsPath, `{"slackWebhookUrl":"`+replacement+`"}`, admin); rec.Code != http.StatusOK {
		t.Errorf("replacing it, PUT = %d: %s", rec.Code, rec.Body)
	}
	if got, err := config.LoadNotifications(); err != nil || got.SlackWebhookURL != replacement || !got.BackupReport {
		t.Errorf("the settings are %+v, %v", got, err)
	}
}

func TestNotificationsThatCannotWorkAreRefused(t *testing.T) {
	admin, _ := withUsers(t)
	for name, body := range map[string]string{
		"time":        `{"dailyReportTime":"25:00"}`,
		"backup time": `{"backupReportTime":"7am"}`,
		"plain http":  `{"slackWebhookUrl":"http://hooks.slack.com/x"}`,
		"other host":  `{"slackWebhookUrl":"https://hooks.example.com/x"}`,
		"not a URL":   `{"slackWebhookUrl":"-o/tmp/x"}`,
		"channel":     `{"slackChannel":"#a\",\"x\":\"b"}`,
		"not JSON":    `nope`,
		"wrong types": `{"rowCountMonitoring":"yes"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if rec := call(t, http.MethodPut, notificationsPath, body, admin); rec.Code != http.StatusBadRequest {
				t.Errorf("PUT = %d: %s", rec.Code, rec.Body)
			}
		})
	}
	if got, err := config.LoadNotifications(); err != nil || got != (config.Notifications{DailyReport: true, DailyReportTime: "00:05",
		BackupReportTime: "07:00"}) {
		t.Errorf("a refused change was stored: %+v, %v", got, err)
	}
}

// A console from before these settings existed saves /settings without them.
func TestSavingTheReplicationSettingsLeavesTheNotificationsAlone(t *testing.T) {
	admin, _ := withUsers(t)
	want := config.Notifications{RowCountMonitoring: true, DailyReportTime: "09:30",
		BackupReport: true, BackupReportTime: "08:00", SlackWebhookURL: "https://hooks.example.com/x", SlackChannel: "#sync"}
	if err := config.SaveNotifications(want); err != nil {
		t.Fatal(err)
	}
	if rec := call(t, http.MethodPut, "/settings", `{"batchMaxEvents":5}`, admin); rec.Code != http.StatusOK {
		t.Fatalf("PUT /settings = %d: %s", rec.Code, rec.Body)
	}
	if got, err := config.LoadNotifications(); err != nil || got != want {
		t.Errorf("the notifications are now %+v, %v", got, err)
	}
}

// UI v1.1 saves the notification settings without the backup report.
func TestAnOlderConsoleLeavesTheBackupReportAlone(t *testing.T) {
	admin, _ := withUsers(t)
	for _, body := range []string{`{"backupReport":true,"backupReportTime":"08:30"}`, `{"dailyReportTime":"10:00"}`} {
		if rec := call(t, http.MethodPut, notificationsPath, body, admin); rec.Code != http.StatusOK {
			t.Fatalf("PUT = %d: %s", rec.Code, rec.Body)
		}
		if got, err := config.LoadNotifications(); err != nil || !got.BackupReport || got.BackupReportTime != "08:30" {
			t.Errorf("after %s the settings are %+v, %v", body, got, err)
		}
	}
	if rec := call(t, http.MethodPut, notificationsPath, `{"backupReport":false}`, admin); rec.Code != http.StatusOK {
		t.Fatalf("PUT = %d: %s", rec.Code, rec.Body)
	}
	if got, err := config.LoadNotifications(); err != nil || got.BackupReport {
		t.Errorf("the report was not turned off: %+v, %v", got, err)
	}
}

func TestATestMessageUsesTheStoredWebhookAndTheChannelSent(t *testing.T) {
	admin, _ := withUsers(t)
	status, posted, location := http.StatusOK, "", ""
	answer := "channel_not_found"
	slacktest.Serve(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		posted = string(body)
		if location != "" {
			w.Header().Set("Location", location)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(answer))
	})
	stored := config.Notifications{DailyReportTime: "00:05", BackupReportTime: "07:00",
		SlackWebhookURL: slacktest.Webhook, SlackChannel: "#stored"}
	if err := config.SaveNotifications(stored); err != nil {
		t.Fatal(err)
	}

	const path, body = notificationsPath + "/test", `{"slackWebhookUrl":"` + httpx.RedactedPassword + `","slackChannel":"#typed"}`
	if rec := call(t, http.MethodPost, path, body, admin); rec.Code != http.StatusOK || !strings.Contains(posted, "#typed") {
		t.Errorf("POST = %d: %s, and Slack was sent %s", rec.Code, rec.Body, posted)
	}
	status = http.StatusNotFound
	if rec := call(t, http.MethodPost, path, body, admin); rec.Code != http.StatusBadGateway ||
		!strings.Contains(rec.Body.String(), "channel_not_found") {
		t.Errorf("for a message Slack refused, POST = %d: %s", rec.Code, rec.Body)
	}
	answer = "cannot POST " + slacktest.Webhook
	if rec := call(t, http.MethodPost, path, body, admin); rec.Code != http.StatusBadGateway ||
		!strings.Contains(rec.Body.String(), "404 Not Found") || strings.Contains(rec.Body.String(), "SYNTHETIC") {
		t.Errorf("for an answer that quotes the webhook, POST = %d: %s", rec.Code, rec.Body)
	}
	status, location = http.StatusFound, "https://hooks.slack.com:bad/services/T0/B0/SYNTHETIC"
	if rec := call(t, http.MethodPost, path, body, admin); rec.Code != http.StatusBadGateway ||
		!strings.Contains(rec.Body.String(), "could not be read") || strings.Contains(rec.Body.String(), "SYNTHETIC") {
		t.Errorf("for a redirect that cannot be read, POST = %d: %s", rec.Code, rec.Body)
	}
	if got, err := config.LoadNotifications(); err != nil || got != stored {
		t.Errorf("the test changed the settings to %+v, %v", got, err)
	}
}

func TestATestMessageThatCannotBeSentIsRefused(t *testing.T) {
	admin, _ := withUsers(t)
	for name, body := range map[string]string{
		"no webhook":     `{}`,
		"nothing stored": `{"slackWebhookUrl":"` + httpx.RedactedPassword + `"}`,
		"plain http":     `{"slackWebhookUrl":"http://hooks.example.com/x"}`,
		"another host":   `{"slackWebhookUrl":"https://hooks.example.com/x"}`,
		"a longer host":  `{"slackWebhookUrl":"https://hooks.slack.com.example.com/x"}`,
		"a user name":    `{"slackWebhookUrl":"https://hooks.slack.com@example.com/x"}`,
		"channel":        `{"slackWebhookUrl":"https://hooks.slack.com/x","slackChannel":"a b"}`,
		"not JSON":       `nope`,
	} {
		t.Run(name, func(t *testing.T) {
			if rec := call(t, http.MethodPost, notificationsPath+"/test", body, admin); rec.Code != http.StatusBadRequest {
				t.Errorf("POST = %d: %s", rec.Code, rec.Body)
			}
		})
	}
}

// One stored before only Slack's were accepted is not used either, and neither
// is where Slack's address redirects to.
func TestATestMessageStaysWithSlack(t *testing.T) {
	admin, _ := withUsers(t)
	asked := 0
	slacktest.Serve(t, func(w http.ResponseWriter, r *http.Request) {
		asked++
		http.Redirect(w, r, "https://hooks.slack.com/elsewhere", http.StatusTemporaryRedirect)
	})
	for _, tc := range []struct {
		stored        string
		status, asked int
	}{
		{"https://internal.example.com/x", http.StatusBadRequest, 0},
		{slacktest.Webhook, http.StatusBadGateway, 1},
	} {
		if err := config.SaveNotifications(config.Notifications{DailyReportTime: "00:05", BackupReportTime: "07:00",
			SlackWebhookURL: tc.stored}); err != nil {
			t.Fatal(err)
		}
		rec := call(t, http.MethodPost, notificationsPath+"/test", `{"slackWebhookUrl":"`+httpx.RedactedPassword+`"}`, admin)
		if rec.Code != tc.status || asked != tc.asked {
			t.Errorf("with %s stored, POST = %d after %d requests: %s", tc.stored, rec.Code, asked, rec.Body)
		}
	}
}
