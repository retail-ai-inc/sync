package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

type fakeConfig struct {
	webhook string
	channel string
}

func (f fakeConfig) GetSlackWebhookURL() string { return f.webhook }
func (f fakeConfig) GetSlackChannel() string    { return f.channel }

func TestFormatFileSize(t *testing.T) {
	tests := []struct {
		size int64
		want string
	}{
		{0, "0 B"},
		{1, "1 B"},
		{1023, "1023 B"},
		{1024, "1.0 KB"},
		{1536, "1.5 KB"},
		{1024 * 1024, "1.0 MB"},
		{1024 * 1024 * 1024, "1.0 GB"},
		{1024 * 1024 * 1024 * 1024, "1.0 TB"},
		{5 * 1024 * 1024 * 1024 * 1024 * 1024, "5.0 PB"},
	}

	for _, tc := range tests {
		if got := FormatFileSize(tc.size); got != tc.want {
			t.Errorf("FormatFileSize(%d) = %q, want %q", tc.size, got, tc.want)
		}
	}
}

func TestFormatRows(t *testing.T) {
	for n, want := range map[int64]string{0: "0 rows", 1: "1 row", 1200: "1,200 rows"} {
		if got := FormatRows(n); got != want {
			t.Errorf("FormatRows(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestFormatCount(t *testing.T) {
	for n, want := range map[int64]string{0: "0", 999: "999", 1000: "1,000", 1234567: "1,234,567"} {
		if got := FormatCount(n); got != want {
			t.Errorf("FormatCount(%d) = %q, want %q", n, got, want)
		}
	}
}

// A negative size is smaller than the unit, so it is reported in bytes rather
// than rejected.
func TestFormatFileSizeOnANegativeSize(t *testing.T) {
	if got := FormatFileSize(-1); got != "-1 B" {
		t.Errorf("FormatFileSize(-1) = %q, want %q", got, "-1 B")
	}
}

func TestNewSlackNotifierFromConfig(t *testing.T) {
	n := NewSlackNotifierFromConfig(fakeConfig{webhook: "https://hooks.example/x", channel: "#ops"}, quietLogger())

	if n.webhookURL != "https://hooks.example/x" || n.channel != "#ops" {
		t.Errorf("webhookURL = %q, channel = %q", n.webhookURL, n.channel)
	}
	if n.username != "Sync" {
		t.Errorf("username = %q, want Sync", n.username)
	}
}

func TestNewSlackNotifierFromConfigWithFieldLogger(t *testing.T) {
	src := logrus.New()
	src.SetOutput(io.Discard)
	src.SetLevel(logrus.WarnLevel)

	n := NewSlackNotifierFromConfigWithFieldLogger(fakeConfig{webhook: "w", channel: "c"}, src)

	if n.logger == nil {
		t.Fatal("logger is nil")
	}
	if n.logger.GetLevel() != logrus.WarnLevel {
		t.Errorf("level = %v, want %v", n.logger.GetLevel(), logrus.WarnLevel)
	}
}

func TestIsConfigured(t *testing.T) {
	tests := []struct {
		name    string
		webhook string
		channel string
		want    bool
	}{
		{"both set", "https://hooks.example/x", "#ops", true},
		{"no webhook", "", "#ops", false},
		// A webhook carries its own default channel, so one is enough.
		{"no channel", "https://hooks.example/x", "", true},
		{"neither", "", "", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := NewSlackNotifier(tc.webhook, tc.channel, quietLogger())
			if got := n.IsConfigured(); got != tc.want {
				t.Errorf("IsConfigured() = %v, want %v", got, tc.want)
			}
		})
	}
}

// posts answers what reaches a webhook that accepts everything.
func posts(t *testing.T) (url string, sent *[]map[string]interface{}) {
	t.Helper()
	sent = &[]map[string]interface{}{}
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var payload map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("the webhook was sent something that is not JSON: %v", err)
		}
		*sent = append(*sent, payload)
	}))
	t.Cleanup(server.Close)
	return server.URL, sent
}

func attachment(t *testing.T, payload map[string]interface{}) map[string]interface{} {
	t.Helper()
	all, _ := payload["attachments"].([]interface{})
	if len(all) != 1 {
		t.Fatalf("the payload has %d attachments: %#v", len(all), payload)
	}
	return all[0].(map[string]interface{})
}

// Through cloudbuild.sh, each of these characters broke the request or was
// read as markup.
func TestAMessageArrivesOnceAndAsItIs(t *testing.T) {
	url, sent := posts(t)
	const message = "❌ replication failed\nError: dial \"db\" \\x ?a=1&b=<nil> 100% a+b `id` $HOME"

	n := NewSlackNotifier(url, "#ops", quietLogger())
	err := n.SendNotification(context.Background(), message, &SlackNotificationOptions{
		AlertType: SlackAlertDanger, BranchName: "main", Trigger: "sync", CommitURL: "https://example/commit",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(*sent) != 1 {
		t.Fatalf("sent %d messages, want one", len(*sent))
	}
	payload := (*sent)[0]
	if _, repeated := payload["text"]; repeated {
		t.Error("the message is sent beside the attachment too, so Slack shows it twice")
	}
	if payload["channel"] != "#ops" || payload["username"] != "Sync" {
		t.Errorf("posted %#v", payload)
	}
	got := attachment(t, payload)
	want := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(message)
	if got["text"] != want || got["fallback"] != message || got["color"] != "danger" {
		t.Errorf("the attachment is %#v", got)
	}
	if fields, _ := got["fields"].([]interface{}); len(fields) != 3 {
		t.Errorf("the fields are %#v", got["fields"])
	}
}

func TestNamesAreShownInBoldOnRequest(t *testing.T) {
	url, sent := posts(t)
	message := "❌ " + Bold("a*b") + ": 1 < 2"
	for _, bold := range []bool{true, false} {
		if err := NewSlackNotifier(url, "", quietLogger()).SendNotification(context.Background(), message,
			&SlackNotificationOptions{Title: "Report", Bold: bold}); err != nil {
			t.Fatal(err)
		}
	}
	marked, literal := attachment(t, (*sent)[0]), attachment(t, (*sent)[1])
	if marked["text"] != "❌ *ab*: 1 &lt; 2" || marked["fallback"] != "Report\n❌ ab: 1 < 2" || marked["mrkdwn_in"] == nil {
		t.Errorf("in bold the attachment is %#v", marked)
	}
	if literal["fallback"] != "Report\n"+message || literal["mrkdwn_in"] != nil {
		t.Errorf("without it the attachment is %#v", literal)
	}
}

// TestAnAlertThatCouldNotBeSentIsReported is the other half: an alert nobody
// received must not read as one that was sent.
func TestAnAlertThatCouldNotBeSentIsReported(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("invalid_token"))
	}))
	t.Cleanup(server.Close)

	n := NewSlackNotifier(server.URL, "#ops", quietLogger())

	err := n.SendNotification(context.Background(), "the tokyo cluster is down", nil)
	if err == nil {
		t.Fatal("SendNotification = nil for an alert Slack refused")
	}
	if !strings.Contains(err.Error(), "invalid_token") {
		t.Errorf("err = %v, want it to carry what Slack said", err)
	}
}

func TestNoWebhookIsNotAFailure(t *testing.T) {
	n := NewSlackNotifier("", "", quietLogger())
	if err := n.SendNotification(context.Background(), "anything", nil); err != nil {
		t.Errorf("SendNotification = %v with no webhook configured", err)
	}
}

func TestSendHelpersFormatTheirMessages(t *testing.T) {
	url, sent := posts(t)
	n := NewSlackNotifier(url, "c", quietLogger())

	cases := []struct {
		name string
		call func() error
		want string
	}{
		{"success", func() error { return n.SendSuccess(context.Background(), "backup", "12 tables") }, "✅ backup completed successfully"},
		{"warning", func() error { return n.SendWarning(context.Background(), "replication", "lag 40s") }, "⚠️ replication"},
		{"error", func() error { return n.SendError(context.Background(), "replication", "diverged") }, "❌ replication"},
		{"sync status", func() error {
			return n.SendSyncStatus(context.Background(), "MySQL", "tokyo", "osaka", 1200, 3*time.Second)
		}, "🔄 MySQL Sync Completed"},
		{"backup status", func() error {
			return n.SendBackupStatus(context.Background(), "MongoDB", "orders", "orders.json", 3*1024*1024)
		}, "Size: 3.0 MB"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err != nil {
				t.Fatalf("call: %v", err)
			}
			if text, _ := attachment(t, (*sent)[len(*sent)-1])["text"].(string); !strings.Contains(text, tc.want) {
				t.Errorf("message does not contain %q (got: %q)", tc.want, text)
			}
		})
	}
}

// The errors of net/http quote the address, and this one is a credential.
func TestTheWebhookIsNotInAnError(t *testing.T) {
	var out bytes.Buffer
	log := logrus.New()
	log.SetOutput(&out)
	for _, webhook := range []string{"https://127.0.0.1:1/services/SECRET", "https://host/\x7fSECRET"} {
		err := NewSlackNotifier(webhook, "", log).SendNotification(context.Background(), "hello", nil)
		if err == nil || strings.Contains(err.Error()+out.String(), "SECRET") {
			t.Errorf("the error is %v, the log %s", err, out.String())
		}
	}
}
