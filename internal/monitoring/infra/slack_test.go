package infra

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/slack/slacktest"
	"github.com/sirupsen/logrus"
)

// syncBuffer collects log output that is written from another goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureBackgroundLog() (*logrus.Logger, *syncBuffer) {
	out := &syncBuffer{}
	logger := logrus.New()
	logger.SetOutput(out)
	logger.SetLevel(logrus.DebugLevel)
	return logger, out
}

// awaitLog waits for a line to appear.
func awaitLog(t *testing.T, out *syncBuffer, want string) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for {
		if strings.Contains(out.String(), want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("output = %q, want it to carry %q", out.String(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// webhook stands in for Slack.
func webhook(t *testing.T) (url string, posted <-chan map[string]interface{}) {
	t.Helper()

	bodies := make(chan map[string]interface{}, 4)
	slacktest.Serve(t, func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var payload map[string]interface{}
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Errorf("the posted body is not JSON: %v (%s)", err, raw)
		}
		select {
		case bodies <- payload:
		default:
		}
		w.WriteHeader(http.StatusOK)
	})
	return slacktest.Webhook, bodies
}

func awaitPost(t *testing.T, posted <-chan map[string]interface{}) map[string]interface{} {
	t.Helper()

	select {
	case payload := <-posted:
		return payload
	case <-time.After(10 * time.Second):
		t.Fatal("no notification reached the webhook")
		return nil
	}
}

// colour reports the alert colour of the first attachment, which is what makes a
// difference look different from an agreement in the channel.
func colour(t *testing.T, payload map[string]interface{}) string {
	t.Helper()

	attachments, ok := payload["attachments"].([]interface{})
	if !ok || len(attachments) == 0 {
		t.Fatalf("payload has no attachments: %+v", payload)
	}
	first, ok := attachments[0].(map[string]interface{})
	if !ok {
		t.Fatalf("attachment is not an object: %+v", attachments[0])
	}
	value, _ := first["color"].(string)
	return value
}

var reportedDay = time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC)

func dailyCount(table string, source, target int64) DailyCount {
	return DailyCount{TaskID: 7, Source: "shop." + table, Target: "dr." + table, SourceCount: source, TargetCount: target}
}

// One message used to be sent per table, and none for a table that could not be
// counted.
func TestTheDailyReportIsOneMessage(t *testing.T) {
	logger, out := captureBackgroundLog()
	url, posted := webhook(t)
	seedGlobalConfig(t, url, "")

	SendDailyReport(context.Background(), reportedDay, []DailyCount{
		dailyCount("users", 5, 5), dailyCount("broken", 5, -1), dailyCount("orders", 12480, 11480), dailyCount("items", 0, 0),
		dailyCount("visits", 5, 6),
	}, logger)

	payload := awaitPost(t, posted)
	shown := payload["attachments"].([]interface{})[0].(map[string]interface{})
	const want = "2 of 5 tables match\n" +
		"❌ *shop.orders*: 1,000 rows missing\n❌ *shop.visits*: 1 row extra\n" +
		"❔ *shop.broken*: could not be counted"
	if shown["title"] != "⚠️ Daily summary · Aug 21" || shown["text"] != want {
		t.Errorf("sent %q: %q, want %q", shown["title"], shown["text"], want)
	}
	if got := colour(t, payload); got != "warning" {
		t.Errorf("colour = %q, want warning", got)
	}
	if _, present := payload["channel"]; present {
		t.Error("a channel was sent although none is configured, which overrides the webhook's own")
	}
	if len(posted) != 0 {
		t.Error("more than one message was sent")
	}
	awaitLog(t, out, "sent to Slack")
}

func TestADayOnWhichEverythingMatchesIsReportedAsGood(t *testing.T) {
	title, message, alert := dailyReport(reportedDay, []DailyCount{dailyCount("users", 5, 5)})
	if alert != "good" || title != "✅ Daily summary · Aug 21" || message != "1 of 1 tables match" {
		t.Errorf("reported as %s: %q", alert, message)
	}
}

func TestTablesOfTheSameNameAreToldApartByTheirTask(t *testing.T) {
	other := dailyCount("orders", 5, 5)
	other.TaskID = 8
	_, message, _ := dailyReport(reportedDay, []DailyCount{dailyCount("orders", 3, 2), other})
	if !strings.HasSuffix(message, "\n❌ *shop.orders* (task 7): 1 row missing") {
		t.Errorf("message = %q", message)
	}
}

func TestALongReportIsCutShort(t *testing.T) {
	counts := make([]DailyCount, dailyReportLines+3)
	for i := range counts {
		counts[i] = dailyCount("orders", 2, 1)
	}
	_, message, _ := dailyReport(reportedDay, counts)
	if got := strings.Count(message, "❌"); got != dailyReportLines {
		t.Errorf("%d tables are listed, want %d", got, dailyReportLines)
	}
	if !strings.Contains(message, "and 3 more") {
		t.Errorf("message = %q, want the total and what was left out", message)
	}
}

func TestTheDailyReportCanBeTurnedOff(t *testing.T) {
	logger, out := captureBackgroundLog()
	url, posted := webhook(t)
	seedGlobalConfig(t, url, "#dr")
	if err := config.SaveNotifications(config.Notifications{
		RowCountMonitoring: true, DailyReportTime: "00:05", SlackWebhookURL: url,
	}); err != nil {
		t.Fatal(err)
	}

	SendDailyReport(context.Background(), reportedDay, []DailyCount{dailyCount("orders", 100, 90)}, logger)
	if len(posted) != 0 {
		t.Error("a report was sent although it is turned off")
	}
	awaitLog(t, out, "turned off")
}

// TestAWebhookThatRefusesIsReported records that a notifier which cannot
// deliver says so.
func TestAWebhookThatRefusesIsReported(t *testing.T) {
	logger, out := captureBackgroundLog()

	slacktest.Serve(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no such hook", http.StatusNotFound)
	})
	seedGlobalConfig(t, slacktest.Webhook, "#dr")

	SendDailyReport(context.Background(), reportedDay, []DailyCount{dailyCount("orders", 100, 90)}, logger)

	awaitLog(t, out, "Failed to send the daily report")
}

func TestATaskThatCannotConnectNamesItsTables(t *testing.T) {
	logger, _ := captureBackgroundLog()
	// A mapping may leave the target's name out when it is the same.
	table := func(name, operator string) config.TableMapping {
		return config.TableMapping{SourceTable: name, CountQuery: map[string]interface{}{
			"conditions": []map[string]interface{}{{"field": "created_at", "operator": operator, "value": "daily"}}}}
	}
	counts := LogYesterdayMongoDBVolume(context.Background(), config.SyncConfig{
		ID: 3, Type: "mongodb", SourceConnection: "mongodb://127.0.0.1:1/shop", TargetConnection: "nonsense://h/dr",
		Mappings: []config.DatabaseMapping{{Tables: []config.TableMapping{table("orders", "dateRange"), table("users", "=")}}},
	}, logger, reportedDay, reportedDay)
	if len(counts) != 1 || counts[0].Source != "shop.orders" || !strings.HasSuffix(counts[0].Target, ".orders") ||
		!counts[0].failed() {
		t.Errorf("reported %+v, want the one table that has a date condition", counts)
	}
}

func TestAMySQLToMongoDBTaskThatCannotConnectNamesItsTables(t *testing.T) {
	logger, _ := captureBackgroundLog()
	table := func(name, operator string) config.TableMapping {
		return config.TableMapping{SourceTable: name, TargetTable: name, CountQuery: map[string]interface{}{
			"conditions": []map[string]interface{}{{"field": "created_at", "operator": operator, "value": "daily"}}}}
	}
	mappings := []config.DatabaseMapping{{Tables: []config.TableMapping{table("orders", "dateRange"), table("users", "=")}}}
	// A mapping may leave the target's name out when it is the same.
	mappings[0].Tables[0].TargetTable = ""
	for name, sc := range map[string]config.SyncConfig{
		"source": {SourceConnection: "nonsense", TargetConnection: "mongodb://127.0.0.1:1/dr"},
		"target": {SourceConnection: "u:p@tcp(127.0.0.1:1)/shop", TargetConnection: "nonsense://h/dr"},
	} {
		sc.ID, sc.Type, sc.Mappings = 3, "mysql-mongodb", mappings
		counts := LogYesterdayMySQLToMongoDBVolume(context.Background(), sc, logger, reportedDay, reportedDay)
		if len(counts) != 1 || !strings.HasSuffix(counts[0].Source, ".orders") ||
			!strings.HasSuffix(counts[0].Target, ".orders") || !counts[0].failed() {
			t.Errorf("%s: reported %+v, want the one table that has a date condition", name, counts)
		}
	}
}
