package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/httpx"
	"github.com/retail-ai-inc/sync/internal/platform/slack"
)

// The notification settings.
//
// An endpoint of their own rather than more fields of /settings: a PUT there
// replaces everything, so a console from before these fields existed would
// clear the webhook each time it saved.

type notificationsBody struct {
	RowCountMonitoring bool   `json:"rowCountMonitoring"`
	DailyReport        bool   `json:"dailyReport"`
	DailyReportTime    string `json:"dailyReportTime"`
	// Left out, these keep what is stored: UI v1.1 does not send them.
	BackupReport     *bool   `json:"backupReport"`
	BackupReportTime *string `json:"backupReportTime"`
	// SlackWebhookURL is answered as a mask, because a guest can read this and
	// the URL is all it takes to post to the channel. The mask sent back means
	// "the one already stored", and an empty string removes it.
	SlackWebhookURL string `json:"slackWebhookUrl"`
	SlackChannel    string `json:"slackChannel"`
}

func notificationsBodyOf(n config.Notifications) notificationsBody {
	body := notificationsBody{
		RowCountMonitoring: n.RowCountMonitoring,
		DailyReport:        n.DailyReport,
		DailyReportTime:    n.DailyReportTime,
		BackupReport:       &n.BackupReport,
		BackupReportTime:   &n.BackupReportTime,
		SlackWebhookURL:    n.SlackWebhookURL,
		SlackChannel:       n.SlackChannel,
	}
	if body.SlackWebhookURL != "" {
		body.SlackWebhookURL = httpx.RedactedPassword
	}
	return body
}

func refuseNotifications(w http.ResponseWriter, status int, message string) {
	writeStatus(w, status, map[string]interface{}{"success": false, "message": message})
}

// NotificationsHandler GET /api/settings/notifications
func NotificationsHandler(w http.ResponseWriter, r *http.Request) {
	stored, err := config.LoadNotifications()
	if err != nil {
		refuseNotifications(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeStatus(w, http.StatusOK, map[string]interface{}{
		"success": true, "data": notificationsBodyOf(stored),
	})
}

// UpdateNotificationsHandler PUT /api/settings/notifications
func UpdateNotificationsHandler(w http.ResponseWriter, r *http.Request) {
	var body notificationsBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		refuseNotifications(w, http.StatusBadRequest, "the body is not a notification settings object")
		return
	}

	// Read only when something of it is kept. A webhook that can no longer be
	// decrypted fails here, and sending a new one has to work then.
	var stored config.Notifications
	if body.BackupReport == nil || body.BackupReportTime == nil ||
		strings.TrimSpace(body.SlackWebhookURL) == httpx.RedactedPassword {
		var err error
		if stored, err = config.LoadNotifications(); err != nil {
			refuseNotifications(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	wanted := config.Notifications{
		RowCountMonitoring: body.RowCountMonitoring,
		DailyReport:        body.DailyReport,
		DailyReportTime:    strings.TrimSpace(body.DailyReportTime),
		BackupReport:       stored.BackupReport,
		BackupReportTime:   stored.BackupReportTime,
		SlackWebhookURL:    strings.TrimSpace(body.SlackWebhookURL),
		SlackChannel:       strings.TrimSpace(body.SlackChannel),
	}
	if wanted.DailyReportTime == "" {
		wanted.DailyReportTime = config.DefaultDailyReportTime
	}
	if body.BackupReport != nil {
		wanted.BackupReport = *body.BackupReport
	}
	if body.BackupReportTime != nil {
		if wanted.BackupReportTime = strings.TrimSpace(*body.BackupReportTime); wanted.BackupReportTime == "" {
			wanted.BackupReportTime = config.DefaultBackupReportTime
		}
	}
	for _, at := range []string{wanted.DailyReportTime, wanted.BackupReportTime} {
		if _, _, err := config.ParseDailyReportTime(at); err != nil {
			refuseNotifications(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if wanted.SlackWebhookURL == httpx.RedactedPassword {
		wanted.SlackWebhookURL = stored.SlackWebhookURL
	} else if problem := webhookProblem(wanted.SlackWebhookURL); problem != "" {
		refuseNotifications(w, http.StatusBadRequest, problem)
		return
	}
	if problem := channelProblem(wanted.SlackChannel); problem != "" {
		refuseNotifications(w, http.StatusBadRequest, problem)
		return
	}

	if err := config.SaveNotifications(wanted); err != nil {
		refuseNotifications(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeStatus(w, http.StatusOK, map[string]interface{}{
		"success": true, "data": notificationsBodyOf(wanted),
	})
}

// SendTestNotificationHandler POST /api/settings/notifications/test
//
// It sends one message with the webhook and the channel in the request, so that
// they can be tried before they are saved. The mask stands for the stored webhook.
// One that is not stored has to be Slack's own: this request goes out at once and
// its answer is shown, so any other address would let a caller read what only
// this server can reach.
func SendTestNotificationHandler(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SlackWebhookURL string `json:"slackWebhookUrl"`
		SlackChannel    string `json:"slackChannel"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		refuseNotifications(w, http.StatusBadRequest, "the body is not a webhook and a channel")
		return
	}
	sent, channel := strings.TrimSpace(body.SlackWebhookURL), strings.TrimSpace(body.SlackChannel)
	// Never the address as it was sent, only the stored one or one of Slack's.
	var webhook string
	path, isSlack := strings.CutPrefix(sent, slackHooks)
	switch {
	case sent == httpx.RedactedPassword:
		stored, err := config.LoadNotifications()
		if err != nil {
			refuseNotifications(w, http.StatusInternalServerError, err.Error())
			return
		}
		webhook = stored.SlackWebhookURL
	case isSlack:
		webhook = slackHooks + path
	case sent != "":
		refuseNotifications(w, http.StatusBadRequest, "save this webhook first: only one that starts with "+slackHooks+" can be tested before that")
		return
	}
	if webhook == "" {
		refuseNotifications(w, http.StatusBadRequest, "there is no webhook to send to")
		return
	}
	if problem := channelProblem(channel); problem != "" {
		refuseNotifications(w, http.StatusBadRequest, problem)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), testMessageTimeout)
	defer cancel()
	err := slack.NewSlackNotifier(webhook, channel, logrus.StandardLogger()).SendNotification(ctx,
		"Sync can post to this channel.", &slack.SlackNotificationOptions{
			AlertType: slack.SlackAlertGood,
			Title:     "✅ Test message",
		})
	if err != nil {
		refuseNotifications(w, http.StatusBadGateway, err.Error())
		return
	}
	writeStatus(w, http.StatusOK, map[string]interface{}{"success": true})
}

// slackHooks is where Slack takes the messages of a webhook.
const slackHooks = "https://hooks.slack.com/"

// testMessageTimeout is short because somebody is waiting for the answer.
const testMessageTimeout = 10 * time.Second

func webhookProblem(webhook string) string {
	if webhook != "" && !isWebhook(webhook) {
		return "the webhook is not an https URL"
	}
	return ""
}

func channelProblem(channel string) string {
	if channel != "" && !slackChannel.MatchString(channel) {
		return "the channel is not a Slack channel name or ID"
	}
	return ""
}

// slackChannel is a name, with or without its sigil, or an ID.
var slackChannel = regexp.MustCompile(`^[#@]?[\p{L}\p{M}\p{N}_.-]{1,80}$`)

func isWebhook(raw string) bool {
	parsed, err := url.Parse(raw)
	return err == nil && parsed.Scheme == "https" && parsed.Hostname() != "" && parsed.User == nil
}
