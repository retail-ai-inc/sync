package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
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
	unreadable := errors.Is(err, config.ErrWebhookUnreadable)
	if err != nil && !unreadable {
		refuseNotifications(w, http.StatusInternalServerError, err.Error())
		return
	}
	body := notificationsBodyOf(stored)
	if unreadable {
		// There is one, and this page is where it is replaced.
		logrus.Warnf("[Settings] %v", err)
		body.SlackWebhookURL = httpx.RedactedPassword
	}
	writeStatus(w, http.StatusOK, map[string]interface{}{"success": true, "data": body})
}

// UpdateNotificationsHandler PUT /api/settings/notifications
func UpdateNotificationsHandler(w http.ResponseWriter, r *http.Request) {
	var body notificationsBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		refuseNotifications(w, http.StatusBadRequest, "the body is not a notification settings object")
		return
	}

	// A webhook that can no longer be decrypted cannot be kept, and sending a new
	// one has to work then.
	keepsWebhook := strings.TrimSpace(body.SlackWebhookURL) == httpx.RedactedPassword
	stored, err := config.LoadNotifications()
	if err != nil && (keepsWebhook || !errors.Is(err, config.ErrWebhookUnreadable)) {
		refuseNotifications(w, http.StatusInternalServerError, err.Error())
		return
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
	if keepsWebhook {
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
// Either has to be Slack's own, see slack.CheckWebhook.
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
	path, isSlack := strings.CutPrefix(sent, slack.WebhookPrefix)
	switch {
	case sent == httpx.RedactedPassword:
		stored, err := config.LoadNotifications()
		if err != nil {
			refuseNotifications(w, http.StatusInternalServerError, err.Error())
			return
		}
		webhook = stored.SlackWebhookURL
	case isSlack:
		webhook = slack.WebhookPrefix + path
	case sent != "":
		refuseNotifications(w, http.StatusBadRequest, slack.ErrNotSlack.Error())
		return
	}
	if webhook == "" {
		refuseNotifications(w, http.StatusBadRequest, "there is no webhook to send to")
		return
	}
	if problem := webhookProblem(webhook); problem != "" {
		refuseNotifications(w, http.StatusBadRequest, problem)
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

// testMessageTimeout is short because somebody is waiting for the answer.
const testMessageTimeout = 10 * time.Second

func webhookProblem(webhook string) string {
	if webhook == "" {
		return ""
	}
	if err := slack.CheckWebhook(webhook); err != nil {
		return err.Error()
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
