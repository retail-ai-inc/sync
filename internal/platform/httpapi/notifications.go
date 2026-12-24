package httpapi

import (
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/httpx"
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
	if wanted.SlackChannel != "" && !slackChannel.MatchString(wanted.SlackChannel) {
		refuseNotifications(w, http.StatusBadRequest, "the channel is not a Slack channel name or ID")
		return
	}
	switch wanted.SlackWebhookURL {
	case "":
	case httpx.RedactedPassword:
		wanted.SlackWebhookURL = stored.SlackWebhookURL
	default:
		if !isWebhook(wanted.SlackWebhookURL) {
			refuseNotifications(w, http.StatusBadRequest, "the webhook is not an https URL")
			return
		}
	}

	if err := config.SaveNotifications(wanted); err != nil {
		refuseNotifications(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeStatus(w, http.StatusOK, map[string]interface{}{
		"success": true, "data": notificationsBodyOf(wanted),
	})
}

// slackChannel is a name, with or without its sigil, or an ID. cloudbuild.sh
// puts the value into a JSON document as it is, so nothing else is let through.
var slackChannel = regexp.MustCompile(`^[#@]?[\p{L}\p{M}\p{N}_.-]{1,80}$`)

func isWebhook(raw string) bool {
	parsed, err := url.Parse(raw)
	return err == nil && parsed.Scheme == "https" && parsed.Hostname() != "" && parsed.User == nil
}
