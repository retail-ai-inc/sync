package slack

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
)

type SlackNotifier struct {
	webhookURL string
	channel    string
	username   string
	logger     *logrus.Logger
}

type SlackAlertType string

const (
	SlackAlertGood    SlackAlertType = "good"    // Green color for success
	SlackAlertWarning SlackAlertType = "warning" // Yellow color for warnings
	SlackAlertDanger  SlackAlertType = "danger"  // Red color for errors
)

type SlackNotificationOptions struct {
	// Title is shown in bold above the message.
	Title     string
	AlertType SlackAlertType
	// Bold shows what Bold marked in the message in bold. Without it Slack may
	// take a message literally.
	Bold        bool
	BranchName  string
	Trigger     string
	CommitURL   string
	ExtraFields map[string]string
}

func NewSlackNotifier(webhookURL, channel string, logger *logrus.Logger) *SlackNotifier {
	return &SlackNotifier{
		webhookURL: webhookURL,
		channel:    channel,
		username:   "Sync",
		logger:     logger,
	}
}

func NewSlackNotifierFromConfig(cfg ConfigProvider, logger *logrus.Logger) *SlackNotifier {
	return NewSlackNotifier(cfg.GetSlackWebhookURL(), cfg.GetSlackChannel(), logger)
}

// NewSlackNotifierFromConfigWithFieldLogger creates a SlackNotifier from config interface with FieldLogger
func NewSlackNotifierFromConfigWithFieldLogger(cfg ConfigProvider, logger logrus.FieldLogger) *SlackNotifier {
	// Create a new logger instance and copy the level if possible
	newLogger := logrus.New()
	if stdLogger, ok := logger.(*logrus.Logger); ok {
		newLogger.SetLevel(stdLogger.GetLevel())
		newLogger.SetFormatter(stdLogger.Formatter)
	}
	return NewSlackNotifier(cfg.GetSlackWebhookURL(), cfg.GetSlackChannel(), newLogger)
}

type ConfigProvider interface {
	GetSlackWebhookURL() string
	GetSlackChannel() string
}

// IsConfigured checks if Slack notification is properly configured.
func (s *SlackNotifier) IsConfigured() bool {
	return s.webhookURL != ""
}

// WebhookPrefix is where Slack takes the messages of a webhook.
const WebhookPrefix = "https://hooks.slack.com/"

// ErrNotSlack is a webhook that is not one of Slack's.
var ErrNotSlack = errors.New("the webhook does not start with " + WebhookPrefix)

// CheckWebhook refuses an address that is not Slack's. It is asked when a webhook
// is saved and again whenever one is used, because one may have been stored
// before there was a check. Any other address would have this server post to,
// and answer from, hosts that only it can reach.
func CheckWebhook(webhook string) error {
	parsed, err := url.Parse(webhook)
	if err != nil || !strings.HasPrefix(webhook, WebhookPrefix) ||
		parsed.Host != "hooks.slack.com" || parsed.User != nil {
		return ErrNotSlack
	}
	return nil
}

// client does not follow a redirect, which could lead away from Slack.
var client = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// slackText escapes the three characters Slack gives a meaning to.
var slackText = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// SendNotification posts a message to the webhook.
//
// It used to run cloudbuild.sh, which puts the message into JSON as it is. A
// quote or an ampersand broke the request, and the script reported success, so
// an alert that quoted an error was lost without a trace.
func (s *SlackNotifier) SendNotification(ctx context.Context, message string, opts *SlackNotificationOptions) error {
	if !s.IsConfigured() {
		// Not an error: a deployment with no webhook has asked for no alerts.
		// One that has a webhook and cannot reach it is a different thing, and
		// that one is reported.
		s.logger.Debugf("[Slack] Notification skipped - no webhook configured: %s", message)
		return nil
	}
	if err := CheckWebhook(s.webhookURL); err != nil {
		s.logger.Errorf("[Slack] Failed to send notification: %v", err)
		return fmt.Errorf("send the Slack notification: %w", err)
	}
	if opts == nil {
		opts = &SlackNotificationOptions{AlertType: SlackAlertGood}
	}

	// The message goes in the attachment alone. Slack shows a text beside it as
	// well, which repeated every message.
	plain := message
	if opts.Bold {
		plain = strings.ReplaceAll(message, "*", "")
	}
	attachment := map[string]interface{}{
		"color": string(opts.AlertType),
		"text":  slackText.Replace(message),
		// What a phone notification shows.
		"fallback": plain,
	}
	if opts.Bold {
		attachment["mrkdwn_in"] = []string{"text"}
	}
	if opts.Title != "" {
		attachment["title"] = slackText.Replace(opts.Title)
		attachment["fallback"] = opts.Title + "\n" + plain
	}
	var fields []map[string]interface{}
	for name, value := range opts.ExtraFields {
		fields = append(fields, map[string]interface{}{"title": name, "value": value, "short": true})
	}
	if opts.Trigger != "" {
		fields = append(fields, map[string]interface{}{"title": "Trigger", "value": opts.Trigger, "short": true})
	}
	if opts.BranchName != "" {
		fields = append(fields, map[string]interface{}{"title": "Branch", "value": opts.BranchName, "short": true})
	}
	if opts.CommitURL != "" {
		fields = append(fields, map[string]interface{}{"title": "Commit", "value": opts.CommitURL, "short": false})
	}
	if len(fields) > 0 {
		// A stable order, so the same alert always reads the same way.
		sort.Slice(fields, func(i, j int) bool {
			return fields[i]["title"].(string) < fields[j]["title"].(string)
		})
		attachment["fields"] = fields
	}

	payload := map[string]interface{}{
		"username":    s.username,
		"icon_emoji":  ":hammer_and_wrench:",
		"attachments": []interface{}{attachment},
	}
	if s.channel != "" {
		payload["channel"] = s.channel
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("render the Slack message: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.webhookURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build the Slack request: %s", failure(err))
	}
	req.Header.Set("Content-Type", "application/json")
	// net/http itself logs what arrives on a connection it keeps open, and that
	// may quote the address too.
	req.Close = true

	resp, err := client.Do(req)
	if err != nil {
		why := failure(err)
		s.logger.Errorf("[Slack] Failed to send notification: %s", why)
		return fmt.Errorf("send the Slack notification: %s", why)
	}
	defer resp.Body.Close()

	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	if resp.StatusCode != http.StatusOK {
		why := refusal(resp.StatusCode, answer)
		s.logger.Errorf("[Slack] Failed to send notification: %s", why)
		return fmt.Errorf("send the Slack notification: %s", why)
	}

	s.logger.Infof("[Slack] Notification sent successfully")
	return nil
}

func (s *SlackNotifier) SendSuccess(ctx context.Context, operation, details string) error {
	message := fmt.Sprintf("✅ %s completed successfully", operation)
	if details != "" {
		message += fmt.Sprintf("\n%s", details)
	}

	return s.SendNotification(ctx, message, &SlackNotificationOptions{
		AlertType: SlackAlertGood,
		Trigger:   operation,
	})
}

func (s *SlackNotifier) SendWarning(ctx context.Context, operation, warning string) error {
	message := fmt.Sprintf("⚠️ %s completed with warnings", operation)
	if warning != "" {
		message += fmt.Sprintf("\n%s", warning)
	}

	return s.SendNotification(ctx, message, &SlackNotificationOptions{
		AlertType: SlackAlertWarning,
		Trigger:   operation,
	})
}

func (s *SlackNotifier) SendError(ctx context.Context, operation, errorMsg string) error {
	message := fmt.Sprintf("❌ %s failed", operation)
	if errorMsg != "" {
		message += fmt.Sprintf("\nError: %s", errorMsg)
	}

	return s.SendNotification(ctx, message, &SlackNotificationOptions{
		AlertType: SlackAlertDanger,
		Trigger:   operation,
	})
}

func (s *SlackNotifier) SendSyncStatus(ctx context.Context, syncType, sourceName, targetName string, recordCount int, duration time.Duration) error {
	message := fmt.Sprintf("🔄 %s Sync Completed", syncType)
	details := fmt.Sprintf("Source: %s → Target: %s\nRecords: %d\nDuration: %v",
		sourceName, targetName, recordCount, duration)

	return s.SendNotification(ctx, message+"\n"+details, &SlackNotificationOptions{
		AlertType: SlackAlertGood,
		Trigger:   fmt.Sprintf("%s-sync", strings.ToLower(syncType)),
	})
}

func (s *SlackNotifier) SendBackupStatus(ctx context.Context, backupType, tableName, fileName string, fileSize int64) error {
	message := fmt.Sprintf("💾 %s Backup Completed", backupType)
	details := fmt.Sprintf("Table: %s\nFile: %s\nSize: %s",
		tableName, fileName, FormatFileSize(fileSize))

	return s.SendNotification(ctx, message+"\n"+details, &SlackNotificationOptions{
		AlertType: SlackAlertGood,
		Trigger:   fmt.Sprintf("%s-backup", strings.ToLower(backupType)),
	})
}

// refusals are the answers Slack documents for a webhook.
var refusals = map[string]bool{
	"action_prohibited":                 true,
	"channel_is_archived":               true,
	"channel_not_found":                 true,
	"invalid_payload":                   true,
	"invalid_token":                     true,
	"no_active_hooks":                   true,
	"no_service":                        true,
	"no_service_id":                     true,
	"no_team":                           true,
	"no_text":                           true,
	"posting_to_general_channel_denied": true,
	"team_disabled":                     true,
	"too_many_attachments":              true,
	"user_not_found":                    true,
}

// refusal says why a message was not taken. Only an answer known to be Slack's
// is repeated: any other text, the reason beside the status included, may quote
// the address, which is a credential.
func refusal(status int, answer []byte) string {
	why := strings.TrimSpace(fmt.Sprintf("%d %s", status, http.StatusText(status)))
	if code := strings.TrimSpace(string(answer)); refusals[code] {
		why += ": " + code
	}
	return why
}

// failure says why a request got no answer. The text of the error is never
// repeated: at any depth it may quote the address, or what the other side sent,
// and the webhook is a credential.
func failure(err error) string {
	var (
		network     net.Error
		lookup      *net.DNSError
		certificate *tls.CertificateVerificationError
		connection  *net.OpError
	)
	switch {
	case errors.Is(err, context.Canceled):
		return "the request was cancelled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return "there was no answer in time"
	case errors.As(err, &lookup):
		return "the host could not be looked up"
	case errors.As(err, &certificate):
		return "the certificate was not accepted"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "the connection was closed without an answer"
	case errors.As(err, &connection):
		return "the connection failed"
	}
	return "the request failed or its answer could not be read"
}

// Bold marks a name in a message sent with the Bold option. Slack has no way to
// escape an asterisk, so one in the name is left out.
func Bold(name string) string { return "*" + strings.ReplaceAll(name, "*", "") + "*" }

// FormatRows writes a number of rows.
func FormatRows(n int64) string {
	if n == 1 {
		return "1 row"
	}
	return FormatCount(n) + " rows"
}

// FirstLines joins as many lines as a message has room for. Slack cuts a long
// message short, and the totals above a list describe the rest.
func FirstLines(lines []string, limit int) string {
	if extra := len(lines) - limit; extra > 0 {
		lines = append(lines[:limit:limit], fmt.Sprintf("… and %d more", extra))
	}
	return strings.Join(lines, "\n")
}

// FormatCount writes a number with a comma between each three digits.
func FormatCount(n int64) string {
	digits := strconv.FormatInt(n, 10)
	for i := len(digits) - 3; i > 0; i -= 3 {
		digits = digits[:i] + "," + digits[i:]
	}
	return digits
}

// FormatFileSize writes a number of bytes for a person to read.
func FormatFileSize(size int64) string {
	const unit = 1024
	if size < unit {
		return fmt.Sprintf("%d B", size)
	}
	div, exp := int64(unit), 0
	for n := size / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(size)/float64(div), "KMGTPE"[exp])
}
