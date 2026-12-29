package app

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/internal/platform/slack"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/sirupsen/logrus"
)

const (
	// defaultLagAlertSeconds is how far behind a task may fall before it is
	// worth waking somebody. Five minutes is a recovery point objective a
	// payment system can state; the number is what makes the objective
	// measurable rather than aspirational.
	defaultLagAlertSeconds = 300
	// lagCheckInterval is how often the recorded lag is compared to the
	// threshold.
	lagCheckInterval = time.Minute
	// lagAlertCooldown is how long the same task stays quiet after alerting, so
	// a task that is far behind reports once rather than every minute.
	lagAlertCooldown = 15 * time.Minute
	// quietSource is how long nothing may arrive from a source with nothing
	// wrong. Each task refreshes its claim on the source once a minute, and that
	// is all there is to read from a MySQL server nobody writes to: the binlog
	// library drops the heartbeats the server sends. A lag threshold set lower
	// than this does not turn such a pause into a silence.
	quietSource = 3 * time.Minute
	// A task that ran and then stopped this many times within the window is
	// reported, however long it ran each time.
	fallsBeforeAlert = 3
	fallWindow       = 6 * time.Hour
)

// lagThreshold reports the number of seconds a task may fall behind before it
// is alerted on.
//
// The stored setting is the value, and zero there means the built-in default.
// SYNC_LAG_ALERT_SECONDS still overrules it: that is how this is deployed
// today, and an upgrade that ignored it would move the threshold without
// anyone asking.
func lagThreshold() float64 {
	raw := os.Getenv("SYNC_LAG_ALERT_SECONDS")
	if raw == "" {
		if stored, err := config.LoadSettings(); err == nil && stored.LagAlertSeconds > 0 {
			return stored.LagAlertSeconds
		}
		return defaultLagAlertSeconds
	}
	seconds, err := strconv.ParseFloat(raw, 64)
	if err != nil || seconds <= 0 {
		return defaultLagAlertSeconds
	}
	return seconds
}

// LagAlerting watches the recorded replication lag and reports a task that has
// fallen too far behind, or stopped. Nothing watched it before: a task could be
// an hour behind, or stalled entirely, and the only sign was a graph nobody
// had because there were no metrics either.
//
// It belongs to the process. A change of the settings starts another watcher,
// and what it remembers about the tasks is there for that one too: with a new
// one, a report that Slack had not taken was forgotten just when somebody
// corrected the webhook.
type LagAlerting struct {
	// Every is how often the tasks are looked at, lagCheckInterval unless it is set.
	Every time.Duration

	// mu is held for a whole look, since the last one of a watcher can meet the
	// first of the next.
	mu        sync.Mutex
	downSince map[string]time.Time
	falls     map[string]*fallRecord
}

// Start watches until the context is done. tasks reports the current task list:
// a task somebody switched off is not one that stopped.
func (a *LagAlerting) Start(ctx context.Context, cfg *config.Config, log *logrus.Logger,
	tasks func() []config.SyncConfig) {
	watch(func() {
		var n notifier
		if cfg != nil {
			n = slack.NewSlackNotifierFromConfig(cfg, log)
		}
		// Of this watcher alone: what still lasts is said again at once under the
		// new settings.
		lastAlert := map[string]time.Time{}
		ticker := time.NewTicker(cmp.Or(a.Every, lagCheckInterval))
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				a.look(ctx, n, log, tasks(), lastAlert, time.Now())
			}
		}
	})
}

func (a *LagAlerting) look(ctx context.Context, n notifier, log *logrus.Logger, tasks []config.SyncConfig,
	lastAlert map[string]time.Time, now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if ctx.Err() != nil {
		// Its place was taken while it waited, by one that knows the tasks as they are.
		return
	}
	if a.falls == nil {
		a.downSince, a.falls = map[string]time.Time{}, map[string]*fallRecord{}
	}
	checkLag(ctx, n, log, lastAlert, now)
	checkSilent(ctx, n, log, lastAlert, now)
	checkDeadLetters(ctx, n, log, lastAlert, now)
	checkStopped(ctx, n, log, tasks, lastAlert, a.downSince, now)
	checkFalling(ctx, n, log, tasks, lastAlert, a.falls, now)
}

// notifier is the part of the Slack client this needs, so the check can be
// exercised without one.
type notifier interface {
	IsConfigured() bool
	SendNotification(ctx context.Context, message string, opts *slack.SlackNotificationOptions) error
}

// checkDeadLetters reports the tasks holding changes the target never
// accepted. A dead-lettered operation is a hole in the replica: the source has
// it and the target does not, and the only thing that will ever close it is
// the retry loop succeeding.
func checkDeadLetters(ctx context.Context, n notifier, log *logrus.Logger, lastAlert map[string]time.Time, now time.Time) []string {
	var alerted []string
	for _, sample := range metrics.Default.Snapshot(metrics.DeadLettered) {
		if sample.Value < 1 {
			continue
		}
		key := "dead-letter:" + sample.Labels.Key()
		if at, seen := lastAlert[key]; seen && now.Sub(at) < lagAlertCooldown {
			continue
		}
		lastAlert[key] = now
		alerted = append(alerted, key)

		source, target := endpointsOf(sample.Labels)
		message := fmt.Sprintf(
			"\u26a0\ufe0f %.0f change(s) could not be applied to the target\n\nTask: %s\nEngine: %s\nCollection: %s\nSource: %s\nTarget: %s\n\nThe source has them and the target does not. They are held for retry; until that succeeds the replica is missing them.",
			sample.Value, sample.Labels["task"], sample.Labels["engine"],
			sample.Labels["collection"], source, target)

		log.Error(message)
		if n == nil || !n.IsConfigured() {
			continue
		}
		if err := n.SendNotification(ctx, message, &slack.SlackNotificationOptions{
			AlertType: slack.SlackAlertDanger,
			Trigger:   "dead-lettered-changes",
		}); err != nil {
			log.Warnf("[Monitor] Could not send the dead letter alert: %v", err)
		}
	}
	sort.Strings(alerted)
	return alerted
}

// checkStopped reports the enabled tasks that are not replicating: at once when
// a task has stopped for good, and after the lag threshold when it keeps being
// restarted without getting anywhere.
//
// The lag cannot say either. A stopped task's lag is cleared, since it is no
// longer being measured, so without this the worst case was the quiet one.
func checkStopped(ctx context.Context, n notifier, log *logrus.Logger, tasks []config.SyncConfig,
	lastAlert, downSince map[string]time.Time, now time.Time) []string {
	blocked, up := valueByTask(metrics.TaskBlocked), valueByTask(metrics.TaskUp)

	var alerted []string
	for _, task := range tasks {
		id, series := strconv.Itoa(task.ID), seriesOf(task)
		key := "stopped:" + id
		if !task.Enable || (blocked[series] < 1 && up[series] >= 1) {
			delete(downSince, key)
			delete(lastAlert, key)
			continue
		}
		since, seen := downSince[key]
		if !seen {
			since = now
			downSince[key] = now
		}
		down := now.Sub(since)
		if blocked[series] < 1 && down.Seconds() < lagThreshold() {
			continue
		}
		if at, told := lastAlert[key]; told && now.Sub(at) < lagAlertCooldown {
			continue
		}
		lastAlert[key] = now
		alerted = append(alerted, id)

		what := fmt.Sprintf("has not been running for %.0fs and keeps being restarted", down.Seconds())
		if blocked[series] >= 1 {
			what = "has stopped and will not restart by itself"
		}
		message := stoppedMessage(task, what, "Nothing is being copied.")
		log.Error(message)
		sendStopped(ctx, n, log, message)
	}
	return alerted
}

// fallRecord is what checkFalling remembers about one task between checks.
type fallRecord struct {
	restarts float64
	// ran says the task has been seen running since it last fell.
	ran   bool
	falls []time.Time
	// untold says Slack has not taken the report of these falls yet.
	untold bool
}

// checkFalling reports a task that keeps stopping after it has run for a while.
//
// checkStopped looks once a minute, and to it a task that runs for longer than
// that before it fails is one that has recovered: a first copy that failed every
// few minutes was never reported, and there is no lag to report before the copy
// is done. Only a stop that follows a run counts, so one long outage counts once
// however many times the task is started during it.
//
// The other checks report a state and say it again while it lasts. This one
// reports a stop, and the next may be hours away: what Slack would not take when
// it happened is offered again at every check, until it does or the falls are
// too long ago to tell anybody about.
func checkFalling(ctx context.Context, n notifier, log *logrus.Logger, tasks []config.SyncConfig,
	lastAlert map[string]time.Time, records map[string]*fallRecord, now time.Time) []string {
	restarts, up := valueByTask(metrics.RestartsTotal), valueByTask(metrics.TaskUp)

	var alerted []string
	for _, task := range tasks {
		id, series := strconv.Itoa(task.ID), seriesOf(task)
		if !task.Enable {
			delete(records, id)
			continue
		}
		record, seen := records[id]
		if !seen || restarts[series] < record.restarts {
			record = &fallRecord{restarts: restarts[series]}
			records[id] = record
		}
		fell := record.ran && restarts[series] > record.restarts
		if fell {
			record.falls = append(record.falls, now)
			record.ran = false
		}
		record.restarts = restarts[series]
		record.ran = record.ran || up[series] >= 1
		for len(record.falls) > 0 && now.Sub(record.falls[0]) > fallWindow {
			record.falls = record.falls[1:]
		}
		if len(record.falls) < fallsBeforeAlert {
			record.untold = false
			continue
		}
		key := "falling:" + id
		at, reported := lastAlert[key]
		due := fell && (!reported || now.Sub(at) >= lagAlertCooldown)
		if !due && !record.untold {
			continue
		}

		message := stoppedMessage(task,
			fmt.Sprintf("keeps stopping: %d times in the last %.0f minutes", len(record.falls),
				math.Ceil(now.Sub(record.falls[0]).Minutes())),
			"It is started again each time. A first copy that keeps stopping never finishes.")
		if due {
			lastAlert[key] = now
			alerted = append(alerted, id)
			log.Error(message)
		}
		record.untold = !sendStopped(ctx, n, log, message)
	}
	return alerted
}

// stoppedMessage says what became of a task.
func stoppedMessage(task config.SyncConfig, what, effect string) string {
	return fmt.Sprintf("🚨 Replication %s\n\nTask: %d\nName: %s\nEngine: %s\nSource: %s\nTarget: %s\n\n"+
		"%s The log says why, on the line that begins \"Task %d has stopped\" or "+
		"\"Task %d stopped\". Deal with it before the source drops the changes this task has not read.",
		what, task.ID, task.TaskName, task.Type,
		dsn.Endpoint(dsn.SourceType(task.Type), task.SourceConnection),
		dsn.Endpoint(dsn.TargetType(task.Type), task.TargetConnection), effect, task.ID, task.ID)
}

// sendStopped sends such a message to Slack and reports whether that is done
// with, which it also is when no Slack is set up.
func sendStopped(ctx context.Context, n notifier, log *logrus.Logger, message string) bool {
	if n == nil || !n.IsConfigured() {
		return true
	}
	if err := n.SendNotification(ctx, message, &slack.SlackNotificationOptions{
		AlertType: slack.SlackAlertDanger,
		Trigger:   "replication-stopped",
	}); err != nil {
		log.Warnf("[Monitor] Could not send the stopped task alert: %v", err)
		return false
	}
	return true
}

// endpointsOf names the two sides of the task a measurement is about. Only
// sync_task_info carries them, so that no other series is multiplied by them.
func endpointsOf(labels metrics.Labels) (source, target string) {
	if labels["source"] != "" || labels["target"] != "" {
		return labels["source"], labels["target"]
	}
	for _, info := range metrics.Default.Snapshot(metrics.TaskInfo) {
		if seriesKey(info.Labels) == seriesKey(labels) {
			return info.Labels["source"], info.Labels["target"]
		}
	}
	return "", ""
}

// valueByTask reads one gauge as a number per task, by seriesKey.
func valueByTask(name string) map[string]float64 {
	values := map[string]float64{}
	for _, sample := range metrics.Default.Snapshot(name) {
		values[seriesKey(sample.Labels)] = sample.Value
	}
	return values
}

// seriesKey names the task a series is about, and its engine: a task that is
// changed to another kind leaves the series of the one before behind. Which of
// the two was read came down to chance, and a task that was running was reported
// as stopped every quarter of an hour.
func seriesKey(labels metrics.Labels) string {
	return labels["task"] + " " + labels["engine"]
}

// seriesOf is the seriesKey of what a task reports now.
func seriesOf(task config.SyncConfig) string {
	return seriesKey(metrics.Labels{"task": strconv.Itoa(task.ID), "engine": domain.EngineLabel(task.Type)})
}

// checkLag reports the tasks that are further behind than the threshold, and
// returns what it alerted on so a test can see it.
func checkLag(ctx context.Context, n notifier, log *logrus.Logger, lastAlert map[string]time.Time, now time.Time) []string {
	threshold := lagThreshold()

	var alerted []string
	for _, sample := range metrics.Default.Snapshot(metrics.LagSeconds) {
		if sample.Value < threshold {
			continue
		}
		key := sample.Labels.Key()
		if at, seen := lastAlert[key]; seen && now.Sub(at) < lagAlertCooldown {
			continue
		}
		lastAlert[key] = now
		alerted = append(alerted, key)

		source, target := endpointsOf(sample.Labels)
		message := fmt.Sprintf(
			"⚠️ Replication is %.0fs behind\n\nTask: %s\nEngine: %s\nSource: %s\nTarget: %s\n\n"+
				"Everything written at the source in the last %.0f seconds would be lost "+
				"if it became unavailable now.",
			sample.Value, sample.Labels["task"], sample.Labels["engine"], source, target, sample.Value)

		log.Warn(message)
		if n == nil || !n.IsConfigured() {
			continue
		}
		if err := n.SendNotification(ctx, message, &slack.SlackNotificationOptions{
			AlertType: slack.SlackAlertWarning,
			Trigger:   "replication-lag",
		}); err != nil {
			log.Warnf("[Monitor] Could not send the replication lag alert: %v", err)
		}
	}
	sort.Strings(alerted)
	return alerted
}

// checkSilent reports the tasks that have heard nothing from their source for
// longer than the lag threshold, and returns what it alerted on.
//
// No other check sees this. A reader that cannot reach its source goes on
// trying, so the task counts as running; what it had read is applied, so its
// lag is zero. A locked account or a cut network showed first in the next daily
// summary, by when the source may have dropped the changes in between.
//
// A task that is also behind is left to checkLag: a reader held up by a target
// that takes nothing hears nothing either, and the source is not what is wrong.
func checkSilent(ctx context.Context, n notifier, log *logrus.Logger, lastAlert map[string]time.Time, now time.Time) []string {
	threshold := lagThreshold()
	behind := map[string]bool{}
	for _, sample := range metrics.Default.Snapshot(metrics.LagSeconds) {
		behind[sample.Labels.Key()] = sample.Value >= threshold
	}

	var alerted []string
	for _, sample := range metrics.Default.Snapshot(metrics.LastEventAgeSeconds) {
		if sample.Value < max(threshold, quietSource.Seconds()) || behind[sample.Labels.Key()] {
			continue
		}
		key := "silent:" + sample.Labels.Key()
		if at, seen := lastAlert[key]; seen && now.Sub(at) < lagAlertCooldown {
			continue
		}
		lastAlert[key] = now
		alerted = append(alerted, key)

		source, target := endpointsOf(sample.Labels)
		message := fmt.Sprintf(
			"🚨 Nothing heard from the source for %.0fs\n\nTask: %s\nEngine: %s\nSource: %s\nTarget: %s\n\n"+
				"Nothing is being copied, although the task counts as running and its lag reads zero. "+
				"It keeps trying to connect. Check the network and the account it reads with, before "+
				"the source drops the changes this task has not read.",
			sample.Value, sample.Labels["task"], sample.Labels["engine"], source, target)

		log.Error(message)
		if n == nil || !n.IsConfigured() {
			continue
		}
		if err := n.SendNotification(ctx, message, &slack.SlackNotificationOptions{
			AlertType: slack.SlackAlertDanger,
			Trigger:   "source-silent",
		}); err != nil {
			log.Warnf("[Monitor] Could not send the silent source alert: %v", err)
		}
	}
	sort.Strings(alerted)
	return alerted
}
