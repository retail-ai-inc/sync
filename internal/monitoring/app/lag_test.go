package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/internal/platform/slack"
	"github.com/sirupsen/logrus"
)

type recordingNotifier struct {
	configured bool
	messages   []string
	err        error
}

func (n *recordingNotifier) IsConfigured() bool { return n.configured }

func (n *recordingNotifier) SendNotification(_ context.Context, message string, _ *slack.SlackNotificationOptions) error {
	n.messages = append(n.messages, message)
	return n.err
}

func quiet() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return l
}

// lagFor records a lag reading for a task and removes it afterwards, so the
// tests do not see each other's numbers through the shared registry.
func lagFor(t *testing.T, task string, seconds float64) metrics.Labels {
	t.Helper()

	labels := metrics.Labels{
		"task": task, "engine": "mysql",
		"source": "tokyo:3306/shop", "target": "osaka:3306/shop",
	}
	metrics.SetLag(labels, seconds)
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	return labels
}

func TestATaskWithinTheThresholdIsNotReported(t *testing.T) {
	lagFor(t, "lag-within", 5)
	n := &recordingNotifier{configured: true}

	checkLag(context.Background(), n, quiet(), map[string]time.Time{}, time.Now())

	for _, m := range n.messages {
		if strings.Contains(m, "lag-within") {
			t.Errorf("a task 5s behind was alerted on: %s", m)
		}
	}
}

// TestATaskTooFarBehindIsReported is the number a disaster-recovery setup is
// judged on: how much would be lost if the source went away right now.
func TestATaskTooFarBehindIsReported(t *testing.T) {
	lagFor(t, "lag-behind", defaultLagAlertSeconds+60)
	n := &recordingNotifier{configured: true}

	alerted := checkLag(context.Background(), n, quiet(), map[string]time.Time{}, time.Now())

	if len(alerted) == 0 {
		t.Fatal("a task far behind was not alerted on")
	}
	found := false
	for _, m := range n.messages {
		if strings.Contains(m, "lag-behind") {
			found = true
			if !strings.Contains(m, "tokyo:3306/shop") || !strings.Contains(m, "osaka:3306/shop") {
				t.Errorf("the alert does not name both endpoints: %s", m)
			}
			if !strings.Contains(m, "would be lost") {
				t.Errorf("the alert does not say what is at stake: %s", m)
			}
		}
	}
	if !found {
		t.Errorf("no message named the task: %v", n.messages)
	}
}

// TestTheSameTaskIsNotReportedRepeatedly pins the cool-down: a task that stays
// behind would otherwise alert every minute for as long as it took to fix.
func TestTheSameTaskIsNotReportedRepeatedly(t *testing.T) {
	lagFor(t, "lag-repeat", defaultLagAlertSeconds+60)
	n := &recordingNotifier{configured: true}
	seen := map[string]time.Time{}
	now := time.Now()

	first := checkLag(context.Background(), n, quiet(), seen, now)
	second := checkLag(context.Background(), n, quiet(), seen, now.Add(time.Minute))

	if len(first) == 0 {
		t.Fatal("the first check did not alert")
	}
	if len(second) != 0 {
		t.Errorf("the second check alerted again inside the cool-down: %v", second)
	}

	third := checkLag(context.Background(), n, quiet(), seen, now.Add(lagAlertCooldown+time.Minute))
	if len(third) == 0 {
		t.Error("the task was never reported again after the cool-down")
	}
}

func TestTheThresholdComesFromTheEnvironment(t *testing.T) {
	if got := lagThreshold(); got != defaultLagAlertSeconds {
		t.Errorf("threshold = %v, want the default", got)
	}

	t.Setenv("SYNC_LAG_ALERT_SECONDS", "30")
	if got := lagThreshold(); got != 30 {
		t.Errorf("threshold = %v, want 30", got)
	}

	for _, bad := range []string{"not a number", "0", "-5"} {
		t.Setenv("SYNC_LAG_ALERT_SECONDS", bad)
		if got := lagThreshold(); got != defaultLagAlertSeconds {
			t.Errorf("threshold = %v for %q, want the default", got, bad)
		}
	}
}

// TestAnAlertIsLoggedEvenWithNoSlack covers the deployment that has no webhook
// configured: the alert still has to reach the log, which is what an operator
// has left.
func TestAnAlertIsLoggedEvenWithNoSlack(t *testing.T) {
	lagFor(t, "lag-nolog", defaultLagAlertSeconds+60)

	if got := checkLag(context.Background(), nil, quiet(), map[string]time.Time{}, time.Now()); len(got) == 0 {
		t.Error("nothing was reported with no notifier configured")
	}

	unconfigured := &recordingNotifier{configured: false}
	if got := checkLag(context.Background(), unconfigured, quiet(), map[string]time.Time{}, time.Now()); len(got) == 0 {
		t.Error("nothing was reported with an unconfigured notifier")
	}
	if len(unconfigured.messages) != 0 {
		t.Error("a message was sent through an unconfigured notifier")
	}
}

// TestASlackFailureDoesNotStopTheCheck covers the webhook being down, which
// must not stop the remaining tasks from being examined.
func TestASlackFailureDoesNotStopTheCheck(t *testing.T) {
	lagFor(t, "lag-slackfail-a", defaultLagAlertSeconds+60)
	lagFor(t, "lag-slackfail-b", defaultLagAlertSeconds+60)
	n := &recordingNotifier{configured: true, err: errors.New("webhook is down")}

	alerted := checkLag(context.Background(), n, quiet(), map[string]time.Time{}, time.Now())

	if len(alerted) < 2 {
		t.Errorf("only %d tasks were examined after a send failure: %v", len(alerted), alerted)
	}
}

func TestLagAlertingStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	new(LagAlerting).Start(ctx, nil, quiet(), func() []config.SyncConfig { return nil })
	cancel()
	// Nothing to assert beyond it not panicking or blocking.
}

// deadLettersFor records dead-lettered operations for a task and removes them
// afterwards, so the tests do not see each other's numbers.
func deadLettersFor(t *testing.T, task string, count float64) metrics.Labels {
	t.Helper()

	labels := metrics.Labels{
		"task": task, "engine": "mongodb", "collection": "orders",
		"source": "tokyo:27017/shop", "target": "osaka:27017/shop",
	}
	metrics.SetDeadLettered(labels, count)
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	return labels
}

// The operation is on the source and not on the target, and it lived in a file
// on the syncer's own disk with a counter nobody watched — so the copy that
// exists to be switched to could be missing rows and the first anybody heard
// of it was after the switch.
func TestADeadLetteredChangeIsReported(t *testing.T) {
	deadLettersFor(t, "dl-1", 4)
	n := &recordingNotifier{configured: true}

	alerted := checkDeadLetters(context.Background(), n, quiet(),
		map[string]time.Time{}, time.Now())

	if len(alerted) != 1 {
		t.Fatalf("%d alerts, want one: %v", len(alerted), alerted)
	}
	if len(n.messages) != 1 {
		t.Fatalf("%d notifications, want one", len(n.messages))
	}
	message := n.messages[0]
	for _, want := range []string{"4 change(s)", "dl-1", "orders", "tokyo:27017/shop", "osaka:27017/shop"} {
		if !strings.Contains(message, want) {
			t.Errorf("message = %q, want it to carry %q", message, want)
		}
	}
}

// TestATaskWithNoDeadLettersIsNotReported records that a counter sitting at zero
// is silence. Alerting on it would train everybody to ignore the alert.
func TestATaskWithNoDeadLettersIsNotReported(t *testing.T) {
	deadLettersFor(t, "dl-2", 0)
	n := &recordingNotifier{configured: true}

	if alerted := checkDeadLetters(context.Background(), n, quiet(),
		map[string]time.Time{}, time.Now()); len(alerted) != 0 {
		t.Errorf("alerts = %v, want none for a task with nothing dead-lettered", alerted)
	}
	if len(n.messages) != 0 {
		t.Errorf("a notification was sent for a task with nothing dead-lettered: %v", n.messages)
	}
}

// TestTheSameDeadLetterIsNotReportedRepeatedly records the cooldown.
func TestTheSameDeadLetterIsNotReportedRepeatedly(t *testing.T) {
	deadLettersFor(t, "dl-3", 2)
	n := &recordingNotifier{configured: true}
	lastAlert := map[string]time.Time{}
	now := time.Now()

	first := checkDeadLetters(context.Background(), n, quiet(), lastAlert, now)
	if len(first) != 1 {
		t.Fatalf("the first check reported %v, want one alert", first)
	}

	again := checkDeadLetters(context.Background(), n, quiet(), lastAlert, now.Add(time.Minute))
	if len(again) != 0 {
		t.Errorf("the same dead letter was reported again within the cooldown: %v", again)
	}

	later := checkDeadLetters(context.Background(), n, quiet(), lastAlert, now.Add(2*lagAlertCooldown))
	if len(later) != 1 {
		t.Errorf("nothing was reported after the cooldown had passed: %v", later)
	}
}

// TestADeadLetterIsLoggedEvenWithNoSlack records that the alert reaches the log
// whether or not a webhook is configured.
func TestADeadLetterIsLoggedEvenWithNoSlack(t *testing.T) {
	deadLettersFor(t, "dl-4", 7)

	log := logrus.New()
	var out strings.Builder
	log.SetOutput(&out)

	alerted := checkDeadLetters(context.Background(), nil, log, map[string]time.Time{}, time.Now())
	if len(alerted) != 1 {
		t.Fatalf("%d alerts, want one: %v", len(alerted), alerted)
	}
	if !strings.Contains(out.String(), "7 change(s)") {
		t.Errorf("output = %q, want the count in it", out.String())
	}
}

// TestASlackFailureDoesNotStopTheDeadLetterCheck records that one task whose
// notification fails does not silence the rest.
func TestASlackFailureDoesNotStopTheDeadLetterCheck(t *testing.T) {
	deadLettersFor(t, "dl-5", 1)
	n := &recordingNotifier{configured: true, err: errors.New("slack is down")}

	if alerted := checkDeadLetters(context.Background(), n, quiet(),
		map[string]time.Time{}, time.Now()); len(alerted) != 1 {
		t.Errorf("alerts = %v, want the check to have carried on", alerted)
	}
}

// stoppedFor sets how a task stands and returns what is said about it over the
// given times after now.
func stoppedFor(t *testing.T, id int, enabled, blocked, up bool, after ...time.Duration) []string {
	t.Helper()

	labels := metrics.Labels{"task": strconv.Itoa(id), "engine": "mysql"}
	metrics.SetTaskBlocked(labels, blocked)
	metrics.SetTaskUp(labels, up)
	t.Cleanup(func() { metrics.Default.Forget(labels) })

	n := &recordingNotifier{configured: true}
	task := config.SyncConfig{ID: id, Enable: enabled, Type: "mysql", TaskName: "ledger",
		SourceConnection: "u:hunter2@tcp(tokyo:3306)/shop", TargetConnection: "u:hunter2@tcp(osaka:3306)/shop"}
	last, down, now := map[string]time.Time{}, map[string]time.Time{}, time.Now()
	for _, d := range after {
		checkStopped(context.Background(), n, quiet(), []config.SyncConfig{task}, last, down, now.Add(d))
	}
	return n.messages
}

func TestATaskThatStoppedForGoodIsReportedAtOnce(t *testing.T) {
	said := stoppedFor(t, 9101, true, true, false, 0, time.Minute)
	if len(said) != 1 {
		t.Fatalf("said %d things, want one within the cooldown: %q", len(said), said)
	}
	for _, want := range []string{"will not restart by itself", "Task: 9101", "ledger", "tokyo:3306/shop"} {
		if !strings.Contains(said[0], want) {
			t.Errorf("message %q does not carry %q", said[0], want)
		}
	}
	if strings.Contains(said[0], "hunter2") {
		t.Error("the message carries a password")
	}
}

func TestATaskThatKeepsRestartingIsReportedOnceItHasLasted(t *testing.T) {
	if said := stoppedFor(t, 9102, true, false, false, 0, time.Minute); len(said) != 0 {
		t.Errorf("a task down for a minute was reported: %q", said)
	}
	if said := stoppedFor(t, 9103, true, false, false, 0, (defaultLagAlertSeconds+1)*time.Second); len(said) != 1 {
		t.Errorf("a task down for longer than the threshold said %q, want one message", said)
	}
}

func TestARunningOrDisabledTaskIsNotReportedAsStopped(t *testing.T) {
	if said := stoppedFor(t, 9104, true, false, true, 0, time.Hour); len(said) != 0 {
		t.Errorf("a running task was reported: %q", said)
	}
	if said := stoppedFor(t, 9105, false, false, false, 0, time.Hour); len(said) != 0 {
		t.Errorf("a disabled task was reported: %q", said)
	}
}

// A task that is changed to another kind leaves the series of the one before
// behind, and the checks read either of the two: a task that was running was
// reported as stopped, again and again.
func TestATaskChangedToAnotherKindIsJudgedByItsOwnSeries(t *testing.T) {
	// The series come sorted, and reading the first or the last of them is right
	// for one of the two.
	for id, kind := range map[int]struct{ before, now string }{
		9106: {"mysql-mongodb", "mysql"},
		9107: {"mysql", "mysql-mongodb"},
	} {
		t.Run(kind.now, func(t *testing.T) {
			before := metrics.Labels{"task": strconv.Itoa(id), "engine": kind.before}
			metrics.SetTaskUp(before, false)
			metrics.SetTaskBlocked(before, true)
			metrics.SetTaskInfo(before, "kyoto:3306/shop", "kobe:27017/shop")
			now := metrics.Labels{"task": strconv.Itoa(id), "engine": kind.now}
			metrics.SetTaskUp(now, true)
			metrics.SetTaskBlocked(now, false)
			metrics.SetTaskInfo(now, "tokyo:3306/shop", "osaka:3306/shop")
			t.Cleanup(func() { metrics.Default.Forget(before); metrics.Default.Forget(now) })

			n, last, down := &recordingNotifier{configured: true}, map[string]time.Time{}, map[string]time.Time{}
			tasks := []config.SyncConfig{{ID: id, Enable: true, Type: kind.now}}
			for _, at := range []time.Time{time.Now(), time.Now().Add(time.Hour)} {
				checkStopped(context.Background(), n, quiet(), tasks, last, down, at)
			}
			if len(n.messages) != 0 {
				t.Errorf("a running task was reported: %q", n.messages)
			}
			if source, target := endpointsOf(now); source != "tokyo:3306/shop" || target != "osaka:3306/shop" {
				t.Errorf("the task is said to go from %q to %q", source, target)
			}
		})
	}
}

// The engines report the lag without the endpoints, which are on
// sync_task_info alone, and the message used to leave both blank.
func TestALagAlertNamesTheTwoSides(t *testing.T) {
	labels := metrics.Labels{"task": "lag-named", "engine": "mysql"}
	metrics.SetLag(labels, defaultLagAlertSeconds+1)
	metrics.SetTaskInfo(labels, "tokyo:3306/shop", "osaka:3306/shop")
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	n := &recordingNotifier{configured: true}

	checkLag(context.Background(), n, quiet(), map[string]time.Time{}, time.Now())

	said := strings.Join(n.messages, "\n")
	if !strings.Contains(said, "Source: tokyo:3306/shop") || !strings.Contains(said, "Target: osaka:3306/shop") {
		t.Errorf("said %q, want both sides named", said)
	}
}

// fallingFor plays a task that runs for a while, fails and is started again,
// with the supervisor's waits, and returns what is said over the given time.
func fallingFor(t *testing.T, id int, runs, watched time.Duration) []string {
	t.Helper()

	labels := metrics.Labels{"task": strconv.Itoa(id), "engine": "mysql-mongodb"}
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	n := &recordingNotifier{configured: true}
	tasks := []config.SyncConfig{{ID: id, Enable: true, Type: "mysql-mongodb", TaskName: "ledger",
		SourceConnection: "u:hunter2@tcp(tokyo:3306)/shop"}}
	last, down, falls := map[string]time.Time{}, map[string]time.Time{}, map[string]*fallRecord{}

	start := time.Now()
	wait, startedAt, next := 10*time.Second, start, start
	for now := start; now.Sub(start) <= watched; now = now.Add(time.Second) {
		up := now.Sub(startedAt) < runs
		if !up && !now.Before(next) {
			metrics.CountRestart(labels)
			startedAt, next, up = now, now.Add(wait), true
			wait = min(2*wait, 5*time.Minute)
		}
		metrics.SetTaskUp(labels, up)
		if now.Sub(start)%lagCheckInterval == 0 {
			checkStopped(context.Background(), n, quiet(), tasks, last, down, now)
			checkFalling(context.Background(), n, quiet(), tasks, last, falls, now)
		}
	}
	return n.messages
}

func TestATaskThatRunsForAWhileBeforeItFailsIsReported(t *testing.T) {
	for i, tt := range []struct{ runs, within time.Duration }{
		{61 * time.Second, 30 * time.Minute},
		{200 * time.Second, 30 * time.Minute},
		{20 * time.Minute, 65 * time.Minute},
		{90 * time.Minute, 5 * time.Hour},
	} {
		said := fallingFor(t, 9200+i, tt.runs, tt.within)
		if len(said) == 0 {
			t.Errorf("a task that fails every %v was not reported in %v", tt.runs, tt.within)
			continue
		}
		for _, want := range []string{"keeps stopping", fmt.Sprintf("Task: %d", 9200+i), "tokyo:3306/shop"} {
			if !strings.Contains(said[0], want) {
				t.Errorf("message %q does not carry %q", said[0], want)
			}
		}
		if strings.Contains(said[0], "hunter2") {
			t.Error("the message carries a password")
		}
	}
}

func TestATaskThatRecoversIsNotReportedAsFalling(t *testing.T) {
	labels := metrics.Labels{"task": "9210", "engine": "mysql"}
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	n := &recordingNotifier{configured: true}
	tasks := []config.SyncConfig{{ID: 9210, Enable: true, Type: "mysql"}}
	falls, last, now := map[string]*fallRecord{}, map[string]time.Time{}, time.Now()
	check := func(up bool, restarts int) {
		for range restarts {
			metrics.CountRestart(labels)
		}
		metrics.SetTaskUp(labels, up)
		checkFalling(context.Background(), n, quiet(), tasks, last, falls, now)
		now = now.Add(lagCheckInterval)
	}

	check(true, 0)
	for range 6 { // one outage, with the task started again and again
		check(false, 2)
	}
	for range 60 {
		check(true, 0)
	}
	check(true, 1) // a second stop, an hour later
	if len(n.messages) != 0 {
		t.Errorf("two stops an hour apart were reported: %q", n.messages)
	}

	now = now.Add(fallWindow)
	check(true, 1)
	check(true, 1)
	if len(n.messages) != 0 {
		t.Errorf("stops from before the window were counted: %q", n.messages)
	}
}

// The report is made at a stop, and there may be no other for hours: what Slack
// did not take then was never said.
func TestAReportSlackDidNotTakeIsSentWhenItIsBack(t *testing.T) {
	labels := metrics.Labels{"task": "9211", "engine": "mysql"}
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	tasks := []config.SyncConfig{{ID: 9211, Enable: true, Type: "mysql", TaskName: "ledger"}}

	// played has the task stop three times, twenty minutes apart, with Slack down
	// at the third, and returns a check with no further stop.
	played := func(n *recordingNotifier, log *logrus.Logger) (check func(after time.Duration)) {
		falls, last, now := map[string]*fallRecord{}, map[string]time.Time{}, time.Now()
		look := func(after time.Duration) {
			now = now.Add(after)
			metrics.SetTaskUp(labels, true)
			checkFalling(context.Background(), n, log, tasks, last, falls, now)
		}
		look(0)
		for range fallsBeforeAlert {
			metrics.CountRestart(labels)
			n.err = errors.New("slack is down")
			look(20 * time.Minute)
		}
		return look
	}

	t.Run("back a few minutes later", func(t *testing.T) {
		var out bytes.Buffer
		log := quiet()
		log.SetOutput(&out)
		n := &recordingNotifier{configured: true}
		check := played(n, log)
		check(lagCheckInterval)

		n.err, n.messages = nil, nil
		for range 30 {
			check(lagCheckInterval)
		}
		if len(n.messages) != 1 || !strings.Contains(n.messages[0], "keeps stopping: 3 times in the last 42 minutes") {
			t.Errorf("said %q, want the one report that was not taken", n.messages)
		}
		if n := strings.Count(out.String(), "Replication keeps stopping"); n != 1 {
			t.Errorf("the log holds the report %d times, want once", n)
		}
	})

	t.Run("back when it is long over", func(t *testing.T) {
		n := &recordingNotifier{configured: true}
		check := played(n, quiet())
		check(fallWindow)

		n.err, n.messages = nil, nil
		check(lagCheckInterval)
		if len(n.messages) != 0 {
			t.Errorf("said %q about stops from before the window", n.messages)
		}
	})
}

// How long a task has been down is known to the watcher that a change of the
// settings starts, or each change would put its report off again.
func TestATaskThatIsDownIsReportedInTimeAfterTheSettingsChanged(t *testing.T) {
	labels := metrics.Labels{"task": "9212", "engine": "mysql"}
	metrics.SetTaskUp(labels, false)
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	tasks := []config.SyncConfig{{ID: 9212, Enable: true, Type: "mysql"}}

	var alerting LagAlerting
	start, before, after := time.Now(), &recordingNotifier{configured: true}, &recordingNotifier{configured: true}
	alerting.look(context.Background(), before, quiet(), tasks, map[string]time.Time{}, start)
	alerting.look(context.Background(), after, quiet(), tasks, map[string]time.Time{},
		start.Add((defaultLagAlertSeconds+1)*time.Second))
	if len(before.messages) != 0 || len(after.messages) != 1 || !strings.Contains(after.messages[0], "Task: 9212") {
		t.Errorf("said %q before the change and %q after it, want one report after it", before.messages, after.messages)
	}
}

// A watcher can be waiting for its turn when a change of the settings ends it. It
// knows the tasks as they were before the change.
func TestAWatcherThatHasEndedDoesNotLookAgain(t *testing.T) {
	labels := metrics.Labels{"task": "9213", "engine": "mysql"}
	metrics.SetTaskUp(labels, false)
	t.Cleanup(func() { metrics.Default.Forget(labels) })
	tasks := []config.SyncConfig{{ID: 9213, Enable: true, Type: "mysql"}}

	var alerting LagAlerting
	ended, end := context.WithCancel(context.Background())
	end()
	start, n := time.Now(), &recordingNotifier{configured: true}
	alerting.look(ended, n, quiet(), tasks, map[string]time.Time{}, start)
	alerting.look(context.Background(), n, quiet(), tasks, map[string]time.Time{},
		start.Add((defaultLagAlertSeconds+1)*time.Second))
	if len(n.messages) != 0 {
		t.Errorf("said %q, counted from what the one that had ended saw", n.messages)
	}
}

// silentFor records a task that is running, is not behind, and last heard from
// its source this many seconds ago.
func silentFor(t *testing.T, task string, seconds float64) metrics.Labels {
	t.Helper()

	labels := lagFor(t, task, 0)
	metrics.SetLastEventAge(labels, seconds)
	return labels
}

// TestASourceNothingIsHeardFromIsReported is a source that cannot be reached:
// the reader goes on trying, so the task runs, and nothing waits, so the lag is
// zero.
func TestASourceNothingIsHeardFromIsReported(t *testing.T) {
	silentFor(t, "silent", defaultLagAlertSeconds+30)
	n := &recordingNotifier{configured: true}

	if late := checkLag(context.Background(), n, quiet(), map[string]time.Time{}, time.Now()); len(late) != 0 {
		t.Fatalf("the lag alert reported %v, so this is not the case it misses", late)
	}
	checkSilent(context.Background(), n, quiet(), map[string]time.Time{}, time.Now())

	if len(n.messages) != 1 {
		t.Fatalf("said %q, want one message", n.messages)
	}
	for _, want := range []string{"Nothing heard from the source for 330s", "Task: silent",
		"Source: tokyo:3306/shop", "Target: osaka:3306/shop"} {
		if !strings.Contains(n.messages[0], want) {
			t.Errorf("said %q, want it to say %q", n.messages[0], want)
		}
	}
}

// TestASourceNobodyWritesToIsNotReported: all that arrives from one is the claim
// refreshed on it once a minute, however low the lag threshold is set.
func TestASourceNobodyWritesToIsNotReported(t *testing.T) {
	t.Setenv("SYNC_LAG_ALERT_SECONDS", "10")
	silentFor(t, "silent-idle", 95)

	if got := checkSilent(context.Background(), nil, quiet(), map[string]time.Time{}, time.Now()); len(got) != 0 {
		t.Errorf("reported %v after a pause that is normal", got)
	}
}

// TestTheLagThresholdIsAlsoTheSilenceReported: one setting says how long a task
// may go without copying, whichever way it shows.
func TestTheLagThresholdIsAlsoTheSilenceReported(t *testing.T) {
	silentFor(t, "silent-setting", 500)

	t.Setenv("SYNC_LAG_ALERT_SECONDS", "600")
	if got := checkSilent(context.Background(), nil, quiet(), map[string]time.Time{}, time.Now()); len(got) != 0 {
		t.Errorf("reported %v within the threshold that is set", got)
	}
	t.Setenv("SYNC_LAG_ALERT_SECONDS", "400")
	if got := checkSilent(context.Background(), nil, quiet(), map[string]time.Time{}, time.Now()); len(got) != 1 {
		t.Errorf("reported %v past the threshold that is set, want the task", got)
	}
}

// TestASilenceBehindABacklogIsLeftToTheLagAlert: a target that takes nothing
// stops the reader as well, and one problem is one message, about the right end.
func TestASilenceBehindABacklogIsLeftToTheLagAlert(t *testing.T) {
	labels := silentFor(t, "silent-behind", defaultLagAlertSeconds+30)
	metrics.SetLag(labels, defaultLagAlertSeconds+60)
	seen := map[string]time.Time{}

	if got := checkLag(context.Background(), nil, quiet(), seen, time.Now()); len(got) != 1 {
		t.Fatalf("the lag alert reported %v, want the task", got)
	}
	if got := checkSilent(context.Background(), nil, quiet(), seen, time.Now()); len(got) != 0 {
		t.Errorf("reported %v as well", got)
	}
}

func TestTheSameSilenceIsNotReportedRepeatedly(t *testing.T) {
	silentFor(t, "silent-repeat", defaultLagAlertSeconds+30)
	seen, now := map[string]time.Time{}, time.Now()

	for _, step := range []struct {
		after time.Duration
		want  int
	}{{0, 1}, {time.Minute, 0}, {lagAlertCooldown + time.Minute, 1}} {
		if got := checkSilent(context.Background(), nil, quiet(), seen, now.Add(step.after)); len(got) != step.want {
			t.Errorf("after %s reported %v, want %d", step.after, got, step.want)
		}
	}
}

// TestASilentSourceIsLoggedWhenSlackIsNotThere: the log is what is left when
// nothing is configured, and a message that fails does not end the check.
func TestASilentSourceIsLoggedWhenSlackIsNotThere(t *testing.T) {
	silentFor(t, "silent-logged", defaultLagAlertSeconds+30)

	for name, n := range map[string]notifier{
		"not configured": &recordingNotifier{},
		"failing":        &recordingNotifier{configured: true, err: errors.New("unreachable")},
	} {
		var said strings.Builder
		log := logrus.New()
		log.SetOutput(&said)
		if got := checkSilent(context.Background(), n, log, map[string]time.Time{}, time.Now()); len(got) != 1 {
			t.Errorf("%s: reported %v, want the task", name, got)
		}
		if !strings.Contains(said.String(), "Nothing heard from the source") {
			t.Errorf("%s: logged %q", name, said.String())
		}
	}
}
