package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/internal/platform/slack/slacktest"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/sirupsen/logrus"
)

func quietLog() *logrus.Logger {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return l
}

func TestTheDispatchKnowsEveryEngine(t *testing.T) {
	for _, engine := range []string{"mongodb", "mysql", "mariadb", "postgresql", "redis", "mysql-mongodb"} {
		t.Run(engine, func(t *testing.T) {
			sc := baseTask()
			sc.Type = engine

			if syncerFor(sc, cfgWith(), quietLog()) == nil {
				t.Errorf("no syncer for %q", engine)
			}
		})
	}
}

// TestAnUnknownSyncTypeIsDropped records that an unrecognised engine is logged
// and the task simply does not run.
func TestAnUnknownSyncTypeIsDropped(t *testing.T) {
	for _, engine := range []string{"cassandra", ""} {
		sc := baseTask()
		sc.Type = engine

		if syncerFor(sc, cfgWith(), quietLog()) != nil {
			t.Errorf("%q is dispatched now; assert the new behaviour instead", engine)
		}
	}
}

// The monitoring side folds case and this switch did not, so a type stored as
// "MongoDB" — which is how the interface spells it — had its row counts
// recorded every minute, appeared on the dashboard for both sides, and never
// had a syncer started for it.
func TestTheEngineNameIsMatchedWithoutRegardToCase(t *testing.T) {
	for _, engine := range []string{
		"MongoDB", "MySQL", "MariaDB", "PostgreSQL", "Redis", " mysql ", "MONGODB",
	} {
		sc := baseTask()
		sc.Type = engine

		if syncerFor(sc, cfgWith(), quietLog()) == nil {
			t.Errorf("type %q was not dispatched", engine)
		}
	}
}

// TestAnEngineThisDoesNotReplicateIsStillUnknown is the other half: folding case
// is not the same as accepting an alias for something that was never supported.
func TestAnEngineThisDoesNotReplicateIsStillUnknown(t *testing.T) {
	for _, engine := range []string{"postgres", "mongo", "cassandra"} {
		sc := baseTask()
		sc.Type = engine

		if syncerFor(sc, cfgWith(), quietLog()) != nil {
			t.Errorf("type %q was dispatched", engine)
		}
	}
}

// stubTask replaces a real syncer with one that blocks until its context is
// cancelled, so the supervisor's lifecycle can be exercised without a database.
func stubTask(started chan<- int) func(config.SyncConfig, *config.Config, *logrus.Logger) func(context.Context) error {
	return func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
		return func(ctx context.Context) error {
			started <- sc.ID
			<-ctx.Done()
			return nil
		}
	}
}

func runWith(t *testing.T, build func(config.SyncConfig, *config.Config, *logrus.Logger) func(context.Context) error) *supervisor {
	t.Helper()

	s := newSupervisor(quietLog())
	s.build = build
	t.Cleanup(s.stopAll)
	return s
}

// TestOnlyTheChangedTaskIsRestarted is the point of the whole supervisor.
func TestOnlyTheChangedTaskIsRestarted(t *testing.T) {
	started := make(chan int, 8)
	s := runWith(t, stubTask(started))
	ctx := context.Background()

	first, second := baseTask(), baseTask()
	second.ID = 2

	s.apply(ctx, cfgWith(first, second))
	drain(t, started, 2)

	// Only the second task changes.
	edited := second
	edited.TaskName = "renamed"
	s.apply(ctx, cfgWith(first, edited))

	select {
	case id := <-started:
		if id != 2 {
			t.Errorf("task %d was restarted, want only task 2", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the changed task was not restarted")
	}
	select {
	case id := <-started:
		t.Errorf("task %d was restarted as well", id)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestAnUnchangedTaskIsLeftAlone(t *testing.T) {
	started := make(chan int, 8)
	s := runWith(t, stubTask(started))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, started, 1)

	s.apply(ctx, cfgWith(baseTask()))

	select {
	case id := <-started:
		t.Errorf("task %d was restarted although nothing changed", id)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestADisabledTaskIsStopped(t *testing.T) {
	started := make(chan int, 8)
	s := runWith(t, stubTask(started))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, started, 1)

	disabled := baseTask()
	disabled.Enable = false
	s.apply(ctx, cfgWith(disabled))

	if len(s.running) != 0 {
		t.Errorf("%d tasks still running after the task was disabled", len(s.running))
	}
}

func TestATaskRemovedFromTheConfigurationIsStopped(t *testing.T) {
	started := make(chan int, 8)
	s := runWith(t, stubTask(started))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, started, 1)

	s.apply(ctx, cfgWith())

	if len(s.running) != 0 {
		t.Errorf("%d tasks still running after the task was removed", len(s.running))
	}
}

func TestADisabledTaskIsNeverStarted(t *testing.T) {
	started := make(chan int, 8)
	s := runWith(t, stubTask(started))

	disabled := baseTask()
	disabled.Enable = false
	s.apply(context.Background(), cfgWith(disabled))

	if len(s.running) != 0 {
		t.Errorf("a disabled task was started: %d running", len(s.running))
	}
}

// TestStopAllWaitsForEveryTask pins the drain: a task is given time to finish
// what it was applying rather than being abandoned mid-write.
func TestStopAllWaitsForEveryTask(t *testing.T) {
	finished := make(chan int, 8)
	s := runWith(t, func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
		return func(ctx context.Context) error {
			<-ctx.Done()
			time.Sleep(50 * time.Millisecond) // still applying when asked to stop
			finished <- sc.ID
			return nil
		}
	})

	first, second := baseTask(), baseTask()
	second.ID = 2
	s.apply(context.Background(), cfgWith(first, second))

	s.stopAll()

	if len(finished) != 2 {
		t.Errorf("%d of 2 tasks had finished when stopAll returned", len(finished))
	}
	if len(s.running) != 0 {
		t.Errorf("%d tasks still recorded as running", len(s.running))
	}
}

func drain(t *testing.T, started <-chan int, n int) {
	t.Helper()

	for i := 0; i < n; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d tasks started", i, n)
		}
	}
}

// exitingTask returns a syncer that stops by itself with the given error.
func exitingTask(starts chan<- int, err error) func(config.SyncConfig, *config.Config, *logrus.Logger) func(context.Context) error {
	return func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
		return func(context.Context) error {
			starts <- sc.ID
			return err
		}
	}
}

// settled waits for the task to be recorded as exited, so the next apply looks
// at a finished goroutine rather than racing it.
func settled(t *testing.T, s *supervisor, id int) *runningTask {
	t.Helper()

	deadline := time.After(2 * time.Second)
	for {
		task, ok := s.running[id]
		if ok && task.exited() {
			return task
		}
		select {
		case <-deadline:
			t.Fatalf("task %d did not finish", id)
		case <-time.After(time.Millisecond):
		}
	}
}

// A task whose goroutine returned stayed in the running map with its
// fingerprint unchanged, so it was never looked at again — and replication was
// made to stop deliberately on a failed write, so one connection reset across
// the region boundary left the task dead until somebody edited it.
func TestATaskThatStopsByItselfIsRestarted(t *testing.T) {
	starts := make(chan int, 8)
	s := runWith(t, exitingTask(starts, errors.New("connection reset by peer")))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)
	task := settled(t, s, 1)
	// The first stop is retried at once; the backoff applies from then on.
	task.nextAttempt = time.Time{}

	s.apply(ctx, cfgWith(baseTask()))

	select {
	case <-starts:
	case <-time.After(2 * time.Second):
		t.Fatal("the stopped task was not restarted")
	}
}

// TestTheFirstRestartIsImmediate keeps a momentary blip from costing the
// backoff: a connection reset should be recovered from at once.
func TestTheFirstRestartIsImmediate(t *testing.T) {
	starts := make(chan int, 16)
	s := runWith(t, exitingTask(starts, errors.New("connection reset by peer")))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)
	settled(t, s, 1)

	s.apply(ctx, cfgWith(baseTask()))
	select {
	case <-starts:
	case <-time.After(2 * time.Second):
		t.Fatal("the first restart did not happen at once")
	}
}

// TestTheRestartBacksOff keeps a task whose source is down from being retried
// as fast as the dial fails.
func TestTheRestartBacksOff(t *testing.T) {
	starts := make(chan int, 16)
	s := runWith(t, exitingTask(starts, errors.New("connection refused")))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)
	settled(t, s, 1)

	// The first restart is immediate, and it is what sets the first wait.
	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)
	first := settled(t, s, 1)
	if first.nextAttempt.IsZero() {
		t.Fatal("no retry time was set after the first restart")
	}

	// Still inside the wait, so nothing happens.
	s.apply(ctx, cfgWith(baseTask()))
	select {
	case <-starts:
		t.Error("the task was restarted before its backoff had elapsed")
	case <-time.After(100 * time.Millisecond):
	}

	// Past the wait, it starts again and the next wait is longer.
	first.nextAttempt = time.Now().Add(-time.Second)
	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)
	second := settled(t, s, 1)

	if second.attempts <= first.attempts {
		t.Errorf("attempts went from %d to %d, want it to grow", first.attempts, second.attempts)
	}
	if !second.nextAttempt.After(first.nextAttempt) {
		t.Error("the second wait is not longer than the first")
	}
}

func TestTheBackoffIsCapped(t *testing.T) {
	starts := make(chan int, 4)
	s := runWith(t, exitingTask(starts, errors.New("connection refused")))

	s.apply(context.Background(), cfgWith(baseTask()))
	drain(t, starts, 1)
	task := settled(t, s, 1)
	task.attempts = 40 // enough to overflow a naive shift
	task.nextAttempt = time.Time{}

	s.apply(context.Background(), cfgWith(baseTask()))
	drain(t, starts, 1)
	restarted := settled(t, s, 1)

	if wait := time.Until(restarted.nextAttempt); wait > maxRestartBackoff+time.Second {
		t.Errorf("the wait grew to %v, want it capped at %v", wait, maxRestartBackoff)
	}
}

// TestAnUnrecoverableStopIsNotRetried is the other half of the classification.
func TestAnUnrecoverableStopIsNotRetried(t *testing.T) {
	starts := make(chan int, 8)
	s := runWith(t, exitingTask(starts, domain.Unrecoverable("the binlog is gone")))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)
	task := settled(t, s, 1)
	task.nextAttempt = time.Time{}

	s.apply(ctx, cfgWith(baseTask()))
	s.apply(ctx, cfgWith(baseTask()))

	select {
	case <-starts:
		t.Error("a task that cannot recover was restarted anyway")
	case <-time.After(200 * time.Millisecond):
	}
	if !s.running[1].blocked {
		t.Error("the task was not recorded as blocked, so nothing can alert on it")
	}
}

// TestAConfigurationChangeUnblocksATask records the way out: an operator who
// has dealt with the cause edits the task, and the changed fingerprint starts it
// again.
func TestAConfigurationChangeUnblocksATask(t *testing.T) {
	starts := make(chan int, 8)
	s := runWith(t, exitingTask(starts, domain.Unrecoverable("the binlog is gone")))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)
	settled(t, s, 1)
	s.apply(ctx, cfgWith(baseTask()))
	if !s.running[1].blocked {
		t.Fatal("the task was not blocked to begin with")
	}

	edited := baseTask()
	edited.TaskName = "fixed"
	s.apply(ctx, cfgWith(edited))

	select {
	case <-starts:
	case <-time.After(2 * time.Second):
		t.Error("editing the task did not start it again")
	}
	if s.running[1].blocked {
		t.Error("the restarted task is still recorded as blocked")
	}
}

// TestARunningTaskIsNotDisturbed guards the common case: reconsider must only
// look at tasks whose goroutine has actually finished.
func TestARunningTaskIsNotDisturbed(t *testing.T) {
	starts := make(chan int, 8)
	s := runWith(t, stubTask(starts))
	ctx := context.Background()

	s.apply(ctx, cfgWith(baseTask()))
	drain(t, starts, 1)

	for i := 0; i < 3; i++ {
		s.apply(ctx, cfgWith(baseTask()))
	}

	select {
	case <-starts:
		t.Error("a running task was started a second time")
	case <-time.After(200 * time.Millisecond):
	}
}

// An unknown engine type used to be left out of the running map, so the next
// reconcile started it again -- every ten seconds, for ever, burying whatever
// else was being logged.
func TestAnUnknownEngineIsReportedOnceAndBlocked(t *testing.T) {
	attempts := 0
	s := runWith(t, func(config.SyncConfig, *config.Config, *logrus.Logger) func(context.Context) error {
		attempts++
		return nil
	})
	ctx := context.Background()

	broken := baseTask()
	broken.Type = "sybase"

	for i := 0; i < 5; i++ {
		s.apply(ctx, cfgWith(broken))
	}
	if attempts != 1 {
		t.Errorf("the unknown type was resolved %d times, want 1", attempts)
	}

	task, ok := s.running[broken.ID]
	if !ok {
		t.Fatal("the task is not in the running map, so the next reconcile starts it again")
	}
	if !task.blocked {
		t.Error("the task is not marked blocked, so reconsider would restart it")
	}

	var blocked float64
	var found bool
	for _, sample := range metrics.Default.Snapshot(metrics.TaskBlocked) {
		if sample.Labels["task"] == strconv.Itoa(broken.ID) {
			blocked, found = sample.Value, true
		}
	}
	if !found || blocked != 1 {
		t.Errorf("sync_task_blocked = %v (found=%v), want 1", blocked, found)
	}
}

// Correcting the type changes the fingerprint, which is what gets it tried
// again -- otherwise a typo would need a process restart to recover from.
func TestCorrectingAnUnknownEngineStartsTheTask(t *testing.T) {
	started := make(chan int, 4)
	resolved := 0
	s := runWith(t, func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
		resolved++
		if sc.Type == "sybase" {
			return nil
		}
		return func(ctx context.Context) error {
			started <- sc.ID
			<-ctx.Done()
			return nil
		}
	})
	ctx := context.Background()

	broken := baseTask()
	broken.Type = "sybase"
	s.apply(ctx, cfgWith(broken))

	fixed := broken
	fixed.Type = "mysql"
	s.apply(ctx, cfgWith(fixed))

	select {
	case id := <-started:
		if id != fixed.ID {
			t.Errorf("task %d started, want %d", id, fixed.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("the corrected task never started (build called %d times)", resolved)
	}
}

// Accepting a path and doing nothing with it is worse than rejecting it:
// somebody configures one and believes there is a local copy of the position.
func TestRetiredPositionPathsAreReported(t *testing.T) {
	for _, c := range []struct {
		name    string
		set     func(*config.SyncConfig)
		expects []string
	}{
		{
			name: "redis",
			set:  func(sc *config.SyncConfig) { sc.RedisPositionPath = "/mnt/redis" },
			expects: []string{"redis_position_path", "/mnt/redis",
				"no longer does anything"},
		},
		{
			name:    "mysql",
			set:     func(sc *config.SyncConfig) { sc.MySQLPositionPath = "/mnt/mysql" },
			expects: []string{"mysql_position_path", "/mnt/mysql", "no longer does anything"},
		},
		{
			name:    "mongodb",
			set:     func(sc *config.SyncConfig) { sc.MongoDBResumeTokenPath = "/mnt/mongo" },
			expects: []string{"mongodb_resume_token_path", "/mnt/mongo", "no longer does anything"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out bytes.Buffer
			log := logrus.New()
			log.SetOutput(&out)

			sc := baseTask()
			c.set(&sc)
			warnAboutRetiredPaths(sc, log)

			text := out.String()
			for _, want := range c.expects {
				if !strings.Contains(text, want) {
					t.Errorf("the report does not mention %q: %s", want, text)
				}
			}
			if !strings.Contains(text, "level=warning") {
				t.Errorf("the report is not a warning: %s", text)
			}
		})
	}
}

func TestATaskWithNoRetiredPathsIsSilent(t *testing.T) {
	var out bytes.Buffer
	log := logrus.New()
	log.SetOutput(&out)

	warnAboutRetiredPaths(baseTask(), log)
	if out.Len() != 0 {
		t.Errorf("a task configuring none of them was reported anyway: %s", out.String())
	}
}

// blockedSeries reports sync_task_blocked for exactly these labels.
func blockedSeries(labels metrics.Labels) (float64, bool) {
	for _, sample := range metrics.Default.Snapshot(metrics.TaskBlocked) {
		if sample.Labels["task"] == labels["task"] && sample.Labels["engine"] == labels["engine"] {
			return sample.Value, true
		}
	}
	return 0, false
}

func TestABlockedTaskTakenOutOfServiceStopsReportingBlocked(t *testing.T) {
	for _, c := range []struct {
		name string
		id   int
		next func(config.SyncConfig) *config.Config
	}{
		{"disabled", 61, func(sc config.SyncConfig) *config.Config { sc.Enable = false; return cfgWith(sc) }},
		{"removed", 62, func(config.SyncConfig) *config.Config { return cfgWith() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			starts := make(chan int, 8)
			s := runWith(t, exitingTask(starts, domain.Unrecoverable("the binlog is gone")))
			ctx := context.Background()
			task := baseTask()
			task.ID = c.id

			s.apply(ctx, cfgWith(task))
			drain(t, starts, 1)
			settled(t, s, task.ID)
			s.apply(ctx, cfgWith(task))
			if value, _ := blockedSeries(taskLabels(task)); value != 1 {
				t.Fatalf("sync_task_blocked = %v before the change, want 1", value)
			}

			s.apply(ctx, c.next(task))

			// A failure means the blocked alert goes on firing for a task nobody is running.
			if value, _ := blockedSeries(taskLabels(task)); value != 0 {
				t.Errorf("sync_task_blocked = %v after the task was %s, want 0", value, c.name)
			}
		})
	}
}

func TestCorrectingAnUnknownEngineClearsItsBlockedSeries(t *testing.T) {
	s := runWith(t, func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
		if sc.Type == "sybase" {
			return nil
		}
		return func(ctx context.Context) error { <-ctx.Done(); return nil }
	})
	ctx := context.Background()

	broken := baseTask()
	broken.ID = 63
	broken.Type = "sybase"
	s.apply(ctx, cfgWith(broken))
	if value, _ := blockedSeries(taskLabels(broken)); value != 1 {
		t.Fatalf("sync_task_blocked{engine=sybase} = %v before the fix, want 1", value)
	}

	fixed := broken
	fixed.Type = "mysql"
	s.apply(ctx, cfgWith(fixed))

	// A failure means the old engine's series stays at 1 for a task that is now running.
	if value, _ := blockedSeries(taskLabels(broken)); value != 0 {
		t.Errorf("sync_task_blocked{engine=sybase} = %v after the type was corrected, want 0", value)
	}
	if value, found := blockedSeries(taskLabels(fixed)); !found || value != 0 {
		t.Errorf("sync_task_blocked{engine=mysql} = %v (found=%v), want 0", value, found)
	}
}

// What a task reported as the kind it was before is about nothing that exists.
// Left standing, it said for as long as the process ran that a task was down.
func TestATaskChangedToAnotherKindLeavesNoSeriesBehind(t *testing.T) {
	for id, how := range map[int]string{64: "while it ran", 66: "while it was disabled"} {
		t.Run(how, func(t *testing.T) {
			s := runWith(t, func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
				return func(ctx context.Context) error {
					metrics.SetTaskUp(taskLabels(sc), true)
					defer metrics.SetTaskUp(taskLabels(sc), false)
					<-ctx.Done()
					return nil
				}
			})
			ctx := context.Background()

			before := baseTask()
			before.ID, before.Type = id, "mysql-mongodb"
			after := before
			after.Type = "mongodb"
			t.Cleanup(func() { metrics.Default.Forget(taskLabels(after)) })
			other := baseTask()
			other.ID, other.Type = id+1, "mysql-mongodb"
			t.Cleanup(func() { metrics.Default.Forget(taskLabels(other)) })
			for _, sc := range []config.SyncConfig{before, other} {
				metrics.CountRestart(taskLabels(sc))
				metrics.SetRowCounts(taskLabels(sc), 1, 1, time.Now())
				t.Cleanup(func() { metrics.ForgetRowCounts(taskLabels(sc)) })
			}

			s.apply(ctx, cfgWith(before, other))
			if how == "while it was disabled" {
				disabled := before
				disabled.Enable = false
				s.apply(ctx, cfgWith(disabled, other))
				disabled.Type = after.Type
				s.apply(ctx, cfgWith(disabled, other))
			}
			s.apply(ctx, cfgWith(after, other))

			// A task says that it is up on a goroutine of its own.
			isUp := func() bool {
				return slices.ContainsFunc(metrics.Default.Snapshot(metrics.TaskUp), func(sample metrics.Sample) bool {
					return sample.Labels["task"] == strconv.Itoa(id+1)
				})
			}
			for deadline := time.Now().Add(5 * time.Second); !isUp() && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}

			for _, name := range []string{metrics.TaskUp, metrics.TaskBlocked, metrics.RestartsTotal, metrics.SourceRows} {
				kept := false
				for _, sample := range append(metrics.Default.Snapshot(name), metrics.RowCounts.Snapshot(name)...) {
					if sample.Labels["task"] == strconv.Itoa(id) && sample.Labels["engine"] == "mysql-mongodb" {
						t.Errorf("%s is still %v for the kind the task was before", name, sample.Value)
					}
					kept = kept || sample.Labels["task"] == strconv.Itoa(id+1)
				}
				if !kept {
					t.Errorf("%s of the other task is gone too", name)
				}
			}
		})
	}
}

// A task that does not stop in time is left behind, and it says that it is down
// when it ends at last, with the task running as another kind by then.
func TestATaskThatEndsLateLeavesNoSeriesOfTheKindItWas(t *testing.T) {
	restore := drainTimeout
	drainTimeout = 20 * time.Millisecond
	t.Cleanup(func() { drainTimeout = restore })
	end := make(chan struct{})
	s := runWith(t, func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
		return func(ctx context.Context) error {
			metrics.SetTaskUp(taskLabels(sc), true)
			defer metrics.SetTaskUp(taskLabels(sc), false)
			<-ctx.Done()
			if sc.Type == "mysql-mongodb" {
				<-end
			}
			return nil
		}
	})
	before := baseTask()
	before.ID, before.Type = 70, "mysql-mongodb"
	after := before
	after.Type = "mongodb"
	t.Cleanup(func() { metrics.Default.Forget(metrics.Labels{"task": "70"}) })

	s.apply(context.Background(), cfgWith(before))
	left := s.running[before.ID]
	s.apply(context.Background(), cfgWith(after))
	close(end)
	<-left.done
	for _, name := range []string{metrics.TaskUp, metrics.TaskBlocked} {
		for _, sample := range metrics.Default.Snapshot(name) {
			if sample.Labels["task"] == "70" && sample.Labels["engine"] != "mongodb" {
				t.Errorf("%s is %v again for the kind the task was before", name, sample.Value)
			}
		}
	}
}

// The report of a task that keeps stopping is made once, at a stop. Slack did not
// take it because the webhook was wrong, and correcting that is a change of the
// settings, which starts the alerting again.
func TestAReportThatWasNotTakenArrivesOnceTheWebhookIsCorrected(t *testing.T) {
	refused, arrived := make(chan string, 100), make(chan string, 100)
	slacktest.Serve(t, func(w http.ResponseWriter, r *http.Request) {
		said, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/services/T0/B0/CORRECTED" {
			http.Error(w, "no_service", http.StatusNotFound)
			refused <- string(said)
			return
		}
		arrived <- string(said)
	})
	s := runWith(t, func(sc config.SyncConfig, _ *config.Config, _ *logrus.Logger) func(context.Context) error {
		return func(ctx context.Context) error {
			metrics.SetTaskUp(taskLabels(sc), true)
			<-ctx.Done()
			return nil
		}
	})
	s.lagAlerting.Every = 5 * time.Millisecond

	task := baseTask()
	task.ID = 68
	t.Cleanup(func() { metrics.Default.Forget(taskLabels(task)) })
	cfg := cfgWith(task)
	cfg.SlackWebhookURL = slacktest.Webhook
	s.apply(context.Background(), cfg)

	timeout := time.After(10 * time.Second)
	for told := false; !told; {
		metrics.CountRestart(taskLabels(task))
		select {
		case said := <-refused:
			told = strings.Contains(said, "keeps stopping")
		case <-time.After(20 * time.Millisecond):
		case <-timeout:
			t.Fatal("a task that keeps stopping was not reported")
		}
	}

	corrected := cfgWith(task)
	corrected.SlackWebhookURL = "https://hooks.slack.com/services/T0/B0/CORRECTED"
	s.apply(context.Background(), corrected)
	select {
	case said := <-arrived:
		if !strings.Contains(said, "keeps stopping") {
			t.Errorf("the first message to arrive is %s, want the report that was not taken", said)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the report that Slack did not take was forgotten when the webhook was corrected")
	}
}
