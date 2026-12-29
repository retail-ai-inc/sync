package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/platform/resilience"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mongodb"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mysql"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mysqlmongo"
	"github.com/retail-ai-inc/sync/internal/replication/infra/redis"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/retail-ai-inc/sync/internal/monitoring/app"
	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	replicationapp "github.com/retail-ai-inc/sync/internal/replication/app"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/sirupsen/logrus"
)

const (
	// configReloadInterval is how often the stored configuration is re-read, and
	// how often a task that stopped by itself is considered for restart.
	configReloadInterval = 10 * time.Second
	// restartBackoff is the wait before restarting a task that stopped on its own,
	// doubling each time it stops again.
	restartBackoff = 10 * time.Second
	// maxRestartBackoff caps that wait: a source down for an hour should be
	// retried every few minutes, not once more at day's end.
	maxRestartBackoff = 5 * time.Minute
)

type runningTask struct {
	// fingerprint is the configuration the task was started from. One that no
	// longer matches the stored configuration is restarted; an unchanged one is
	// left alone.
	fingerprint string
	cancel      context.CancelFunc
	done        chan struct{}
	// err is why the task stopped, written before done is closed and read only
	// after, so the close orders the two.
	err error

	// attempts counts consecutive stops, and nextAttempt is when to try again.
	attempts    int
	nextAttempt time.Time
	// blocked means the task stopped for a reason retrying cannot fix, so it stays
	// stopped until somebody changes something.
	blocked bool
	// labels are the ones its gauges were published under. stop clears the
	// blocked series through them: an edit may change the engine label.
	labels metrics.Labels
}

func (t *runningTask) exited() bool {
	select {
	case <-t.done:
		return true
	default:
		return false
	}
}

func fingerprint(sc config.SyncConfig) string {
	encoded, err := json.Marshal(sc)
	if err != nil {
		// An unencodable configuration counts as changed, restarting the task rather
		// than leaving it on something unknown.
		return time.Now().String()
	}
	return string(encoded)
}

// globalFingerprint renders the settings belonging to the process rather than
// one task. Comparing only the task list meant a changed monitor interval or
// webhook took effect on the next restart and not before.
// drainTimeout is how long a task is given to finish what it was applying after
// being asked to stop. A variable rather than a constant so the shutdown test
// does not have to wait the real thirty seconds to prove the deadline is
// reached.
var drainTimeout = 30 * time.Second

// rowCountInterval reports how often to compare the two ends, falling back to
// the general monitor interval for a database written before the column
// existed. Zero there would mean a ticker that panics.
func rowCountInterval(cfg *config.Config) time.Duration {
	if cfg.RowCountInterval > 0 {
		return cfg.RowCountInterval
	}
	return cfg.MonitorInterval
}

func globalFingerprint(cfg *config.Config) string {
	encoded, err := json.Marshal(struct {
		Monitoring    bool
		Interval      time.Duration
		RowCountEvery time.Duration
		Webhook       string
		Channel       string
		LogLevel      string
		DailyReport   string
	}{
		cfg.EnableTableRowCountMonitoring, cfg.MonitorInterval, cfg.RowCountInterval,
		cfg.SlackWebhookURL, cfg.SlackChannel, cfg.LogLevel, cfg.DailyReportTime,
	})
	if err != nil {
		return time.Now().String()
	}
	return string(encoded)
}

// supervisor keeps the running syncers in step with the stored configuration.
// One context for all of them meant any change cancelled every syncer, so
// editing one task's tables stopped replication for every other task, payments
// included.
type supervisor struct {
	log *logrus.Logger
	// global is where syncers read process-wide settings from, currently the Slack
	// credentials the MongoDB syncer alerts through.
	global  *config.Config
	running map[int]*runningTask
	// reported holds what each task's series were last published under, also while
	// it is stopped. tasksMu guards it.
	reported map[int]metrics.Labels

	monitorFingerprint string
	monitorCancel      context.CancelFunc
	lagAlerting        app.LagAlerting

	// tasksMu guards tasks, which is the task list as of the last reload.
	//
	// The monitors read it through a function rather than being handed a
	// configuration once. They walk the list on every tick, so one captured at
	// start-up went stale the moment a task was added, edited, disabled or
	// deleted -- a new task went unmonitored, and a disabled one went on being
	// compared, with repairs still writing to the target it had been taken off.
	// Restarting them on every task edit would fix that and undo the reason the
	// monitor fingerprint leaves the task list out: an edit to one task should
	// not interrupt a sweep of all of them.
	tasksMu sync.RWMutex
	tasks   []config.SyncConfig

	// build resolves a task's configuration to the function that runs it, a field
	// so a test can substitute a stub for syncers that need databases.
	build func(config.SyncConfig, *config.Config, *logrus.Logger) func(context.Context) error
	// reloadEvery is configReloadInterval, a field so a test need not wait ten
	// seconds for a reload.
	reloadEvery time.Duration
}

func newSupervisor(log *logrus.Logger) *supervisor {
	return &supervisor{log: log, running: map[int]*runningTask{}, reported: map[int]metrics.Labels{},
		build: syncerFor, reloadEvery: configReloadInterval}
}

func (s *supervisor) apply(ctx context.Context, cfg *config.Config) {
	s.global = cfg

	desired := map[int]config.SyncConfig{}
	for _, sc := range cfg.SyncConfigs {
		if sc.Enable {
			desired[sc.ID] = sc
		}
	}

	// Published on every reload, and per process rather than per task: every
	// other gauge here is keyed by task and disappears with it, so a control
	// database that came up empty -- a volume that did not mount -- produced no
	// series at all. "Nothing is configured" and "nothing is running" then look
	// exactly like "the exporter is not there", which is the one reading nobody
	// can alert on.
	metrics.SetTaskCounts(len(cfg.SyncConfigs), len(desired))

	for id, task := range s.running {
		wanted, keep := desired[id]
		if keep && fingerprint(wanted) == task.fingerprint {
			continue
		}
		if keep {
			s.log.Infof("Task %d has changed, restarting it", id)
		} else {
			s.log.Infof("Task %d is no longer enabled, stopping it", id)
		}
		s.stop(id)
	}

	for id, sc := range desired {
		existing, already := s.running[id]
		switch {
		case !already:
			s.start(ctx, sc)
		case existing.exited():
			s.reconsider(ctx, sc, existing)
		}
	}

	s.setTasks(cfg.SyncConfigs)
	s.applyMonitoring(ctx, cfg)
}

func (s *supervisor) setTasks(tasks []config.SyncConfig) {
	s.tasksMu.Lock()
	defer s.tasksMu.Unlock()
	s.tasks = tasks
}

// currentTasks reports the task list as of the last reload, for the monitors.
func (s *supervisor) currentTasks() []config.SyncConfig {
	s.tasksMu.RLock()
	defer s.tasksMu.RUnlock()
	return s.tasks
}

// reconsider decides what to do about a task that stopped by itself. Nothing
// used to: its goroutine returned, its fingerprint was unchanged, and it was
// never looked at again.
func (s *supervisor) reconsider(ctx context.Context, sc config.SyncConfig, task *runningTask) {
	if task.blocked {
		return
	}

	if domain.IsUnrecoverable(task.err) {
		// Restarting would fail identically for as long as anybody let it, and the
		// looping would bury the one thing somebody needs to be told.
		task.blocked = true
		metrics.SetTaskBlocked(taskLabels(sc), true)
		s.log.Errorf("Task %d has stopped and will not be restarted: %v. "+
			"Replication for it has halted until this is dealt with.", sc.ID, task.err)
		return
	}

	if time.Now().Before(task.nextAttempt) {
		return
	}

	attempts := task.attempts
	wait := restartBackoff << attempts
	if wait > maxRestartBackoff || wait <= 0 {
		wait = maxRestartBackoff
	}

	s.log.Warnf("Task %d stopped (%v); restarting it, attempt %d",
		sc.ID, task.err, attempts+1)
	metrics.CountRestart(taskLabels(sc))

	s.start(ctx, sc)
	if restarted, ok := s.running[sc.ID]; ok {
		restarted.attempts = attempts + 1
		restarted.nextAttempt = time.Now().Add(wait)
	}
}

// taskLabels identify a task in the supervisor's metrics — deliberately the
// subset every engine agrees on, so a dashboard can sum across them.
func taskLabels(sc config.SyncConfig) metrics.Labels {
	return metrics.Labels{
		"task":   strconv.Itoa(sc.ID),
		"engine": domain.EngineLabel(sc.Type),
	}
}

func (s *supervisor) start(parentCtx context.Context, sc config.SyncConfig) {
	labels := taskLabels(sc)
	s.tasksMu.Lock()
	before, ran := s.reported[sc.ID]
	s.reported[sc.ID] = labels
	s.tasksMu.Unlock()
	if ran && before["engine"] != labels["engine"] {
		// Of another kind than it was, so what it said then says nothing about it:
		// left standing, its task_up=0 reads as a task that is down for as long as
		// this process runs.
		metrics.Default.Forget(before)
		metrics.ForgetRowCounts(metrics.Labels{"task": before["task"]})
	}

	syncer := s.build(sc, s.global, s.log)
	if syncer == nil {
		// Recorded as blocked rather than left out of the map. A task that is not
		// in it is one the next reconcile starts again, and reconcile runs every
		// ten seconds -- so this used to log the same line for ever and bury
		// whatever else was being reported. Editing the type changes the
		// fingerprint, which is what gets it tried again.
		s.log.Errorf("Task %d has an unknown sync type %q and will not be started",
			sc.ID, sc.Type)
		done := make(chan struct{})
		close(done)
		s.running[sc.ID] = &runningTask{
			fingerprint: fingerprint(sc),
			cancel:      func() {},
			done:        done,
			blocked:     true,
			labels:      labels,
		}
		metrics.SetTaskBlocked(labels, true)
		return
	}

	ctx, cancel := context.WithCancel(parentCtx)
	done := make(chan struct{})
	task := &runningTask{fingerprint: fingerprint(sc), cancel: cancel, done: done,
		labels: labels}
	s.running[sc.ID] = task

	go func() {
		defer close(done)
		// Whatever this task was reporting stops being true when it returns.
		// Its own deferred SetTaskUp(false) has already run by here, so what is
		// left standing is the lag, the queue depth and the retention window it
		// had while it was healthy -- and an alert reading a gauge that never
		// moves again never fires. Clearing them makes the series absent, and
		// leaves task_up=0 as the thing to alert on.
		defer func() {
			metrics.Default.ForgetStale(labels)
			s.tasksMu.RLock()
			now := s.reported[sc.ID]
			s.tasksMu.RUnlock()
			if now["engine"] != labels["engine"] {
				// It took so long to stop that the task runs as another kind already.
				metrics.Default.Forget(labels)
			}
		}()
		// A panic here used to end the process, and with it every other task: four
		// replication links stopped because one of them dereferenced something.
		// It becomes this task's error, which reconsider restarts with backoff --
		// and the pipeline resumes from its stored position, so the restart begins
		// from a point the target agrees with.
		task.err = resilience.Guard(func() error { return syncer(ctx) })
	}()
	metrics.SetTaskBlocked(labels, false)
	warnAboutRetiredPaths(sc, s.log)
	s.log.Infof("Task %d (%s) started", sc.ID, sc.Type)
}

// warnAboutRetiredPaths reports the position paths that no longer do anything.
//
// Positions live in the target database now, and nothing is written to any of
// these. Accepting a path and doing nothing with it is worse than rejecting
// it: somebody configures one and believes there is a local copy of the
// position to fall back on.
//
// Two of them used to double as "leave a target that already holds rows
// alone", which was a different decision wearing this name. That gate is gone
// -- whether a copy is owed is read from the position on the target -- so all
// three are inert and say so alike.
func warnAboutRetiredPaths(sc config.SyncConfig, log *logrus.Logger) {
	for _, retired := range []struct{ name, value string }{
		{"redis_position_path", sc.RedisPositionPath},
		{"mysql_position_path", sc.MySQLPositionPath},
		{"mongodb_resume_token_path", sc.MongoDBResumeTokenPath},
	} {
		if retired.value == "" {
			continue
		}
		log.Warnf("Task %d: %s (%s) no longer does anything. Positions are kept in "+
			"the target database, and nothing is written to this path.",
			sc.ID, retired.name, retired.value)
	}
}

func (s *supervisor) stop(id int) {
	task, ok := s.running[id]
	if !ok {
		return
	}
	delete(s.running, id)

	task.cancel()
	select {
	case <-task.done:
	case <-time.After(drainTimeout):
		s.log.Warnf("Task %d did not finish within %v of being asked to stop",
			id, drainTimeout)
	}
	// TaskBlocked survives ForgetStale, so nothing else takes a stopped task's 1 away.
	metrics.SetTaskBlocked(task.labels, false)
}

// stopAll asks every task to stop and waits for them together, so shutdown
// takes one drain timeout rather than one per task.
func (s *supervisor) stopAll() {
	for _, task := range s.running {
		task.cancel()
	}

	// A context rather than time.After: the timer channel carries one value, so
	// the first task to time out consumed it and every task after that waited on
	// a channel that would never fire again. Two stuck tasks therefore hung
	// shutdown here, and the clean-up below -- clearing the running set and
	// cancelling the monitors -- was never reached. A cancelled context's
	// channel stays closed, so every remaining task sees the deadline.
	drained, past := context.WithTimeout(context.Background(), drainTimeout)
	defer past()
	for id, task := range s.running {
		select {
		case <-task.done:
		case <-drained.Done():
			s.log.Warnf("Task %d did not finish within %v of being asked to stop; "+
				"whatever it had buffered is lost", id, drainTimeout)
		}
	}
	s.running = map[int]*runningTask{}

	if s.monitorCancel != nil {
		s.monitorCancel()
		s.monitorCancel = nil
	}
	// Cancelling only asks. Every monitor writes to the control database, so
	// returning early leaves goroutines opening SQLite after the process believes
	// it stopped.
	app.WaitForWatchers()
}

// applyMonitoring brings the process-wide watchers into line. Lag alerting runs
// whatever the row-count switch says: how far behind the copy is, is not an
// optional statistic.
func (s *supervisor) applyMonitoring(ctx context.Context, cfg *config.Config) {
	wanted := globalFingerprint(cfg)
	if wanted == s.monitorFingerprint && s.monitorCancel != nil {
		return
	}
	s.monitorFingerprint = wanted

	if s.monitorCancel != nil {
		s.monitorCancel()
	}
	monitorCtx, cancel := context.WithCancel(ctx)
	s.monitorCancel = cancel

	s.lagAlerting.Start(monitorCtx, cfg, s.log, s.currentTasks)
	app.StartConsistencyChecks(monitorCtx, cfg, s.log, s.currentTasks)
	if cfg.EnableTableRowCountMonitoring {
		app.StartRowCountMonitoring(monitorCtx, cfg, s.log, rowCountInterval(cfg), s.currentTasks)
	}
}

// syncerFor reports the Start function for a task's engine, or nil when this
// build does not replicate it. The comparison folds case, as the monitoring
// side already did.
func syncerFor(sc config.SyncConfig, global *config.Config, log *logrus.Logger) func(context.Context) error {
	switch strings.ToLower(strings.TrimSpace(sc.Type)) {
	case "mongodb":
		return func(ctx context.Context) error {
			return replicationapp.NewMongoDBSyncer(sc, global, log).Start(ctx)
		}
	case "mysql", "mariadb":
		return func(ctx context.Context) error {
			return replicationapp.NewMySQLSyncer(sc, log).Start(ctx)
		}
	case dsn.MySQLToMongoDB:
		return func(ctx context.Context) error {
			return replicationapp.NewMySQLToMongoDBSyncer(sc, log).Start(ctx)
		}
	case "postgresql":
		return func(ctx context.Context) error {
			return replicationapp.NewPostgreSQLSyncer(sc, log).Start(ctx)
		}
	case "redis":
		return func(ctx context.Context) error {
			return replicationapp.NewRedisSyncer(sc, log).Start(ctx)
		}
	}
	return nil
}

// runSyncTasks keeps the running syncers in step with the stored configuration
// until its context is cancelled.
func runSyncTasks(parentCtx context.Context, log *logrus.Logger, cfg *config.Config) {
	newSupervisor(log).run(parentCtx, cfg)
}

func (s *supervisor) run(parentCtx context.Context, cfg *config.Config) {
	s.apply(parentCtx, cfg)

	ticker := time.NewTicker(s.reloadEvery)
	defer ticker.Stop()

	for {
		select {
		case <-parentCtx.Done():
			s.stopAll()
			return
		case <-ticker.C:
			newConfig, err := config.NewConfig()
			if err != nil {
				// One unreadable read is no reason to stop replicating; the tasks go on
				// with the configuration they have.
				s.log.Errorf("Could not re-read the configuration, keeping the "+
					"running tasks as they are: %v", err)
				continue
			}
			s.apply(parentCtx, newConfig)
		}
	}
}

// purgeCheckpointsFor removes what a deleted task left on its target.
//
// The dispatch lives here because this is where the engines are already known.
// The app package that deletes a task neither knows them nor should learn them,
// so it calls this through a hook set at start-up.
func purgeCheckpointsFor(sc config.SyncConfig) error {
	ctx, cancel := context.WithTimeout(context.Background(), purgeTimeout)
	defer cancel()

	switch strings.ToLower(strings.TrimSpace(sc.Type)) {
	case "mongodb":
		return mongodb.PurgeCheckpoints(ctx, sc)
	case "mysql", "mariadb":
		return mysql.PurgeCheckpoints(ctx, sc)
	case dsn.MySQLToMongoDB:
		return mysqlmongo.PurgeCheckpoints(ctx, sc)
	case "redis":
		return redis.PurgeCheckpoints(ctx, sc)
	}
	// PostgreSQL shares the SQL store, but nothing wires a purge for it yet, and
	// saying so beats reporting a clean-up that did not happen.
	return fmt.Errorf("no clean-up is implemented for %q", sc.Type)
}

const purgeTimeout = 30 * time.Second
