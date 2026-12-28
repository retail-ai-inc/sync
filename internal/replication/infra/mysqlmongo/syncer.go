// Package mysqlmongo replicates MySQL tables into MongoDB collections.
//
// It is the source half of the MySQL engine in front of the target half of the
// MongoDB one: the binlog reader and its checks from the first, the
// transactional applier and its position store from the second. What is its own
// is what lies between them — turning a row into a document — and a first copy
// that suits a table too large to read in one transaction.
package mysqlmongo

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/schema"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/platform/metrics"
	"github.com/retail-ai-inc/sync/internal/replication/app/pipeline"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
	"github.com/retail-ai-inc/sync/internal/replication/infra/ddlack"
	"github.com/retail-ai-inc/sync/internal/replication/infra/directionlock"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mongodb"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mysql"
	"github.com/retail-ai-inc/sync/internal/replication/infra/security"
)

const (
	engineName = "MySQL->MongoDB"
	logTag     = "[" + engineName + "]"
)

// Syncer replicates the tables one task names.
type Syncer struct {
	cfg    config.SyncConfig
	logger logrus.FieldLogger
}

func NewSyncer(cfg config.SyncConfig, logger *logrus.Logger) *Syncer {
	return &Syncer{cfg: cfg, logger: logger}
}

func (s *Syncer) Start(ctx context.Context) error {
	if err := security.CheckKeyForMappings(s.cfg.Mappings); err != nil {
		return domain.Unrecoverable("%v", err)
	}

	sourceDB := dsn.GetDatabaseName(dsn.SourceType(s.cfg.Type), s.cfg.SourceConnection)
	targetDB := dsn.GetDatabaseName(dsn.TargetType(s.cfg.Type), s.cfg.TargetConnection)
	if err := checkMappings(s.cfg.Mappings, sourceDB, targetDB); err != nil {
		return err
	}
	sourceAddress := dsn.Endpoint(dsn.SourceType(s.cfg.Type), s.cfg.SourceConnection)
	targetAddress := dsn.Endpoint(dsn.TargetType(s.cfg.Type), s.cfg.TargetConnection)

	labels := metrics.Labels{"task": fmt.Sprint(s.cfg.ID), "engine": domain.EngineLabel(s.cfg.Type)}
	metrics.SetTaskInfo(labels, sourceAddress, targetAddress)

	connection, err := mysqldriver.ParseDSN(s.cfg.SourceConnection)
	if err != nil {
		return fmt.Errorf("open the source: %w", err)
	}
	// Every query names its database. A connection made for one that has been
	// dropped would fail, and the binlog could not be asked what happened.
	connection.DBName = ""
	connector, err := mysqldriver.NewConnector(connection)
	if err != nil {
		return fmt.Errorf("open the source: %w", err)
	}
	source := sql.OpenDB(connector)
	defer source.Close()

	client, err := mongodb.Connect(ctx, s.cfg.TargetConnection)
	if err != nil {
		return fmt.Errorf("connect to the target: %w", err)
	}
	defer func() { _ = client.Disconnect(context.Background()) }()
	target := client.Database(targetDB)

	// Nothing is read or written until the direction is agreed.
	release, err := directionlock.Hold(ctx, &directionlock.Guard{
		TaskID: s.cfg.ID,
		Source: &directionlock.SQLStore{DB: source, Schema: sourceDB, Address: sourceAddress},
		Target: &directionlock.MongoStore{Database: target, Address: targetAddress},
	}, s.logger, engineName)
	if err != nil {
		if directionlock.IsBlocking(err) {
			return domain.Unrecoverable("%v", err)
		}
		return fmt.Errorf("%w", err)
	}
	defer release()

	metrics.SetTaskUp(labels, true)
	defer metrics.SetTaskUp(labels, false)

	// The MySQL half reads the task as its own, so it is told the source's engine
	// rather than the pair's name.
	asSource := s.cfg
	asSource.Type = dsn.SourceType(s.cfg.Type)

	// Everything that can be found wrong before the copy costs nothing to find;
	// found after it, it costs the copy.
	if err := mysql.CheckSource(ctx, asSource, s.logger); err != nil {
		return err
	}
	tables, err := describeTables(ctx, source, sourceDB, s.cfg.Mappings)
	if err != nil {
		return err
	}
	if err := checkCollections(ctx, target, tables); err != nil {
		return err
	}

	store := &checkpoint.MongoStore{Database: target, TaskID: s.cfg.ID}
	// Before the position is read: from here on nobody else moves it.
	ctx, run, err := takeOver(ctx, store)
	if err != nil {
		return err
	}
	defer run.end(nil)
	if refused, err := run.Load(ctx, refusedKey); err != nil {
		return fmt.Errorf("read what the first copy stopped at: %w", err)
	} else if refused != "" {
		return startOver(refused)
	}
	position, err := run.Load(ctx, "")
	if err != nil {
		return fmt.Errorf("read the stored position: %w", err)
	}
	if err := mysql.CheckContinues(ctx, source, position); err != nil {
		return err
	}
	run.tables = tables
	go run.watchSource(ctx, source, s.logger, sourceCheckEvery)
	if err := forgetFinishedCopy(ctx, run); err != nil {
		return err
	}

	snapshotter := &Snapshotter{
		Config: asSource, Source: source, Target: target, Tables: tables,
		Progress: run, Logger: s.logger, Labels: labels, Fence: run.mine,
	}
	if err := snapshotter.loadCopied(ctx); err != nil {
		return err
	}
	rows := &renderer{Mappings: s.cfg.Mappings, Logger: s.logger, CopyMissed: snapshotter.Missed}
	var last lastWord
	defer last.close()
	reader := &mysql.Reader{
		Config: asSource, Logger: s.logger, Labels: labels,
		Render: rows.render, Source: source,
		NewKey: func(before, after *schema.Table) bool {
			return newKey(before, after) || (snapshotter.Copying() && newOrder(before, after))
		},
		AllowDDL: func(statement string) (bool, error) {
			return ddlack.Consume(ctx, s.cfg.ID, statement)
		},
		StartOver: func(refused string) error {
			if !snapshotter.Copying() {
				return nil
			}
			err := startOver(refused)
			last.record(func() {
				// Ended first: the pipeline would finish the copy, which can take hours, and
				// a copy that fails over the same change would end the run as one to try again.
				run.end(err)
				saving, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				defer cancel()
				if saveErr := run.Save(saving, refusedKey, refused); saveErr != nil {
					s.logger.Errorf("%s Could not record what the first copy stopped at: %v", logTag, saveErr)
				}
			})
			return err
		},
		OnRetained: func(what string) {
			if snapshotter.Copying() {
				s.logger.Errorf("%s The source ran %s while the first copy was still running. "+
					"Rows of that partition the copy had not reached are gone from the source "+
					"and are not in MongoDB", logTag, what)
			}
		},
	}
	defer reader.Close()

	runner := &pipeline.Runner{
		Reader: reader,
		// Always in a transaction. The setting that turns it off trades the
		// position's guarantee for speed, which is no trade for an archive to make.
		Applier: &splitter{Next: &mongodb.Applier{
			Client:         client,
			TargetDatabase: targetDB,
			Mappings:       s.cfg.Mappings,
			Checkpoints:    store, // in the transaction that asks the fence
			Logger:         s.logger,
			Labels:         labels,
			Fence:          run.mine,
			Name:           rowOf,
		}},
		Snapshotter: snapshotter,
		Checkpoints: run,
		Opts: pipeline.Options{
			// In the order the binlog held them, for the reason the MySQL engine gives.
			StreamOrder: true,
			Labels:      labels,
			Logger:      s.logger,
			Engine:      engineName,
		},
	}

	s.logger.Infof("%s Starting synchronization...", logTag)
	return run.why(runner.Run(ctx))
}

// lastWord lets the stream record why it stopped a run. The run ends meanwhile,
// and must not take the connection away before that is done. A stream that comes
// later than the end records nothing, and does not wait either.
type lastWord struct {
	mu     sync.Mutex
	closed bool
}

func (l *lastWord) record(write func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		write()
	}
}

func (l *lastWord) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
}

// refusedKey is where a statement is kept that was refused during the first copy.
const refusedKey = "refused"

// startOver is what a task stops with from then on.
//
// The rows copied so far are of before the statement and the rest would be of
// after it, and the stream still has to bring the changes made between. Nothing
// an operator does to the target makes the three agree. A copy that went on by
// another primary key even left rows out, and took itself for complete.
func startOver(refused string) error {
	return domain.Unrecoverable("refusing to go past %s: the first copy was not finished, and it cannot be "+
		"continued across this change. It cannot be acknowledged either. Delete this task, correct the target "+
		"if the change asks for it, and create the task again to copy from the start", refused)
}

// forgetFinishedCopy drops the first copy's progress once the task has a
// position. It cannot go when the copy ends: the position is recorded after
// that, and a stop between the two would start the copy over. Left for good, it
// would send a task whose position was cleared, to have it copied again, back to
// the old copy's.
func forgetFinishedCopy(ctx context.Context, store pipeline.Checkpoints) error {
	position, err := store.Load(ctx, "")
	if err != nil {
		return fmt.Errorf("read the stored position: %w", err)
	}
	if position == "" {
		return nil
	}
	progress, err := store.Load(ctx, copyKey)
	if err != nil {
		return fmt.Errorf("read the copy's progress: %w", err)
	}
	if progress == "" {
		return nil
	}
	return store.Save(ctx, copyKey, "")
}

// PurgeCheckpoints removes what a deleted task left on its target.
func PurgeCheckpoints(ctx context.Context, cfg config.SyncConfig) error {
	cfg.Type = dsn.TargetType(cfg.Type)
	return mongodb.PurgeCheckpoints(ctx, cfg)
}
