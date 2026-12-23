package app

import (
	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/replication/infra"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mongodb"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mysql"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mysqlmongo"
	"github.com/retail-ai-inc/sync/internal/replication/infra/postgresql"
	"github.com/retail-ai-inc/sync/internal/replication/infra/redis"
	"github.com/sirupsen/logrus"
)

// StartTask marks a task as running.
//
// It only flips the stored status: the syncer that does the replicating is
// started once, at process start, from the configuration as it was then. A task
// started through this endpoint does not begin replicating until the process
// restarts (T-009).
func StartTask(id string) error { return infra.SetEnable(id, true) }

// StopTask marks a task as stopped. The running syncer is not signalled either
// (T-010).
func StopTask(id string) error { return infra.SetEnable(id, false) }

// The engine adapters, constructed by the process entry point once per
// configured task. MySQL, MongoDB and Redis run through the shared pipeline:
// batches cut only on source transaction boundaries, each batch applied
// atomically with the position that points past it.
func NewMongoDBSyncer(cfg config.SyncConfig, globalConfig *config.Config, logger *logrus.Logger) *mongodb.Syncer {
	return mongodb.NewSyncer(cfg, globalConfig, logger)
}

func NewMySQLSyncer(cfg config.SyncConfig, logger *logrus.Logger) *mysql.Syncer {
	return mysql.NewSyncer(cfg, logger)
}

// NewMySQLToMongoDBSyncer replicates MySQL tables into MongoDB collections: the
// MySQL engine's binlog stream in front of the MongoDB engine's applier.
func NewMySQLToMongoDBSyncer(cfg config.SyncConfig, logger *logrus.Logger) *mysqlmongo.Syncer {
	return mysqlmongo.NewSyncer(cfg, logger)
}

func NewPostgreSQLSyncer(cfg config.SyncConfig, logger *logrus.Logger) *postgresql.Syncer {
	return postgresql.NewPostgreSQLSyncer(cfg, logger)
}

func NewRedisSyncer(cfg config.SyncConfig, logger *logrus.Logger) *redis.Syncer {
	return redis.NewSyncer(cfg, logger)
}
