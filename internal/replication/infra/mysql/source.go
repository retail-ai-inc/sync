package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
)

// What an engine with a MySQL source and some other target needs from here: the
// binlog stream, the source checks and a position to start from. None of it
// knows what the target is.

// RowRenderer turns one row event into changes for a target that is not SQL.
// Every event it returns carries its own key, because what addresses a record
// there is the renderer's decision. Nothing returned means nothing to apply.
type RowRenderer func(e *canal.RowsEvent) ([]*domain.Event, error)

// CheckSource refuses, or warns about, a source whose binlog this cannot
// replicate correctly.
func CheckSource(ctx context.Context, cfg config.SyncConfig, log logrus.FieldLogger) error {
	return (&Syncer{cfg: cfg, logger: log}).checkSource(ctx)
}

// PinPosition reads where the source's binlog stands now, for a copy that is
// made of ordinary reads rather than one consistent snapshot.
//
// It is only safe for a copy whose every read happens after this returns, and
// whose target is written by upserts: a row is then either in the copy or in the
// stream, and usually in both.
//
// A source without GTIDs is refused. The executed GTID set only names
// transactions the storage engine has committed, so a later read sees all of
// them; the file and offset move when a transaction is written to the log, a
// moment earlier, and one caught in between is in neither the copy nor the
// stream.
func PinPosition(ctx context.Context, source *sql.DB, cfg config.SyncConfig) (domain.Position, error) {
	conn, err := source.Conn(ctx)
	if err != nil {
		return domain.Position{}, fmt.Errorf("open a source connection: %w", err)
	}
	defer conn.Close()

	pinned, err := (&MySQLSyncer{cfg: cfg}).sourceCheckpoint(ctx, conn)
	if err != nil {
		return domain.Position{}, fmt.Errorf("read the source's binlog coordinates: %w", err)
	}
	if pinned.GTID == "" {
		return domain.Position{}, domain.Unrecoverable(
			"the source reports no executed GTID set, and a first copy made in batches " +
				"needs one to know which transactions its reads already hold. Set " +
				"gtid_mode=ON and enforce_gtid_consistency=ON on the source")
	}
	pinned.Source = dsn.Endpoint(cfg.Type, cfg.SourceConnection)

	payload, err := checkpoint.Encode(*pinned)
	if err != nil {
		return domain.Position{}, fmt.Errorf("encode the pinned position: %w", err)
	}
	return domain.Position{Payload: payload}, nil
}
