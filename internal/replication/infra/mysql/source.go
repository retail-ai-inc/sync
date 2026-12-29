package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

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
//
// The event's table is as it was when the event was written. whole is false for
// a delete whose row was logged in part, which has a key and not much else.
type RowRenderer func(e *canal.RowsEvent, whole bool) ([]*domain.Event, error)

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
//
// The shapes of the tables are pinned with it. They are read on both sides of
// the position and have to agree, or an ALTER between the two would be in the
// shape already when the stream comes to it.
func PinPosition(ctx context.Context, source *sql.DB, cfg config.SyncConfig, tables []string) (domain.Position, error) {
	database := dsn.GetDatabaseName(cfg.Type, cfg.SourceConnection)
	for attempt := 1; ; attempt++ {
		before, err := readShapes(ctx, source, database, tables)
		if err != nil {
			return domain.Position{}, err
		}
		pinned, err := pinPosition(ctx, source, cfg)
		if err != nil {
			return domain.Position{}, err
		}
		pinned.Shapes, err = readShapes(ctx, source, database, tables)
		if err != nil {
			return domain.Position{}, err
		}
		if pinned.Shapes != before {
			if attempt == pinAttempts {
				return domain.Position{}, fmt.Errorf("the source's tables kept being altered while " +
					"the starting position was read")
			}
			continue
		}
		payload, err := checkpoint.Encode(*pinned)
		if err != nil {
			return domain.Position{}, fmt.Errorf("encode the pinned position: %w", err)
		}
		return domain.Position{Payload: payload}, nil
	}
}

// CheckLogging refuses a source that has stopped logging whole rows. The check
// made at the start says nothing about a setting changed since, and what is
// written meanwhile is logged as statements this cannot read, or in part.
func CheckLogging(ctx context.Context, source *sql.DB) error {
	for name, want := range map[string]string{"binlog_format": "ROW", "binlog_row_image": "FULL"} {
		value, err := globalVariable(ctx, source, name)
		if err != nil {
			return fmt.Errorf("read %s from the source: %w", name, err)
		}
		if value != "" && !strings.EqualFold(value, want) {
			return domain.Unrecoverable("the source's %s was changed to %s. Changes made since "+
				"cannot all be read from the binlog. Set it back to %s, then delete this task and "+
				"create it again to copy the table over", name, value, want)
		}
	}
	return nil
}

// CheckContinues refuses a position holding transactions the source does not
// have: a source restored from a backup, or a replica promoted before it had
// caught up. MySQL numbers its next transactions with the lost ones' numbers,
// and a stream that has those already would pass over the new ones.
func CheckContinues(ctx context.Context, source *sql.DB, payload string) error {
	stored := &binlogCheckpoint{}
	if ok, err := checkpoint.Decode(payload, stored); err != nil || !ok || stored.GTID == "" {
		return err
	}
	var lost string
	// More than once: a transaction is sent to the stream a moment before the
	// source counts it as executed.
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2 * time.Second):
			}
		}
		if err := source.QueryRowContext(ctx, "SELECT GTID_SUBTRACT(?, @@GLOBAL.gtid_executed)",
			stored.GTID).Scan(&lost); err != nil {
			return fmt.Errorf("compare this task's position with the source's: %w", err)
		}
		if lost == "" {
			return nil
		}
	}
	return domain.Unrecoverable("the source no longer has transactions this task has already "+
		"applied (%s), so it has been restored to an earlier time or replaced by a copy that was "+
		"behind. The target may hold rows the source lost, and new rows on the source can take "+
		"their ids. Compare the newest rows on both sides, then delete this task and create it "+
		"again to copy the table over", lost)
}

func pinPosition(ctx context.Context, source *sql.DB, cfg config.SyncConfig) (*binlogCheckpoint, error) {
	conn, err := source.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("open a source connection: %w", err)
	}
	defer conn.Close()

	pinned, err := (&MySQLSyncer{cfg: cfg}).sourceCheckpoint(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("read the source's binlog coordinates: %w", err)
	}
	if pinned.GTID == "" {
		return nil, domain.Unrecoverable(
			"the source reports no executed GTID set, and a first copy made in batches " +
				"needs one to know which transactions its reads already hold. Set " +
				"gtid_mode=ON and enforce_gtid_consistency=ON on the source")
	}
	pinned.Source = dsn.Endpoint(cfg.Type, cfg.SourceConnection)

	return pinned, nil
}
