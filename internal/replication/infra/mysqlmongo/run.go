package mysqlmongo

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/retail-ai-inc/sync/internal/platform/resilience"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/internal/replication/infra/checkpoint"
	"github.com/retail-ai-inc/sync/internal/replication/infra/mysql"
)

// runKey is where the run that owns the task's target is named.
const runKey = "run"

// run is one start of a task, and the right to write that comes with it.
//
// The direction claim keeps a second process from starting while the first is
// alive, and goes by time to tell whether it is. A process suspended for longer
// than that is replaced, and knows nothing of it when it wakes: both then wrote,
// each at its own place in the binlog, and an old row could land on a newer one
// after the only process that would have corrected it had gone past. So each
// start puts its name beside the position, and whatever a run writes, it writes
// in transactions that begin with mine. That goes for a position on its own as
// well: a run is where its task keeps how far it has got, see Save.
type run struct {
	store *checkpoint.MongoStore
	name  string
	ctx   context.Context
	end   context.CancelCauseFunc
	// tables are those whose foreign keys are looked at while the run lasts.
	tables []sourceTable
}

var errReplaced = errors.New("another process has taken this task over, so this one stops writing")

func takeOver(ctx context.Context, store *checkpoint.MongoStore) (context.Context, *run, error) {
	r := &run{store: store, name: rand.Text()}
	// This waits for the transactions of the run before to end, see mine.
	if err := store.Save(ctx, runKey, r.name); err != nil {
		return nil, nil, err
	}
	r.ctx, r.end = context.WithCancelCause(ctx)
	return r.ctx, r, nil
}

// mine reports whether this run still owns the target, and ends it if not.
//
// It writes to the record a run that takes over writes to, so the two cannot
// both go on: the next run begins once every transaction that has asked is over,
// and one that asks after that is refused. Only read, the name would still be
// this run's in a transaction that was open meanwhile, and what that commits
// later, old rows or an old position, nobody would correct.
func (r *run) mine(ctx context.Context) error {
	owned, err := r.store.Touch(ctx, runKey, r.name)
	if err != nil {
		return err
	}
	if !owned {
		r.end(errReplaced)
		return errReplaced
	}
	return nil
}

// Load reads what a run of this task has recorded, this one or one before it.
func (r *run) Load(ctx context.Context, key string) (string, error) { return r.store.Load(ctx, key) }

// Save records how far this run has got, where no rows carry that in their own
// transaction: during the first copy, and past changes that are none of this
// task's. A run that has been replaced records nothing, or the one that replaced
// it would go on from a place it had long left behind.
func (r *run) Save(ctx context.Context, key, payload string) error {
	session, err := r.store.Database.Client().StartSession()
	if err != nil {
		return fmt.Errorf("start a session: %w", err)
	}
	defer session.EndSession(ctx)

	_, err = session.WithTransaction(ctx, func(sc context.Context) (interface{}, error) {
		if err := r.mine(sc); err != nil {
			return nil, err
		}
		return nil, r.store.SaveIn(sc, key, payload)
	}, options.Transaction().
		SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority()))
	return err
}

// why gives what ended the run in place of the cancellation it caused.
func (r *run) why(err error) error {
	if cause := context.Cause(r.ctx); cause != nil && !errors.Is(cause, context.Canceled) &&
		!errors.Is(cause, context.DeadlineExceeded) {
		return cause
	}
	return err
}

// sourceCheckEvery is how long the source may log less than whole rows, or be
// one that has lost transactions, before the task stops over it.
const sourceCheckEvery = time.Minute

// watchSource ends the run over what it finds, a panic included: on a goroutine
// of its own, one would end the process and every other task with it.
func (r *run) watchSource(ctx context.Context, source *sql.DB, log logrus.FieldLogger, every time.Duration) {
	if err := resilience.Guard(func() error { return r.sourceFails(ctx, source, log, every) }); err != nil {
		r.end(err)
	}
}

// sourceFails waits until there is a reason to stop reading the source, and
// returns nil when the run ends before that.
func (r *run) sourceFails(ctx context.Context, source *sql.DB, log logrus.FieldLogger, every time.Duration) error {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		err := mysql.CheckLogging(ctx, source)
		if err == nil {
			err = refuseCascades(ctx, source, r.tables)
		}
		if err == nil {
			var position string
			if position, err = r.store.Load(ctx, ""); err == nil {
				err = mysql.CheckContinues(ctx, source, position)
			}
		}
		if domain.IsUnrecoverable(err) {
			return err
		}
		if err != nil && ctx.Err() == nil {
			log.Debugf("%s Could not check the source: %v", logTag, err)
		}
	}
}

// writesPerTransaction bounds one transaction on the target. MongoDB ends one
// that has been open for a minute, and it would be refused as often as tried.
const writesPerTransaction = 2000

// splitter writes a source transaction too large for one on the target as
// several, in order, and records the position with the last. Until then a reader
// of the target can see part of it. Nothing is lost by a stop in between: the
// position is still before all of it, and each write is a whole row.
type splitter struct{ Next domain.Applier }

func (s *splitter) Apply(ctx context.Context, runs [][]*domain.Event, pos domain.Position) (bool, error) {
	var events []*domain.Event
	if len(runs) == 1 { // as StreamOrder always gives them
		events = runs[0]
	} else {
		events = slices.Concat(runs...)
	}
	for len(events) > writesPerTransaction {
		if _, err := s.Next.Apply(ctx, [][]*domain.Event{events[:writesPerTransaction]}, domain.Position{}); err != nil {
			return false, fmt.Errorf("write part of a large transaction: %w", err)
		}
		events = events[writesPerTransaction:]
	}
	return s.Next.Apply(ctx, [][]*domain.Event{events}, pos)
}
