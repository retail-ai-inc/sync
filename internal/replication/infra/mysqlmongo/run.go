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
// start puts its name beside the position, and every transaction looks for its
// own name first.
type run struct {
	store *checkpoint.MongoStore
	name  string
	ctx   context.Context
	end   context.CancelCauseFunc
}

var errReplaced = errors.New("another process has taken this task over, so this one stops writing")

func takeOver(ctx context.Context, store *checkpoint.MongoStore) (context.Context, *run, error) {
	r := &run{store: store, name: rand.Text()}
	if err := store.Save(ctx, runKey, r.name); err != nil {
		return nil, nil, err
	}
	r.ctx, r.end = context.WithCancelCause(ctx)
	return r.ctx, r, nil
}

// mine reports whether this run still owns the target, and ends it if not.
func (r *run) mine(ctx context.Context) error {
	name, err := r.store.Load(ctx, runKey)
	if err != nil {
		return err
	}
	if name != r.name {
		r.end(errReplaced)
		return errReplaced
	}
	return nil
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
	events := slices.Concat(runs...)
	for len(events) > writesPerTransaction {
		if _, err := s.Next.Apply(ctx, [][]*domain.Event{events[:writesPerTransaction]}, domain.Position{}); err != nil {
			return false, fmt.Errorf("write part of a large transaction: %w", err)
		}
		events = events[writesPerTransaction:]
	}
	return s.Next.Apply(ctx, [][]*domain.Event{events}, pos)
}
