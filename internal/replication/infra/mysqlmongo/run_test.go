package mysqlmongo

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
)

// Every task is in one process, and a panic on a goroutine that nothing guards
// ends it with all of them.
func TestAPanicWhileTheSourceIsWatchedEndsTheRunAlone(t *testing.T) {
	ctx, end := context.WithCancelCause(context.Background())
	defer end(nil)
	r := &run{ctx: ctx, end: end}

	r.watchSource(ctx, nil, logrus.New(), time.Millisecond) // no connection to ask
	if err := r.why(ctx.Err()); err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Errorf("the run ended with %v, want what went wrong", err)
	}
}

func TestTheSourceIsWatchedForAsLongAsTheRunLasts(t *testing.T) {
	ctx, end := context.WithCancelCause(context.Background())
	r := &run{ctx: ctx, end: end}

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		r.watchSource(ctx, nil, logrus.New(), time.Hour)
	}()
	end(nil)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the source is still being watched after the run has ended")
	}
}

type applied struct {
	batches   [][]*domain.Event
	positions []domain.Position
}

func (a *applied) Apply(_ context.Context, runs [][]*domain.Event, pos domain.Position) (bool, error) {
	a.batches = append(a.batches, runs...)
	a.positions = append(a.positions, pos)
	return true, nil
}

func TestALargeTransactionIsWrittenInOrderWithThePositionLast(t *testing.T) {
	events := make([]*domain.Event, 2*writesPerTransaction+1)
	for i := range events {
		events[i] = &domain.Event{Bytes: i}
	}
	for name, runs := range map[string][][]*domain.Event{
		"one run":  {events},
		"two runs": {events[:10], events[10:]},
	} {
		next := &applied{}
		if _, err := (&splitter{Next: next}).Apply(context.Background(), runs, domain.Position{Payload: "end"}); err != nil {
			t.Fatal(err)
		}
		if got := slices.Concat(next.batches...); !slices.Equal(got, events) {
			t.Errorf("%s: %d changes written, want all %d in their order", name, len(got), len(events))
		}
		if len(next.positions) != 3 || !next.positions[0].IsZero() || !next.positions[1].IsZero() || next.positions[2].Payload != "end" {
			t.Errorf("%s: positions %v, want the last write alone to have one", name, next.positions)
		}
	}
}

func TestARefusalIsRecordedBeforeTheRunIsOverOrNotAtAll(t *testing.T) {
	var last lastWord
	over := make(chan struct{})
	recorded := false
	last.record(func() {
		go func() { last.close(); close(over) }() // the run ends over the refusal
		select {
		case <-over:
			t.Error("the run was over before the refusal was recorded")
		case <-time.After(50 * time.Millisecond):
		}
		recorded = true
	})
	<-over
	if !recorded {
		t.Error("nothing was recorded")
	}
	late := make(chan struct{})
	go func() {
		defer close(late)
		last.record(func() { t.Error("recorded once the connection was closed") })
	}()
	select {
	case <-late:
	case <-time.After(5 * time.Second):
		t.Fatal("a stream that came later waits for good")
	}
}
