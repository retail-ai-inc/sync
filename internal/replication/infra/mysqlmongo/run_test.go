package mysqlmongo

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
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
