//go:build integration

package mysql

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"

	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/test/harness"
)

// canal turns each change into an event on a goroutine of its own. A panic there
// ended the process, and with it every other task.
func TestAPanicWhileAChangeIsReadEndsTheStreamAlone(t *testing.T) {
	src, tgt := open(t, harness.MySQLSource, sourceDB), open(t, harness.MySQLTarget, targetDB)
	table := harness.UniqueName("panics")
	createSourceTable(t, src, tgt, table)

	cfg := syncTask(t, table)
	from, err := PinPosition(context.Background(), src, cfg, []string{table})
	if err != nil {
		t.Fatalf("PinPosition: %v", err)
	}
	r := &Reader{Config: cfg, Logger: quietLogger(), Source: src,
		Render: func(*canal.RowsEvent, bool) ([]*domain.Event, error) { panic("a row nobody thought of") }}
	if err := r.Open(context.Background(), from); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	mustExec(t, src, "INSERT INTO "+table+" VALUES (1, 'x')")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for err == nil {
		_, err = r.Next(ctx) // positions come first
	}
	if !strings.Contains(err.Error(), "a row nobody thought of") {
		t.Errorf("Next = %v, want the panic as an error of this stream", err)
	}

	closed := make(chan error, 1)
	go func() { closed <- r.Close() }()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Error("the stream could not be closed after the panic, so the task would not start again")
	}
}
