package export

import (
	"context"
	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"strings"
	"testing"
)

func TestBackupExecutorReadsProtectedCredentials(t *testing.T) {
	t.Setenv("SYNC_CONFIG_KEY", strings.Repeat("ab", 32))
	keeper, err := secret.KeeperFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	previous := secret.Default
	secret.Default = keeper
	t.Cleanup(func() { secret.Default = previous })
	plain := `{"database":{"password":"db-secret","url":"mysql://u:url-secret@db"}}`
	sealed, err := secret.SealBackupConfig(plain)
	if err != nil {
		t.Fatal(err)
	}
	db := taskDB(t)
	id := insertBackupTask(t, db, 1, sealed)
	executor := NewBackupExecutor(db)
	task, err := executor.getBackupTask(context.Background(), id)
	if err != nil || !strings.Contains(task.ConfigJSON, "db-secret") || !strings.Contains(task.ConfigJSON, "url-secret") {
		t.Fatalf("credentials not opened for export: %v", err)
	}
	secret.Default = nil
	if _, err := executor.getBackupTask(context.Background(), id); err == nil {
		t.Fatal("export accepted unreadable credentials")
	}
}
