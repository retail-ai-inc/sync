package sqlite

import (
	"database/sql"
	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestControlDatabaseAndSidecarsArePrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private", "sync.db")
	t.Setenv("SYNC_DB_PATH", path)
	db, err := OpenSQLiteDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("INSERT INTO users (username,password,name,access) VALUES ('alice','x','Alice','admin')"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{path, path + "-wal", path + "-shm"} {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Errorf("%s permissions %o", name, info.Mode().Perm())
		}
		if err := os.Chmod(name, 0644); err != nil {
			t.Fatal(err)
		}
	}
	info, err := os.Stat(filepath.Dir(path))
	if err != nil || info.Mode().Perm() != 0700 {
		t.Fatal("new database directory is not private")
	}
	reopened, err := OpenSQLiteDB()
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, name := range []string{path, path + "-wal", path + "-shm"} {
		info, err := os.Stat(name)
		if err != nil || info.Mode().Perm() != 0600 {
			t.Errorf("legacy permissions not repaired: %s", name)
		}
	}
}

func TestExistingBackupCredentialsAreMigrated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sync.db")
	t.Setenv("SYNC_DB_PATH", path)
	older, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = older.Exec(`CREATE TABLE backup_tasks (id INTEGER PRIMARY KEY, enable INTEGER, last_update_time DATETIME, last_backup_time DATETIME, next_backup_time DATETIME, config_json TEXT);
 INSERT INTO backup_tasks (id,enable,config_json) VALUES (1,1,'{"database":{"password":"legacy-secret","url":"mysql://u:url-secret@db"},"destination":{"serviceAccount":"account-secret"}}');`)
	older.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("SYNC_CONFIG_KEY", strings.Repeat("ab", 32))
	keeper, err := secret.KeeperFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	previous := secret.Default
	secret.Default = keeper
	t.Cleanup(func() { secret.Default = previous })
	db, err := OpenSQLiteDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var raw string
	if err := db.QueryRow("SELECT config_json FROM backup_tasks WHERE id = 1").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"legacy-secret", "url-secret", "account-secret"} {
		if strings.Contains(raw, value) {
			t.Error("legacy credential was not migrated")
		}
	}
	opened, err := secret.OpenBackupConfig(raw)
	if err != nil || !strings.Contains(opened, "legacy-secret") {
		t.Fatalf("migrated job unusable: %v", err)
	}
	if err := migrateBackupCredentials(db); err != nil {
		t.Fatal(err)
	}
	var again string
	if err := db.QueryRow("SELECT config_json FROM backup_tasks WHERE id = 1").Scan(&again); err != nil {
		t.Fatal(err)
	}
	if again != raw {
		t.Fatal("migration encrypted credentials twice")
	}
}
