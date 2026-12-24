package sqlite

import (
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

// Use separate processes for the external reader and simulated crash. A clean
// SQLite close would checkpoint the WAL and conceal the lost-lock regression.
func TestCommittedWritesSurviveExternalReaderAndCrash(t *testing.T) {
	switch os.Getenv("SYNC_SQLITE_LOCK_TEST") {
	case "reader":
		db, err := sql.Open("sqlite3", os.Getenv("SYNC_DB_PATH"))
		if err != nil {
			t.Fatal(err)
		}
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM users").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return
	case "writer":
		a, err := OpenSQLiteDB()
		if err != nil {
			t.Fatal(err)
		}
		b, err := OpenSQLiteDB()
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		child := lockingCommand(t, "reader", os.Getenv("SYNC_DB_PATH"))
		if out, err := child.CombinedOutput(); err != nil {
			t.Fatalf("external reader: %v\n%s", err, out)
		}
		if _, err := a.Exec("INSERT INTO audit_log(method,path) VALUES ('POST','after-external-reader')"); err != nil {
			t.Fatal(err)
		}
		os.Exit(0) // committed successfully; deliberately skip SQLite cleanup
	}
	for i := 0; i < 3; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "sync.db")
			child := lockingCommand(t, "writer", path)
			if out, err := child.CombinedOutput(); err != nil {
				t.Fatalf("writer: %v\n%s", err, out)
			}
			// Read the durable result through a fresh connection after the crash.
			db, err := sql.Open("sqlite3", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM audit_log WHERE path = 'after-external-reader'").Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 1 {
				t.Fatalf("lost committed write after external access and crash: rows = %d", n)
			}
		})
	}
}

func lockingCommand(t *testing.T, role, path string) *exec.Cmd {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, "-test.run=^TestCommittedWritesSurviveExternalReaderAndCrash$")
	cmd.Env = append(os.Environ(), "SYNC_SQLITE_LOCK_TEST="+role, "SYNC_DB_PATH="+path, "SYNC_CONFIG_KEY=")
	return cmd
}

func TestConcurrentFirstDatabaseOpens(t *testing.T) {
	t.Setenv("SYNC_DB_PATH", filepath.Join(t.TempDir(), "new", "sync.db"))
	const callers = 8
	var wg sync.WaitGroup
	opened := make(chan *sql.DB, callers)
	failures := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db, err := OpenSQLiteDB()
			if err != nil {
				failures <- err
				return
			}
			opened <- db
		}()
	}
	wg.Wait()
	close(opened)
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	for db := range opened {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestDatabasePathThatIsADirectoryKeepsItsPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-a-database")
	if err := os.Mkdir(path, 0755); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("SYNC_DB_PATH", path)
	if db, err := OpenSQLiteDB(); err == nil {
		db.Close()
		t.Fatal("directory accepted as a database")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Mode().Perm() != before.Mode().Perm() {
		t.Fatal("invalid database path had its directory permissions changed")
	}
}
