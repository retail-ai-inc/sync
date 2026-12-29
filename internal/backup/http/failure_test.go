package backuphttp

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/retail-ai-inc/sync/internal/backup/app"
	"github.com/retail-ai-inc/sync/internal/backup/domain"
	"github.com/sirupsen/logrus"
)

func listBackups(t *testing.T) (body string, first map[string]interface{}) {
	t.Helper()
	rec := httptest.NewRecorder()
	BackupListHandler(rec, httptest.NewRequest(http.MethodGet, "/backup", nil))
	rows, _ := decodeEnvelope(t, rec)["data"].([]interface{})
	if len(rows) == 0 {
		t.Fatalf("no job in the list: %s", rec.Body.String())
	}
	first, _ = rows[0].(map[string]interface{})
	return rec.Body.String(), first
}

// Both endpoints answer anybody signed in, and what a failed command said can
// repeat the address it was given.
func TestAFailedBackupKeepsItsCredentialsToItself(t *testing.T) {
	db := useTempTaskDB(t)
	app.ForgetRuns()
	t.Cleanup(app.ForgetRuns)

	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "mongoexport"), []byte(`#!/bin/sh
echo 'cannot reach mongodb://reader:s3cret-pw@db:27017 (token=other-secret): connection refused'
exit 1
`), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)

	var logged bytes.Buffer
	previous := logrus.StandardLogger().Out
	logrus.SetOutput(&logged)
	t.Cleanup(func() { logrus.SetOutput(previous) })

	insertBackupTask(t, db, 1, `{"name":"nightly","sourceType":"mongodb",
		"database":{"url":"db:27017","username":"reader","password":"s3cret-pw","database":"shop","tables":["orders"]},
		"destination":{"gcsPath":"gs://bucket/x"}}`)

	rec := httptest.NewRecorder()
	serveWithURLParams(rec, httptest.NewRequest(http.MethodPost, "/backup/execute/1", nil),
		BackupExecuteHandler, map[string]string{"id": "1"})
	taskID, _ := decodeEnvelope(t, rec)["taskId"].(string)
	settle(t, taskID)

	status := httptest.NewRecorder()
	serveWithURLParams(status, httptest.NewRequest(http.MethodGet, "/backup/status/"+taskID, nil),
		BackupStatusHandler, map[string]string{"taskId": taskID})
	listBody, job := listBackups(t)
	var stored string
	if err := db.QueryRow(`SELECT last_run_message FROM backup_tasks WHERE id = 1`).Scan(&stored); err != nil {
		t.Fatal(err)
	}

	const want = "MongoDB export: the server could not be reached"
	if got := decodeEnvelope(t, status); got["status"] != domain.RunFailed || got["error"] != want {
		t.Errorf("status answers %v, want a failure that says %q", got, want)
	}
	if job["lastRunMessage"] != want {
		t.Errorf("lastRunMessage = %v, want %q", job["lastRunMessage"], want)
	}
	if stored != want {
		t.Errorf("last_run_message = %q, want %q", stored, want)
	}
	for _, secret := range []string{"s3cret-pw", "other-secret"} {
		if strings.Contains(status.Body.String()+listBody, secret) {
			t.Errorf("an endpoint answers with %s", secret)
		}
	}

	// The log is where the whole of it stays, apart from the password and from the
	// token, which the job's settings know nothing of.
	for _, secret := range []string{"s3cret-pw", "other-secret"} {
		if strings.Contains(logged.String(), secret) {
			t.Errorf("the log holds %s: %s", secret, logged.String())
		}
	}
	if !strings.Contains(logged.String(), "cannot reach mongodb://reader:***@db:27017 (token=*** connection refused") {
		t.Errorf("the log lost what the command said: %s", logged.String())
	}
}

// What an earlier version stored stays in the database until the job runs again.
func TestTheListSumsUpAnErrorStoredByAnEarlierVersion(t *testing.T) {
	for _, tc := range []struct{ name, status, stored, want string }{
		{"failed", domain.RunFailed,
			"mysqldump failed: exit status 2: mysql://root:s3cret-pw@db: Access denied for user", "MySQL export: access denied"},
		{"failed, unknown", domain.RunFailed, "odd s3cret-pw", "see the log"},
		{"already summed up", domain.RunFailed, "compression, see the log", "compression, see the log"},
		{"completed", domain.RunCompleted, "2 file(s), 10 bytes", "2 file(s), 10 bytes"},
		{"never run", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := useTempTaskDB(t)
			insertBackupTask(t, db, 1, `{"name":"nightly","sourceType":"mysql"}`)
			if _, err := db.Exec(`UPDATE backup_tasks SET last_run_status = ?, last_run_message = ?`,
				tc.status, tc.stored); err != nil {
				t.Fatal(err)
			}
			body, job := listBackups(t)
			if job["lastRunMessage"] != tc.want {
				t.Errorf("lastRunMessage = %v, want %q", job["lastRunMessage"], tc.want)
			}
			if strings.Contains(body, "s3cret-pw") {
				t.Errorf("the list answers with the password: %s", body)
			}
		})
	}
}
