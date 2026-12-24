package backuphttp

import (
	"encoding/json"
	backupapp "github.com/retail-ai-inc/sync/internal/backup/app"
	"github.com/retail-ai-inc/sync/internal/backup/domain"
	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBackupCredentialsProtectedThroughCreateListAndEdit(t *testing.T) {
	db := useTempTaskDB(t)
	t.Setenv("SYNC_CONFIG_KEY", strings.Repeat("ab", 32))
	keeper, err := secret.KeeperFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	previous := secret.Default
	secret.Default = keeper
	t.Cleanup(func() { secret.Default = previous })
	req := domain.Request{
		SourceType: "mysql", Schedule: "0 1 * * *",
		Database:    map[string]interface{}{"url": "mysql://user:url-secret@db:3306", "password": "db-secret"},
		Destination: map[string]interface{}{"gcsPath": "gs://backups", "serviceAccount": "account-secret"},
	}
	id, _, _, err := backupapp.CreateJob(req)
	if err != nil {
		t.Fatal(err)
	}
	checkStored := func() {
		t.Helper()
		var raw string
		if err := db.QueryRow("SELECT config_json FROM backup_tasks WHERE id = ?", id).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		for _, value := range []string{"url-secret", "db-secret", "account-secret"} {
			if strings.Contains(raw, value) {
				t.Errorf("stored credential %s in plaintext", value)
			}
		}
	}
	checkStored()
	rec := httptest.NewRecorder()
	BackupListHandler(rec, httptest.NewRequest("GET", "/backup", nil))
	for _, value := range []string{"url-secret", "db-secret", "account-secret"} {
		if strings.Contains(rec.Body.String(), value) {
			t.Errorf("response leaked %s", value)
		}
	}
	var response struct {
		Data []struct{ Database, Destination map[string]interface{} }
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data) != 1 {
		t.Fatal(rec.Body.String())
	}
	req.Database = response.Data[0].Database
	req.Destination = response.Data[0].Destination
	req.Database["url"] = strings.Replace(req.Database["url"].(string), "@db:", "@newdb:", 1)
	if err := backupapp.UpdateJob("1", req); err != nil {
		t.Fatal(err)
	}
	checkStored()
	jobs, err := backupapp.ListJobs()
	if err != nil || len(jobs) != 1 {
		t.Fatalf("read jobs: %v", err)
	}
	if jobs[0].Config.Database["password"] != "db-secret" || jobs[0].Config.Database["url"] != "mysql://user:url-secret@newdb:3306" || jobs[0].Config.Destination["serviceAccount"] != "account-secret" {
		t.Fatal("editing redacted configuration lost credentials")
	}
	secret.Default = nil
	unreadable, err := backupapp.ListJobs()
	if err != nil || len(unreadable) != 1 {
		t.Fatalf("unreadable job disappeared: %v", err)
	}
	if unreadable[0].ConfigurationError == "" || unreadable[0].Config.Database != nil || unreadable[0].Config.Destination != nil {
		t.Fatal("unreadable credentials were not reported and withheld")
	}
}

func TestBackupListKeepsUnreadableJobsVisibleWithoutExposingCredentials(t *testing.T) {
	db := useTempTaskDB(t)
	previous := secret.Default
	secret.Default = nil
	t.Cleanup(func() { secret.Default = previous })
	for _, raw := range []string{
		`{"name":"healthy","sourceType":"mysql","database":{"password":"healthy-secret"}}`,
		`{"name":"broken","sourceType":"mysql","database":{"password":"enc:v1:AAAA","url":"unavailable-url"},"destination":{"serviceAccount":"private-account"}}`,
	} {
		if _, err := db.Exec("INSERT INTO backup_tasks (enable, config_json) VALUES (1, ?)", raw); err != nil {
			t.Fatal(err)
		}
	}
	rec := httptest.NewRecorder()
	BackupListHandler(rec, httptest.NewRequest("GET", "/backup", nil))
	if rec.Code != 200 {
		t.Fatalf("list status %d", rec.Code)
	}
	for _, sensitive := range []string{"healthy-secret", "unavailable-url", "private-account", "enc:v1:"} {
		if strings.Contains(rec.Body.String(), sensitive) {
			t.Fatalf("list leaked %s", sensitive)
		}
	}
	var response struct {
		Data []struct {
			Name                  string
			ConfigurationError    string
			Database, Destination map[string]interface{}
		}
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data) != 2 {
		t.Fatal("jobs disappeared from list")
	}
	found := false
	for _, job := range response.Data {
		if job.Name == "broken" {
			found = true
			if job.ConfigurationError == "" || job.Database != nil || job.Destination != nil {
				t.Fatal("broken job lacks a safe repair indication")
			}
		} else if job.ConfigurationError != "" {
			t.Fatal("healthy job marked unreadable")
		}
	}
	if !found {
		t.Fatal("broken job lost its name")
	}
}
