package app

import (
	"bytes"
	"context"
	"github.com/retail-ai-inc/sync/internal/backup/domain"
	"github.com/retail-ai-inc/sync/internal/platform/secret"
	"github.com/sirupsen/logrus"
	"strings"
	"testing"
	"time"
)

func TestUnreadableJobDoesNotBlockHealthySchedules(t *testing.T) {
	for _, mode := range []string{"missing-key", "wrong-key", "damaged-credential"} {
		t.Run(mode, func(t *testing.T) {
			db := useTempJobDB(t)
			previous := secret.Default
			t.Cleanup(func() { secret.Default = previous })
			t.Setenv("SYNC_CONFIG_KEY", strings.Repeat("ab", 32))
			keeper, err := secret.KeeperFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			secret.Default = keeper
			damaged, err := secret.SealBackupConfig(`{"name":"broken","sourceType":"mysql","schedule":"* * * * *","database":{"password":"private-password","url":"private-url"}}`)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "missing-key":
				secret.Default = nil
			case "wrong-key":
				t.Setenv("SYNC_CONFIG_KEY", strings.Repeat("cd", 32))
				secret.Default, err = secret.KeeperFromEnv()
				if err != nil {
					t.Fatal(err)
				}
			case "damaged-credential":
				damaged = `{"name":"broken","sourceType":"mysql","schedule":"* * * * *","database":{"password":"enc:v1:AAAA","url":"private-url"}}`
			}
			bad := insertJob(t, db, 1, damaged)
			healthy, err := secret.SealBackupConfig(`{"name":"healthy","sourceType":"mysql","schedule":"* * * * *","database":{"password":"p"}}`)
			if err != nil {
				t.Fatal(err)
			}
			good := insertJob(t, db, 1, healthy)
			var logs bytes.Buffer
			logger := logrus.New()
			logger.SetOutput(&logs)
			scheduler, fired := schedulerFor(t, at(t, "2026-09-02 09:00:00"))
			scheduler.log = logger
			scheduler.tick(context.Background())
			if _, scheduled := scheduler.due[int(bad)]; scheduled {
				t.Fatal("unreadable job was scheduled")
			}
			if _, scheduled := scheduler.due[int(good)]; !scheduled {
				t.Fatal("healthy job was blocked")
			}
			scheduler.now = func() time.Time { return at(t, "2026-09-02 09:01:01") }
			scheduler.tick(context.Background())
			if len(*fired) != 1 || (*fired)[0] != int(good) {
				t.Fatalf("runs = %v; want only healthy job", *fired)
			}
			if !strings.Contains(logs.String(), "unusable configuration") {
				t.Fatal("credential failure was not logged")
			}
			if strings.Contains(logs.String(), "private-password") || strings.Contains(logs.String(), "private-url") {
				t.Fatal("error log exposed credentials")
			}
			views, err := ListJobs()
			if err != nil || len(views) != 2 {
				t.Fatalf("jobs not visible for repair: %v", err)
			}
			for _, view := range views {
				if view.Job.ID() == int(bad) {
					if view.ConfigurationError == "" || view.Name != "broken" {
						t.Fatal("broken job not identified")
					}
					if view.Config.Database != nil || view.Config.Destination != nil {
						t.Fatal("unreadable job exposed credential containers")
					}
				}
			}
			// Repair must make the job schedulable again on the next round.
			repair := domain.Request{SourceType: "mysql", Schedule: "* * * * *", Database: map[string]interface{}{"password": "********"}, Destination: map[string]interface{}{"gcsPath": "gs://backups"}}
			if err := UpdateJob(itoa(bad), repair); err != ErrCredentialReplacementRequired {
				t.Fatalf("placeholder replacement accepted: %v", err)
			}
			repair.Database["password"] = "replacement"
			if err := UpdateJob(itoa(bad), repair); err != nil {
				t.Fatalf("explicit credential replacement: %v", err)
			}
			scheduler.tick(context.Background())
			if _, scheduled := scheduler.due[int(bad)]; !scheduled {
				t.Fatal("repaired job was not scheduled")
			}
		})
	}
}
