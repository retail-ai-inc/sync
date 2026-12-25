//go:build integration

package mysql

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/retail-ai-inc/sync/internal/replication/domain"
	"github.com/retail-ai-inc/sync/test/harness"
)

// The queries were encrypted and the stream beside them was not. The server is
// asked, because it is the one that knows what each connection uses.
func TestTheStreamIsEncryptedAsTheQueriesAre(t *testing.T) {
	source := open(t, harness.MySQLSource, sourceDB)
	host, port := harness.SplitHostPort(t, harness.MySQLSource)
	for _, tt := range []struct {
		setting   string
		encrypted bool
	}{{"", true}, {"skip-verify", true}, {"false", false}} {
		t.Run("tls="+tt.setting, func(t *testing.T) {
			user := harness.UniqueName("tls")
			user = user[max(0, len(user)-30):]
			// Read through the older plugin, the one that also works in plaintext.
			mustExec(t, source, fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED WITH mysql_native_password BY 'pw'", user))
			t.Cleanup(func() { mustExec(t, source, fmt.Sprintf("DROP USER '%s'@'%%'", user)) })
			mustExec(t, source, fmt.Sprintf(
				"GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '%s'@'%%'", user))

			connection := map[string]string{"user": user, "password": "pw",
				"host": host, "port": port, "database": sourceDB}
			if tt.setting != "" {
				connection[dsn.KeyTLS] = tt.setting
			}
			r := &Reader{Logger: quietLogger(), Config: config.SyncConfig{Type: "mysql",
				SourceConnection: dsn.BuildDSNByType("mysql", connection),
				Mappings:         mapTable("any", "any")}}
			if err := r.Open(context.Background(), domain.Position{}); err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = r.Close() })

			harness.Eventually(t, 20*time.Second, func() error {
				var cipher string
				if err := source.QueryRow(`SELECT s.VARIABLE_VALUE
FROM performance_schema.threads t JOIN performance_schema.status_by_thread s USING (THREAD_ID)
WHERE t.PROCESSLIST_COMMAND LIKE 'Binlog Dump%' AND t.PROCESSLIST_USER = ?
  AND s.VARIABLE_NAME = 'Ssl_cipher'`, user).Scan(&cipher); err != nil {
					return fmt.Errorf("find the stream's connection: %w", err)
				}
				if (cipher != "") != tt.encrypted {
					return fmt.Errorf("the stream's cipher is %q, want encrypted %v", cipher, tt.encrypted)
				}
				return nil
			})
		})
	}
}
