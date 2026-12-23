package sqlite

import (
	"database/sql"
	"fmt"
	"github.com/retail-ai-inc/sync/internal/platform/secret"
)

// Migrate live backup configurations on first open when a key is configured.
// Historical snapshots must be retired separately; rewriting cannot erase them.
func migrateBackupCredentials(db *sql.DB) error {
	if !secret.Configured() {
		return nil
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.Query("SELECT id, config_json FROM backup_tasks")
	if err != nil {
		return err
	}
	type change struct {
		id     int
		config string
	}
	var changes []change
	for rows.Next() {
		var id int
		var raw string
		if err := rows.Scan(&id, &raw); err != nil {
			rows.Close()
			return err
		}
		sealed, err := secret.SealBackupConfig(raw)
		if err != nil {
			rows.Close()
			return fmt.Errorf("protect backup %d credentials: %w", id, err)
		}
		if sealed != raw {
			changes = append(changes, change{id, sealed})
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, c := range changes {
		if _, err := tx.Exec("UPDATE backup_tasks SET config_json = ? WHERE id = ?", c.config, c.id); err != nil {
			return err
		}
	}
	return tx.Commit()
}
