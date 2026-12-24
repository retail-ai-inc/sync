package infra

import (
	"github.com/retail-ai-inc/sync/internal/platform/sqlite"
	"time"
)

func RevokeToken(token string, expiry int64) error {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("DELETE FROM revoked_tokens WHERE expires_at <= ?", time.Now().Unix()); err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT OR IGNORE INTO revoked_tokens (token, expires_at) VALUES (?, ?)", token, expiry); err != nil {
		return err
	}
	return tx.Commit()
}

func TokenRevoked(token string) (bool, error) {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return false, err
	}
	defer db.Close()
	var revoked bool
	err = db.QueryRow("SELECT EXISTS(SELECT 1 FROM revoked_tokens WHERE token = ?)", token).Scan(&revoked)
	return revoked, err
}
