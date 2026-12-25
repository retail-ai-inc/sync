package infra

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/retail-ai-inc/sync/internal/backup/domain"
	"github.com/retail-ai-inc/sync/internal/platform/sqlite"
	"github.com/retail-ai-inc/sync/internal/platform/timex"
)

// runHistory is how long a run is kept. A job that runs every minute adds half
// a million rows a year.
const runHistory = 30 * 24 * time.Hour

func storedTime(at time.Time) string { return at.UTC().Format("2006-01-02 15:04:05") }

// StartRunRecord adds a run to the history and answers the id to finish it
// with. It also drops the runs that are too old to keep.
func StartRunRecord(run domain.RunRecord) (int64, error) {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return 0, faultAt(StageOpen, err)
	}
	defer db.Close()

	if _, err := db.Exec(`DELETE FROM backup_runs WHERE started_at < ?`,
		storedTime(run.StartedAt.Add(-runHistory))); err != nil {
		return 0, faultAt(StageDelete, err)
	}
	result, err := db.Exec(`INSERT INTO backup_runs (backup_id, started_at, status) VALUES (?, ?, ?)`,
		run.BackupID, storedTime(run.StartedAt), run.Status)
	if err != nil {
		return 0, faultAt(StageInsert, err)
	}
	return result.LastInsertId()
}

// FinishRunRecord stores how a run ended.
func FinishRunRecord(id int64, run domain.RunRecord) error {
	tables, err := json.Marshal(run.Tables)
	if err != nil {
		return faultAt(StageUpdate, err)
	}
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return faultAt(StageOpen, err)
	}
	defer db.Close()

	if _, err := db.Exec(`UPDATE backup_runs SET finished_at = ?, status = ?, message = ?,
		files = ?, bytes = ?, table_rows = ? WHERE id = ?`,
		storedTime(run.FinishedAt), run.Status, run.Message, run.Files, run.Bytes, string(tables), id); err != nil {
		return faultAt(StageUpdate, err)
	}
	return nil
}

// RunsKnownSince is the time from which the history holds every run.
func RunsKnownSince() (time.Time, error) {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return time.Time{}, faultAt(StageOpen, err)
	}
	defer db.Close()

	var since string
	if err := db.QueryRow(`SELECT COALESCE(backup_runs_since, '') FROM config_global WHERE id = 1`).Scan(&since); err != nil {
		return time.Time{}, faultAt(StageQuery, err)
	}
	known, err := timex.ParseDatabaseTimestamp(since)
	if err != nil {
		return time.Time{}, faultAt(StageScan, fmt.Errorf("the start of the history: %w", err))
	}
	return known, nil
}

// RunsStartedSince reads the history from a time on, oldest first.
func RunsStartedSince(since time.Time) ([]domain.RunRecord, error) {
	db, err := sqlite.OpenSQLiteDB()
	if err != nil {
		return nil, faultAt(StageOpen, err)
	}
	defer db.Close()

	rows, err := db.Query(`SELECT backup_id, COALESCE(started_at, ''), COALESCE(finished_at, ''), status,
		COALESCE(message, ''), files, bytes, COALESCE(table_rows, '')
		FROM backup_runs WHERE started_at >= ? ORDER BY started_at, id`, storedTime(since))
	if err != nil {
		return nil, faultAt(StageQuery, err)
	}
	defer rows.Close()

	var runs []domain.RunRecord
	for rows.Next() {
		var (
			run                       domain.RunRecord
			started, finished, tables string
		)
		if err := rows.Scan(&run.BackupID, &started, &finished, &run.Status,
			&run.Message, &run.Files, &run.Bytes, &tables); err != nil {
			return nil, faultAt(StageScan, err)
		}
		if run.StartedAt, err = timex.ParseDatabaseTimestamp(started); err != nil {
			return nil, faultAt(StageScan, fmt.Errorf("the start of a run: %w", err))
		}
		if finished != "" {
			if run.FinishedAt, err = timex.ParseDatabaseTimestamp(finished); err != nil {
				return nil, faultAt(StageScan, fmt.Errorf("the end of a run: %w", err))
			}
		}
		if tables != "" {
			if err := json.Unmarshal([]byte(tables), &run.Tables); err != nil {
				return nil, faultAt(StageScan, fmt.Errorf("the rows of a run: %w", err))
			}
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, faultAt(StageIterate, err)
	}
	return runs, nil
}
