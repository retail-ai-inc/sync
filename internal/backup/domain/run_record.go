package domain

import "time"

// TableRows is how many rows of one table a run wrote out.
type TableRows struct {
	Table string `json:"table"`
	Rows  int64  `json:"rows"`
}

// RunRecord is one run of a job, as the history holds it.
type RunRecord struct {
	BackupID  int
	StartedAt time.Time
	// FinishedAt is zero while the run is going, and stays zero when the
	// process went away during it.
	FinishedAt time.Time
	Status     string
	// Message is why a run failed.
	Message string
	Files   int
	Bytes   int64
	// Tables holds the tables whose rows were counted, which is not every one:
	// see BackupExecutor.Tables.
	Tables []TableRows
}
