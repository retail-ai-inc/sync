package infra

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/retail-ai-inc/sync/internal/monitoring/domain"
	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
)

// LogYesterdayMySQLToMongoDBVolume is LogYesterdayMongoDBVolume for a task whose
// source is MySQL: the same summary of the same day, under the same rules. A table
// whose count could not be taken is returned as failed, and the reason is in the log.
func LogYesterdayMySQLToMongoDBVolume(ctx context.Context, sc config.SyncConfig, log *logrus.Logger,
	yesterdayStart, yesterdayEnd time.Time) (counts []DailyCount) {

	srcDBName := dsn.GetDatabaseName(dsn.SourceType(sc.Type), sc.SourceConnection)
	tgtDBName := dsn.GetDatabaseName(dsn.TargetType(sc.Type), sc.TargetConnection)
	report := func(table config.TableMapping, srcCount, tgtCount int64) {
		counts = append(counts, DailyCount{
			TaskID: sc.ID,
			Source: srcDBName + "." + table.SourceTable, Target: tgtDBName + "." + table.TargetTable,
			SourceCount: srcCount, TargetCount: tgtCount,
		})
	}
	unreachable := func() []DailyCount {
		for _, mapping := range sc.Mappings {
			for _, table := range mapping.Tables {
				if field, err := domain.DailyField(table.SourceTable, table.CountQuery); field != "" || err != nil {
					report(table, -1, -1)
				}
			}
		}
		return counts
	}

	source, err := sql.Open("mysql", sc.SourceConnection)
	if err != nil {
		log.WithError(err).WithField("sync_task_id", sc.ID).
			Error("[Monitor] Failed to connect to source for daily summary")
		return unreachable()
	}
	defer source.Close()

	client, err := mongo.Connect(options.Client().ApplyURI(sc.TargetConnection))
	if err != nil {
		log.WithError(err).WithField("sync_task_id", sc.ID).
			Error("[Monitor] Failed to connect to target for daily summary")
		return unreachable()
	}
	defer func() { _ = client.Disconnect(context.WithoutCancel(ctx)) }()

	for _, mapping := range sc.Mappings {
		for _, table := range mapping.Tables {
			fields := logrus.Fields{
				"sync_task_id":   sc.ID,
				"db_type":        strings.ToUpper(sc.Type),
				"src_db":         srcDBName,
				"src_table":      table.SourceTable,
				"tgt_db":         tgtDBName,
				"tgt_coll":       table.TargetTable,
				"yesterday_date": yesterdayStart.Format("2006-01-02"),
			}
			field, err := domain.DailyField(table.SourceTable, table.CountQuery)
			if err != nil {
				log.WithError(err).WithFields(fields).Error("[Monitor] Could not take the daily summary")
				report(table, -1, -1)
				continue
			}
			if field == "" {
				continue
			}
			column, err := lookUpDailyColumn(ctx, source, srcDBName, table.SourceTable, field)
			if err != nil {
				log.WithError(err).WithFields(fields).Error("[Monitor] Could not take the daily summary")
				report(table, -1, -1)
				continue
			}

			srcCount, err := column.countSource(ctx, source, yesterdayStart, yesterdayEnd)
			if err != nil {
				log.WithError(err).WithFields(fields).Error("Failed to get yesterday's source table count")
				srcCount = -1
			}
			tgtCount, err := column.countTarget(ctx, client.Database(tgtDBName).Collection(table.TargetTable),
				yesterdayStart, yesterdayEnd)
			if err != nil {
				log.WithError(err).WithFields(fields).Error("Failed to get yesterday's target collection count")
				tgtCount = -1
			}

			fields["src_yesterday_count"] = srcCount
			fields["tgt_yesterday_count"] = tgtCount
			fields["synced_yesterday"] = tgtCount
			fields["date_field"] = column.name
			fields["monitor_action"] = "daily_sync_summary"
			log.WithFields(fields).Info("daily_sync_summary")

			report(table, srcCount, tgtCount)
		}
	}
	return counts
}

// dailyColumn is the date column a table is counted by.
type dailyColumn struct {
	database, table string
	// name is the column as the source spells it, which is how the document does.
	name string
	// dateOnly says the column holds a calendar date rather than an instant.
	dateOnly bool
}

func lookUpDailyColumn(ctx context.Context, source *sql.DB, database, table, field string) (dailyColumn, error) {
	column := dailyColumn{database: database, table: table}
	var kind string
	err := source.QueryRowContext(ctx, `SELECT column_name, data_type FROM information_schema.columns
WHERE table_schema = ? AND table_name = ? AND column_name = ?`, database, table, field).Scan(&column.name, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return column, fmt.Errorf("%s has no column %s to count its days by", table, field)
	}
	if err != nil {
		return column, fmt.Errorf("look up %s.%s: %w", table, field, err)
	}
	switch strings.ToLower(kind) {
	case "date":
		column.dateOnly = true
	case "datetime", "timestamp":
	default:
		return column, fmt.Errorf("%s.%s is a %s and not a date to count days by", table, column.name, kind)
	}
	return column, nil
}

func (c dailyColumn) countSource(ctx context.Context, source *sql.DB, start, end time.Time) (int64, error) {
	quote := func(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

	query := "SELECT COUNT(*) FROM " + quote(c.database) + "." + quote(c.table) + " WHERE " + quote(c.name)
	var args []interface{}
	if c.dateOnly {
		// Equality and not a range: it is what lets MySQL read the one partition of a
		// table partitioned by day, instead of all of them.
		query += " = ?"
		args = append(args, start.Format("2006-01-02"))
	} else {
		// Stored in UTC, and the day is the one of the zone the caller's times are in.
		const layout = "2006-01-02 15:04:05.000000"
		query += " BETWEEN ? AND ?"
		args = append(args, start.UTC().Format(layout), end.UTC().Format(layout))
	}
	var n int64
	err := source.QueryRowContext(ctx, query, args...).Scan(&n)
	return n, err
}

func (c dailyColumn) countTarget(ctx context.Context, target *mongo.Collection, start, end time.Time) (int64, error) {
	if c.dateOnly {
		// A DATE is kept as midnight UTC of that date, whatever zone the day is in.
		day := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, time.UTC)
		return target.CountDocuments(ctx, bson.D{{Key: c.name, Value: day}})
	}
	return target.CountDocuments(ctx, bson.D{{Key: c.name,
		Value: bson.D{{Key: "$gte", Value: start}, {Key: "$lte", Value: end}}}})
}
