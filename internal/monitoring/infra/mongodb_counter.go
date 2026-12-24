package infra

import (
	"fmt"
	"strings"
	"time"

	"github.com/retail-ai-inc/sync/internal/monitoring/domain"

	"context"
	"encoding/json"

	"github.com/retail-ai-inc/sync/internal/platform/config"
	"github.com/retail-ai-inc/sync/internal/platform/dsn"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func CountAndLogMongoDB(ctx context.Context, sc config.SyncConfig, log *logrus.Logger) {
	srcClient, tgtClient, disconnect, ok := connectBothMongo(ctx, sc, log, "")
	if !ok {
		return
	}
	defer disconnect()

	dbType := strings.ToUpper(sc.Type)
	srcDBName := dsn.GetDatabaseName(sc.Type, sc.SourceConnection)
	tgtDBName := dsn.GetDatabaseName(sc.Type, sc.TargetConnection)

	tables, tablesErr := mongoTables(ctx, sc, srcClient.Database(srcDBName))
	if tablesErr != nil {
		log.WithError(tablesErr).WithField("db_type", dbType).
			Error("[Monitor] Could not read the source's collections")
		return
	}

	for _, tblMap := range tables {
		var srcCount int64
		var tgtCount int64
		var err error

		var countQuery *domain.CountQuery
		if len(tblMap.CountQuery) > 0 {
			if conditions, ok := tblMap.CountQuery["conditions"]; ok {
				conditionBytes, err := json.Marshal(conditions)
				if err == nil {
					var conditionsList []domain.CountCondition
					if err := json.Unmarshal(conditionBytes, &conditionsList); err == nil {
						countQuery = &domain.CountQuery{
							Conditions: conditionsList,
						}
						log.Debugf("[Monitor] Using conditions for %s: %+v",
							tblMap.SourceTable, countQuery.Conditions)
					}
				}
			}
		}

		queryCounter := NewQueryCounter(log)
		// -1 used to be stored under the ordinary action, so a failure to
		// count and a measurement of minus one row were the same row.
		srcOK, tgtOK := true, true

		srcCount, err = queryCounter.CountMongoDBDocuments(ctx, srcClient, srcDBName, tblMap.SourceTable, countQuery)
		if err != nil {
			log.WithError(err).WithFields(logrus.Fields{
				"db_type":   dbType,
				"src_db":    srcDBName,
				"src_coll":  tblMap.SourceTable,
				"operation": "source_count",
			}).Error("Failed to get source collection count")
			srcCount, srcOK = -1, false
		}

		tgtCount, err = queryCounter.CountMongoDBDocuments(ctx, tgtClient, tgtDBName, tblMap.TargetTable,
			forTarget(countQuery, tblMap.SourceTable, tblMap.TargetTable))
		if err != nil {
			log.WithError(err).WithFields(logrus.Fields{
				"db_type":   dbType,
				"tgt_db":    tgtDBName,
				"tgt_coll":  tblMap.TargetTable,
				"operation": "target_count",
			}).Error("Failed to get target collection count")
			tgtCount, tgtOK = -1, false
		}

		log.WithFields(logrus.Fields{
			"db_type":        dbType,
			"src_db":         srcDBName,
			"src_coll":       tblMap.SourceTable,
			"src_row_count":  srcCount,
			"tgt_db":         tgtDBName,
			"tgt_coll":       tblMap.TargetTable,
			"tgt_row_count":  tgtCount,
			"monitor_action": rowCountAction(srcOK, tgtOK),
		}).Info(rowCountAction(srcOK, tgtOK))

		// A collection with no count query is counted from the collection's
		// metadata, which lags and counts orphans: the number is an estimate and
		// says so, rather than being published beside exact ones under the same
		// name.
		method := methodEstimated
		if countQuery != nil && len(countQuery.Conditions) > 0 {
			method = methodExact
		}
		publishRowCounts(sc.ID, dbType, srcDBName, tblMap.SourceTable, srcCount, tgtCount,
			rowCountAction(srcOK, tgtOK), method)
	}

	// Log comprehensive ChangeStream status for each sync task.
	//
	// These come from the counters the replication side maintains. They used to
	// come from a registry nothing ever wrote to, so every number stored here
	// was zero and had been for a year.
	activeStreams := changeStreamActivity(sc.ID)

	// Always check ChangeStream statistics and daily reset
	activeCount := 0
	receivedTotal := 0
	executedTotal := 0

	for _, cs := range activeStreams {
		activeCount++
		receivedTotal += cs.ReceivedEvents
		executedTotal += cs.ExecutedEvents
	}

	pendingTotal := receivedTotal - executedTotal

	// Always store ChangeStream statistics to database (even if no active streams)
	// This ensures daily reset logic is always executed
	if err := StoreChangeStreamStatistics(sc.ID, activeStreams); err != nil {
		log.WithError(err).Error("[MongoDB] Failed to store ChangeStream statistics to database")
	} else {
		log.WithFields(logrus.Fields{
			"monitor_action": "changestream_comprehensive_status",
			"sync_task_id":   sc.ID,
			"active_count":   activeCount,
			"total_received": receivedTotal,
			"total_executed": executedTotal,
			"total_pending":  pendingTotal,
		}).Debugf("[MongoDB] ChangeStream statistics stored to database: %d active streams", activeCount)
	}

	// Only check server-side ChangeStreams if we have active streams
	if len(activeStreams) > 0 {
		serverActiveStreams, serverCount, err := getMongoDBActiveChangeStreams(ctx, srcClient)
		if err != nil {
			log.WithError(err).WithField("db_type", dbType).
				Debug("[Monitor] Failed to get server-side active ChangeStreams")
		} else if serverCount > 0 {
			log.WithFields(logrus.Fields{
				"db_type":              dbType,
				"server_changestreams": serverCount,
				"server_details":       serverActiveStreams,
				"monitor_action":       "changestream_server_status",
			}).Debug("MongoDB server-side ChangeStreams")
		}
	}
}

func getMongoDBActiveChangeStreams(ctx context.Context, client *mongo.Client) ([]string, int, error) {
	var fullResult bson.M
	err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "currentOp", Value: 1}, {Key: "active", Value: true}}).Decode(&fullResult)
	if err != nil {
		return nil, 0, fmt.Errorf("run full currentOp command failed: %w", err)
	}

	if data, err := json.Marshal(fullResult); err == nil {
		logrus.Debugf("[MongoDB Monitor] Full currentOp result: %s", string(data))

		if inprog, ok := fullResult["inprog"].(bson.A); ok && len(inprog) > 0 {
			if first, ok := inprog[0].(bson.M); ok {
				if firstData, err := json.Marshal(first); err == nil {
					logrus.Debugf("[MongoDB Monitor] Sample operation: %s", string(firstData))
				}

				keys := make([]string, 0)
				for k := range first {
					keys = append(keys, k)
				}
				logrus.Debugf("[MongoDB Monitor] Available fields: %v", keys)
			}
		}
	}

	cmd := bson.D{
		{Key: "currentOp", Value: 1},
		{Key: "active", Value: true},
		{Key: "$or", Value: bson.A{
			bson.M{"desc": bson.M{"$regex": ".*[cC]hange[sS]tream.*"}},
			bson.M{"command.pipeline": bson.M{"$exists": true}},
			bson.M{"command.aggregate": bson.M{"$exists": true}},
			bson.M{"op": "getmore"},
		}},
	}

	var result bson.M
	err = client.Database("admin").RunCommand(ctx, cmd).Decode(&result)
	if err != nil {
		return nil, 0, fmt.Errorf("run filtered currentOp command failed: %w", err)
	}

	activeStreams := []string{}
	csCount := 0

	if inprog, ok := result["inprog"].(bson.A); ok {
		for _, op := range inprog {
			if opDoc, ok := op.(bson.M); ok {
				isChangeStream := false
				changeStreamInfo := ""

				if descStr, hasDesc := opDoc["desc"].(string); hasDesc &&
					(strings.Contains(strings.ToLower(descStr), "changestream") ||
						strings.Contains(strings.ToLower(descStr), "change stream")) {
					isChangeStream = true
					changeStreamInfo = descStr
				} else if ns, hasNs := opDoc["ns"].(string); hasNs {
					changeStreamInfo = ns
					if command, hasCmd := opDoc["command"].(bson.M); hasCmd {
						if _, hasPipeline := command["pipeline"]; hasPipeline {
							isChangeStream = true
						} else if _, hasAggregate := command["aggregate"]; hasAggregate {
							isChangeStream = true
						}
					}
				}

				if isChangeStream {
					csCount++
					activeStreams = append(activeStreams, changeStreamInfo)

					if csData, err := json.Marshal(opDoc); err == nil {
						logrus.Debugf("[MongoDB Monitor] Found ChangeStream: %s", string(csData))
					}
				}
			}
		}
	}

	if csCount != len(activeStreams) {
		logrus.Warnf("[MongoDB Monitor] Inconsistent ChangeStream count: detected=%d, listed=%d",
			csCount, len(activeStreams))
	}

	return activeStreams, csCount, nil
}

// LogYesterdayMongoDBVolume logs yesterday's count of every table that has a date
// condition, and returns them for the daily report.
func LogYesterdayMongoDBVolume(ctx context.Context, sc config.SyncConfig, log *logrus.Logger,
	yesterdayStart, yesterdayEnd time.Time) (counts []DailyCount) {
	srcClient, tgtClient, disconnect, ok := connectBothMongo(ctx, sc, log, " for daily summary")
	if ok {
		defer disconnect()
	}

	dbType := strings.ToUpper(sc.Type)
	srcDBName := dsn.GetDatabaseName(sc.Type, sc.SourceConnection)
	tgtDBName := dsn.GetDatabaseName(sc.Type, sc.TargetConnection)

	for _, mapping := range sc.Mappings {
		for _, tblMap := range mapping.Tables {
			var originalConditions []domain.CountCondition
			var hasDateRangeCondition bool
			var dateRangeField string

			if len(tblMap.CountQuery) > 0 {
				if conditions, ok := tblMap.CountQuery["conditions"]; ok {
					conditionBytes, err := json.Marshal(conditions)
					if err == nil {
						if err := json.Unmarshal(conditionBytes, &originalConditions); err == nil {
							for _, condition := range originalConditions {
								if condition.Operator == "dateRange" && condition.Field != "" {
									hasDateRangeCondition = true
									dateRangeField = condition.Field
									break
								}
							}
						}
					}
				}
			}

			if !hasDateRangeCondition {
				continue
			}
			if !ok {
				// The reason is in the log.
				counts = append(counts, DailyCount{
					TaskID: sc.ID,
					Source: srcDBName + "." + tblMap.SourceTable, Target: tgtDBName + "." + tblMap.TargetTable,
					SourceCount: -1, TargetCount: -1,
				})
				continue
			}

			log.Infof("[Monitor] Processing daily summary for dateRange table: %s (field: %s, total conditions: %d)",
				tblMap.SourceTable, dateRangeField, len(originalConditions))

			// Create yesterday's query conditions based on original conditions
			// Replace dateRange value from "daily" to "yesterday", keep all other conditions
			var yesterdayConditions []domain.CountCondition
			for _, condition := range originalConditions {
				if condition.Operator == "dateRange" && condition.Field == dateRangeField {
					// Replace dateRange value with "yesterday"
					yesterdayConditions = append(yesterdayConditions, domain.CountCondition{
						Field:    condition.Field,
						Operator: condition.Operator,
						Table:    condition.Table,
						Value:    "yesterday", // Custom value for yesterday
					})
				} else {
					// Keep other conditions as is
					yesterdayConditions = append(yesterdayConditions, condition)
				}
			}

			yesterdayQuery := &domain.CountQuery{
				Conditions: yesterdayConditions,
			}

			// Log the conditions being used for yesterday's query for debugging
			if len(yesterdayConditions) > 1 {
				conditionDetails := make([]string, len(yesterdayConditions))
				for i, cond := range yesterdayConditions {
					conditionDetails[i] = fmt.Sprintf("%s %s %v", cond.Field, cond.Operator, cond.Value)
				}
				log.Debugf("[Monitor] Yesterday query conditions for %s: [%s]",
					tblMap.SourceTable, strings.Join(conditionDetails, ", "))
			}

			queryCounter := NewQueryCounterWithYesterdaySupport(log, yesterdayStart, yesterdayEnd)

			srcCount, err := queryCounter.CountMongoDBDocuments(ctx, srcClient, srcDBName, tblMap.SourceTable, yesterdayQuery)
			if err != nil {
				log.WithError(err).WithFields(logrus.Fields{
					"sync_task_id": sc.ID,
					"db_type":      dbType,
					"src_db":       srcDBName,
					"src_coll":     tblMap.SourceTable,
					"date_field":   dateRangeField,
					"operation":    "yesterday_source_count",
				}).Error("Failed to get yesterday's source collection count")
				srcCount = -1
			}

			tgtCount, err := queryCounter.CountMongoDBDocuments(ctx, tgtClient, tgtDBName, tblMap.TargetTable,
				forTarget(yesterdayQuery, tblMap.SourceTable, tblMap.TargetTable))
			if err != nil {
				log.WithError(err).WithFields(logrus.Fields{
					"sync_task_id": sc.ID,
					"db_type":      dbType,
					"tgt_db":       tgtDBName,
					"tgt_coll":     tblMap.TargetTable,
					"date_field":   dateRangeField,
					"operation":    "yesterday_target_count",
				}).Error("Failed to get yesterday's target collection count")
				tgtCount = -1
			}

			syncedCount := tgtCount
			if srcCount >= 0 && tgtCount >= 0 {
				// For daily sync, synced count is typically the target count
				// as we're measuring how many records were successfully synced
				syncedCount = tgtCount
			}

			// Log the daily summary with special format for GCP Logging alerts
			log.WithFields(logrus.Fields{
				"sync_task_id":        sc.ID,
				"db_type":             dbType,
				"src_db":              srcDBName,
				"src_coll":            tblMap.SourceTable,
				"src_yesterday_count": srcCount,
				"tgt_db":              tgtDBName,
				"tgt_coll":            tblMap.TargetTable,
				"tgt_yesterday_count": tgtCount,
				"synced_yesterday":    syncedCount,
				"date_field":          dateRangeField,
				"yesterday_date":      yesterdayStart.Format("2006-01-02"),
				"monitor_action":      "daily_sync_summary",
			}).Info("daily_sync_summary")

			log.Infof("[Monitor] Daily summary: Task %d, Table %s.%s -> %s.%s, "+
				"Yesterday (%s): Source=%d, Target=%d, Synced=%d (field: %s)",
				sc.ID, srcDBName, tblMap.SourceTable, tgtDBName, tblMap.TargetTable,
				yesterdayStart.Format("2006-01-02"), srcCount, tgtCount, syncedCount, dateRangeField)

			counts = append(counts, DailyCount{
				TaskID: sc.ID,
				Source: srcDBName + "." + tblMap.SourceTable, Target: tgtDBName + "." + tblMap.TargetTable,
				SourceCount: srcCount, TargetCount: tgtCount,
			})
		}
	}
	return counts
}

// forTarget restates a count query for a renamed target. Its conditions name the
// source collection, and without this the target is counted with no filter at all.
func forTarget(query *domain.CountQuery, source, target string) *domain.CountQuery {
	if query == nil || source == target {
		return query
	}
	conditions := make([]domain.CountCondition, len(query.Conditions))
	for i, condition := range query.Conditions {
		if condition.Table == source {
			condition.Table = target
		}
		conditions[i] = condition
	}
	return &domain.CountQuery{Conditions: conditions}
}

// connectBothMongo opens the task's two MongoDB connections and returns the
// function that closes them.  ok is false when either side could not be
// reached, and the reason has already been logged: a comparison with one end
// missing has nothing to say, and answering with a count of zero for the
// unreachable side would read as a database that has lost everything.
func connectBothMongo(
	ctx context.Context, sc config.SyncConfig, log *logrus.Logger, purpose string,
) (source, target *mongo.Client, disconnect func(), ok bool) {
	source, err := mongo.Connect(options.Client().ApplyURI(sc.SourceConnection))
	if err != nil {
		log.WithError(err).WithField("db_type", "MONGODB").
			Errorf("[Monitor] Failed to connect to source%s", purpose)
		return nil, nil, nil, false
	}

	target, err = mongo.Connect(options.Client().ApplyURI(sc.TargetConnection))
	if err != nil {
		_ = source.Disconnect(ctx)
		log.WithError(err).WithField("db_type", "MONGODB").
			Errorf("[Monitor] Failed to connect to target%s", purpose)
		return nil, nil, nil, false
	}

	return source, target, func() {
		_ = source.Disconnect(ctx)
		_ = target.Disconnect(ctx)
	}, true
}
