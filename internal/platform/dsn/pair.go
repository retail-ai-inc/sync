package dsn

import "strings"

// MySQLToMongoDB is the task type whose two sides are different engines: a
// MySQL source replicated into MongoDB collections.
//
// It is a type of its own rather than a second field beside the first. Every
// switch on a task's type was written when both sides spoke the same engine, so
// a task calling itself "mysql" and meaning a MongoDB target would have its
// target opened with the MySQL driver by each of them. A name none of them
// knows falls to their default, which says the engine is not covered.
const MySQLToMongoDB = "mysql-mongodb"

// SourceType reports the engine a task reads from. For every type but a pair
// that is the type itself, returned as it was written.
func SourceType(taskType string) string {
	if isMySQLToMongoDB(taskType) {
		return "mysql"
	}
	return taskType
}

// TargetType reports the engine a task writes to.
func TargetType(taskType string) string {
	if isMySQLToMongoDB(taskType) {
		return "mongodb"
	}
	return taskType
}

func isMySQLToMongoDB(taskType string) bool {
	return strings.EqualFold(strings.TrimSpace(taskType), MySQLToMongoDB)
}
