package dsn

import (
	"maps"
	"strings"
)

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

// BuildSourceDSN renders the connection a task reads from.
func BuildSourceDSN(taskType string, c map[string]string) string {
	return buildFor(taskType, SourceType(taskType), c)
}

// BuildTargetDSN renders the connection a task writes to.
func BuildTargetDSN(taskType string, c map[string]string) string {
	return buildFor(taskType, TargetType(taskType), c)
}

// buildFor gives a MySQL to MongoDB task TLS with a checked certificate unless
// it asks for less in a word its engine knows. The other types keep the defaults
// they have always had, which running tasks rely on: a server without a trusted
// certificate would be refused.
func buildFor(taskType, engine string, c map[string]string) string {
	if c != nil && isMySQLToMongoDB(taskType) {
		switch setting := tlsSetting(c); {
		case setting == "false", setting == "skip-verify":
		case setting == "preferred" && engine == "mysql":
		default:
			c = maps.Clone(c)
			c[KeyTLS] = "true"
		}
	}
	return buildDSNByType(engine, c)
}

func isMySQLToMongoDB(taskType string) bool {
	return strings.EqualFold(strings.TrimSpace(taskType), MySQLToMongoDB)
}
