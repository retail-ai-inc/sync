package dsn

import (
	"strings"
	"testing"
)

func TestAPairNamesADifferentEngineOnEachSide(t *testing.T) {
	for _, spelling := range []string{"mysql-mongodb", "MySQL-MongoDB", " mysql-mongodb "} {
		if got := SourceType(spelling); got != "mysql" {
			t.Errorf("SourceType(%q) = %q, want mysql", spelling, got)
		}
		if got := TargetType(spelling); got != "mongodb" {
			t.Errorf("TargetType(%q) = %q, want mongodb", spelling, got)
		}
	}
}

// A failure means upgrading changes how an existing task's connections are built.
func TestATypeThatIsNotAPairIsTheSameOnBothSides(t *testing.T) {
	for _, same := range []string{"mysql", "MariaDB", "mongodb", "postgresql", "redis", ""} {
		if SourceType(same) != same || TargetType(same) != same {
			t.Errorf("%q became %q and %q, want it untouched on both sides",
				same, SourceType(same), TargetType(same))
		}
	}
}

func TestAMySQLToMongoDBTaskChecksCertificatesUnlessToldOtherwise(t *testing.T) {
	for _, tt := range []struct{ tls, source, target string }{
		{"", "tls=true", "tls=true"},
		{"true", "tls=true", "tls=true"},
		{"on", "tls=true", "tls=true"},
		{"preferred", "tls=preferred", "tls=true"},
		{"skip-verify", "tls=skip-verify", "tlsInsecure=true"},
		{"false", "", ""},
	} {
		c := conn("u", "p", "db.example", "1", "shop")
		if tt.tls != "" {
			c[KeyTLS] = tt.tls
		}
		for side, got := range map[string]struct{ dsn, want string }{
			"source": {BuildSourceDSN(MySQLToMongoDB, c), tt.source},
			"target": {BuildTargetDSN(MySQLToMongoDB, c), tt.target},
		} {
			if !strings.Contains(got.dsn, got.want) || (got.want == "") == strings.Contains(got.dsn, "tls") ||
				strings.Contains(got.want, "tls=true") && strings.Contains(got.dsn, "tlsInsecure") {
				t.Errorf("tls %q: the %s is %q, want %q", tt.tls, side, got.dsn, got.want)
			}
		}
		if c[KeyTLS] != tt.tls {
			t.Errorf("tls %q: the task's own settings were changed to %q", tt.tls, c[KeyTLS])
		}
	}
}

// Running tasks rely on these: with a checked certificate asked of them, those
// whose server has none would no longer connect.
func TestTheOtherTaskTypesKeepTheirTLSDefaults(t *testing.T) {
	for _, engine := range []string{"mysql", "mariadb", "mongodb", "postgresql", "redis"} {
		for _, tls := range []string{"", "true", "false", "skip-verify", "preferred"} {
			c := conn("u", "p", "db.example", "1", "shop")
			if tls != "" {
				c[KeyTLS] = tls
			}
			want := BuildDSNByType(engine, c)
			if source, target := BuildSourceDSN(engine, c), BuildTargetDSN(engine, c); source != want || target != want {
				t.Errorf("%s with tls %q: %q and %q, want %q for both", engine, tls, source, target, want)
			}
		}
	}
	if BuildSourceDSN(MySQLToMongoDB, nil) != "" || BuildTargetDSN("mysql", nil) != "" {
		t.Error("a task without a connection got one")
	}
}
