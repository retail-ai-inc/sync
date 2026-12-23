package dsn

import "testing"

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
