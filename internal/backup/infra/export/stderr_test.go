package export

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A recorded outcome of "exit status 1" is not a reason. Every backup job in
// staging failed with exactly that, and what the command had said was in a
// container log that had since been replaced.

func TestAFailingCommandsComplaintReachesTheError(t *testing.T) {
	var complained complaint
	cmd := exec.Command("sh", "-c", "echo 'ERROR 1045: access denied' >&2; exit 1")
	cmd.Stderr = &complained

	err := cmd.Run()
	if err == nil {
		t.Fatal("the command succeeded")
	}
	if !strings.Contains(complained.said(), "access denied") {
		t.Errorf("the error would read %q, which does not say why", complained.said())
	}
}

// A command that fails per row could say megabytes, and this ends up in a
// column of the control database.
func TestOnlyTheTailIsKept(t *testing.T) {
	var complained complaint
	_, _ = complained.Write([]byte(strings.Repeat("a", stderrTailBytes)))
	_, _ = complained.Write([]byte(strings.Repeat("b", stderrTailBytes)))

	kept := complained.String()
	if len(kept) > stderrTailBytes {
		t.Errorf("kept %d bytes, want at most %d", len(kept), stderrTailBytes)
	}
	if strings.Contains(kept, "a") {
		t.Error("kept the beginning; the end is where a command says why it stopped")
	}
}

// A command that failed silently says so, rather than leaving a message that
// trails off after the exit status.
func TestSilenceIsReportedAsSilence(t *testing.T) {
	var complained complaint
	if got := complained.said(); !strings.Contains(got, "said nothing") {
		t.Errorf("said() = %q, want it to report the silence", got)
	}
}

// passedOn is what do writes to this process's standard error.
func passedOn(t *testing.T, do func()) string {
	t.Helper()

	file, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stderr
	os.Stderr = file
	defer func() { os.Stderr = previous }()
	do()
	_ = file.Close()
	written, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(written)
}

// A command writes whenever its buffer is full, so a password can arrive in two
// halves, and neither of them is the password.
func TestAPasswordThatArrivesInTwoHalvesIsMasked(t *testing.T) {
	for name, exit := range map[string]int{"failed": 2, "completed": 0} {
		t.Run(name, func(t *testing.T) {
			binDir := stubPATH(t)
			stubBin(t, binDir, "mysqldump", "printf 'no use of hunt' >&2; sleep 0.2; printf 'er2 at tokyo' >&2", exit)
			cfg := mysqlBackupConfig("sql", "", "gs://b")
			e := newExecutor()
			e.credentials = newMasker(cfg)

			var err error
			passed := passedOn(t, func() {
				err = e.executeExternalMySQLDump(context.Background(), "tokyo", "3306", "svc", "hunter2",
					"app", "orders", filepath.Join(t.TempDir(), "orders.sql"), cfg)
			})
			// The last line has no end, and is passed on all the same.
			if passed != "no use of *** at tokyo" {
				t.Errorf("passed on %q", passed)
			}
			if (err != nil) != (exit != 0) {
				t.Fatalf("err = %v for an exit status of %d", err, exit)
			}
			if err != nil && !strings.HasSuffix(err.Error(), ": no use of *** at tokyo") {
				t.Errorf("err = %v, want what the command said without the password", err)
			}
		})
	}
}

// Cut first, the end of a password could be left at the start of what is kept,
// and nothing would take that for one.
func TestWhatIsKeptIsMaskedBeforeItIsCut(t *testing.T) {
	complained := complaint{credentials: newMasker(mysqlBackupConfig("", "", ""))}
	passedOn(t, func() {
		// The last three of its characters would be the first three kept.
		_, _ = complained.Write([]byte("hunter2" + strings.Repeat("y", stderrTailBytes-4) + "\n"))
	})
	if kept := complained.String(); len(kept) < stderrTailBytes-4 || strings.Contains(kept, "er2") {
		t.Errorf("kept %d bytes that begin with %.10q", len(kept), kept)
	}
}

// A line that does not end is not held back for as long as the command runs, and
// letting it go in pieces cuts no password in two either.
func TestALineThatDoesNotEndIsPassedOnWithoutThePassword(t *testing.T) {
	const block = "yhunter2"
	for lead := range len(block) { // the line is cut at every place in it, twice
		complained := complaint{credentials: newMasker(mysqlBackupConfig("", "", ""))}
		line := strings.Repeat("y", lead) + strings.Repeat(block, 3*stderrTailBytes/len(block)+200)
		passed := passedOn(t, func() {
			for rest := line; rest != ""; {
				n := min(997, len(rest))
				_, _ = complained.Write([]byte(rest[:n]))
				if held := len(complained.line); held > 2*stderrTailBytes {
					t.Fatalf("%d bytes are held back", held)
				}
				rest = rest[n:]
			}
			complained.end()
		})
		if want := strings.ReplaceAll(line, "hunter2", "***"); passed != want {
			t.Fatalf("with %d in front, %d of %d passwords are masked", lead,
				strings.Count(passed, "***"), strings.Count(line, "hunter2"))
		}
	}
}
