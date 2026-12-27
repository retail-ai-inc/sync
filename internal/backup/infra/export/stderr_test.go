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
	complained.end()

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

// What tells a password can be in one write and the password in the next, or a
// part of it, however long the line is already.
func TestNothingOfALineIsPassedOnBeforeItsEnd(t *testing.T) {
	filler := strings.Repeat("y", 3*stderrTailBytes)
	for said, want := range map[string]string{
		"hunter2":                        "***",
		`password="an other one", again`: "password=***, again",
		"Bearer other, again":            "Bearer *** again",
	} {
		line, passed := filler+" "+said+"\r", ""
		for cut := len(filler); cut < len(line); cut++ {
			complained := complaint{credentials: newMasker(mysqlBackupConfig("", "", ""))}
			passed = passedOn(t, func() {
				_, _ = complained.Write([]byte(line[:cut]))
				_, _ = complained.Write([]byte(line[cut:] + "the end"))
				complained.end()
			})
			if passed != filler+" "+want+"\rthe end" {
				t.Fatalf("%q in two writes is passed on as %q", said, passed[len(filler):])
			}
			if kept := complained.String(); !strings.HasSuffix(kept, want+"\rthe end") {
				t.Fatalf("%q in two writes is kept as %q", said, kept)
			}
		}
	}
}

// A line longer than any message is left out, and not what follows it.
func TestALineThatIsTooLongIsNotWaitedFor(t *testing.T) {
	var complained complaint
	passed := passedOn(t, func() {
		for range 5 {
			_, _ = complained.Write([]byte(strings.Repeat("y", longestLine/3)))
			if held := len(complained.line); held > longestLine {
				t.Fatalf("%d bytes are held back", held)
			}
		}
		_, _ = complained.Write([]byte("password=other\nthe reason"))
		complained.end()
	})
	if want := "(a line of over 64 KB is left out)\nthe reason"; passed != want || complained.String() != want {
		t.Errorf("passed on %.200q and kept %.200q, want %q", passed, complained.String(), want)
	}
}
