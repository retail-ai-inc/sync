package export

import (
	"io"
	"os"
	"strings"
	"testing"
)

func TestTheLogDoesNotHoldTheCredentialsOfAJob(t *testing.T) {
	for _, tc := range []struct{ name, url, password, account, said, want string }{
		{"as it is", "db:3306", "p w@1", "", "denied with p w@1 at db", "denied with *** at db"},
		{"in an address", "db", "p w@1", "", "mongodb://u:p%20w%401@db", "mongodb://u:***@db"},
		{"as a query", "db", "p w@1", "", "password=p+w%401", "password=***"},
		{"quoted", "db", `a"b\c`, "", `parse "a\"b\\c"`, `parse "***"`},
		{"from the address", "mongodb://u:in%40url@db:27017/x", "", "", "in%40url and in@url", "*** and ***"},
		{"from one that does not parse", "mongodb://u:50%z@w@db", "", "", "bad mongodb://u:50%z@w@db", "bad mongodb://u:***@db"},
		{"service account", "db", "", "key-1", "gsutil: key-1", "gsutil: ***"},
		{"one within another", "mongodb://u:abc@db", "abcdef", "", "abcdef abc", "*** ***"},
		{"none", "mongodb://db:27017", "", "", "mongodb://db:27017 refused", "mongodb://db:27017 refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var config ExecutorBackupConfig
			config.Database.URL, config.Database.Password = tc.url, tc.password
			config.Destination.ServiceAccount = tc.account
			if got := newMasker(config).mask(tc.said); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}

	if got := (&BackupExecutor{}).Masked("no job read yet"); got != "no job read yet" {
		t.Errorf("before a job is read, got %q", got)
	}
}

// What a command says on standard error goes to the log as it is said.
func TestACommandsComplaintIsPassedOnWithoutThePassword(t *testing.T) {
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stderr
	os.Stderr = write
	t.Cleanup(func() { os.Stderr = previous })

	var config ExecutorBackupConfig
	config.Database.Password = "s3cret-pw"
	complained := complaint{credentials: newMasker(config)}
	const said = "access denied using s3cret-pw\n"
	n, writeErr := complained.Write([]byte(said))
	os.Stderr = previous
	_ = write.Close()
	passed, _ := io.ReadAll(read)

	// A shorter count than was given would end the command's output early.
	if n != len(said) || writeErr != nil {
		t.Errorf("Write = %d, %v, want %d", n, writeErr, len(said))
	}
	if strings.Contains(string(passed), "s3cret-pw") || !strings.Contains(string(passed), "access denied using ***") {
		t.Errorf("passed on %q", passed)
	}
}
