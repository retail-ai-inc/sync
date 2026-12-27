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
		{"as our own address has it", "db", "a b&c", "", "cannot use a%20b%26c", "cannot use ***"},
		{"before an @ after the host", "mongodb://u:in-url@db:27017/x?authMechanismProperties=A:b@c", "", "",
			"tried in-url", "tried ***"},
		{"no password before one", "mongodb://u@db/x?authMechanismProperties=A:b@c", "", "", "b is bad", "b is bad"},
		{"an @ and a slash in it", "mongodb://u:a/b@c@db/x", "", "", "tried a/b@c", "tried ***"},
		{"an @ in it, before a tcp address", "u:p@ss@tcp(db:3306)/x", "", "", "p@ss for mysqldump", "*** for mysqldump"},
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

// A command also says what it was not given: the token it fetched, or a setting
// it found by itself.
func TestTheLogHoldsNoPasswordOrTokenThatIsNotTheJobsEither(t *testing.T) {
	for said, want := range map[string]string{
		"dial mongodb://u:other@db:27017":                 "dial mongodb://u:***@db:27017",
		"dial mongodb://u:not/esc@ped@db:27017":           "dial mongodb://u:***@db:27017",
		"no route (token=other): refused":                 "no route (token=*** refused",
		"--password='other one' is not known":             "--password=*** is not known",
		"GET /o?access_token=other&alt=json":              "GET /o?access_token=***&alt=json",
		`got {"client_secret": "oth\"er", "n": 1}`:        `got {"client_secret": ***, "n": 1}`,
		`sent "{\"password\":\"other\"}" and failed`:      `sent "{\"password\":*** and failed`,
		"Authorization: Bearer other-other-other-other":   "Authorization: Bearer ***",
		"denied for 'u'@'h' (using password: YES) at 1":   "denied for 'u'@'h' (using password: YES) at 1",
		"denied for 'u'@'h' (using password: NO)":         "denied for 'u'@'h' (using password: NO)",
		"unexpected token at 5, duplicate for key = 'uk'": "unexpected token at 5, duplicate for key = 'uk'",
	} {
		if got := (masker{}).mask(said); got != want {
			t.Errorf("%q is logged as %q, want %q", said, got, want)
		}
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
