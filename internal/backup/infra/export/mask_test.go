package export

import (
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

func TestTheLogDoesNotHoldTheCredentialsOfAJob(t *testing.T) {
	for _, tc := range []struct{ name, url, password, account, said, want string }{
		{"as it is", "db:3306", "p w@1", "", "denied with p w@1 at db", "denied with *** at db"},
		{"in an address", "db", "p w@1", "", "mongodb://u:p%20w%401@db", "mongodb://u:***@db"},
		{"in an address, with an @ further on", "db", "p w@1", "", "u:p w@1@db and mongodb://u:p%20w%401@db for u@h",
			"u:***@db and mongodb://u:***@db for u@h"},
		{"as a query", "db", "p w@1", "", "password=p+w%401", "password=***"},
		{"quoted", "db", `a"b\c`, "", `parse "a\"b\\c"`, `parse "***"`},
		{"from the address", "mongodb://u:in%40url@db:27017/x", "", "", "in%40url and in@url", "*** and ***"},
		{"from one that does not parse", "mongodb://u:50%z@w@db", "", "", "bad mongodb://u:50%z@w@db", "bad mongodb://u:***@db"},
		{"service account", "db", "", "key-1", "gsutil: key-1", "gsutil: ***"},
		{"one within another", "mongodb://u:abc@db", "abcdef", "", "abcdef abc", "*** ***"},
		{"as our own address has it", "db", "a b&c", "", "cannot use a%20b%26c", "cannot use ***"},
		{"no password before one", "mongodb://u@db/x?authMechanismProperties=A:b@c", "", "", "b is bad", "b is bad"},
		{"an @ and a slash in it", "mongodb://u:a/b@c@db/x", "", "", "tried a/b@c", "tried ***"},
		// Only the whole of it is masked, or an "a" would be, wherever it stands.
		{"a slash after an @ in it", "u:a@b/c@db/x", "", "", "a table: tried a@b/c", "a table: tried ***"},
		{"an @ in it, before a tcp address", "u:p@ss@tcp(db:3306)/x", "", "", "p@ss for mysqldump", "*** for mysqldump"},
		{"an @ in an option", "mongodb://acc:k1==@acc.host/?appName=@acc@", "", "", "k1== is wrong", "*** is wrong"},
		{"an option in it", "u:p?appName=w@db:27017/?appName=@acc@", "", "", "p?appName=w is wrong", "*** is wrong"},
		{"what looks like a scheme in it", "u:p://w@db:3306/x", "", "", "p://w is wrong", "*** is wrong"},
		{"an @ in the user's name", "me@corp:hunter2@db:1", "", "", "hunter2 is wrong", "*** is wrong"},
		{"an option's name in it", "u:p&appName=w@db:3306/x", "", "", "p&appName=w is wrong", "*** is wrong"},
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
		"dial mongodb://u:other@db:27017":          "dial mongodb://u:***@db:27017",
		"dial mongodb://u:not/esc@ped@db:27017":    "dial mongodb://u:***@db:27017",
		"dial mongodb://u:an other@db:27017":       "dial mongodb://u:***@db:27017",
		"dial mongodb://u:12 other@db:27017":       "dial mongodb://u:***@db:27017",
		"dial mongodb://u:123456@db for 'u'@'h'":   "dial mongodb://u:***@db for 'u'@'h'",
		"dial mongodb://u:20-other@db for u@h":     "dial mongodb://u:***@h",
		`sent "{\"token\": \"Bearer other\"}"`:     `sent "{\"token\": ***`,
		`invalid token="an other".`:                `invalid token=***`,
		"--password an other -one --user u":        "--password ***",
		`token=\'an other\', refused`:              `token=***`,
		"no route (token=other): refused":          "no route (token=*** refused",
		"no route, token: Bearer other, refused":   "no route, token: Bearer *** refused",
		"--password='other one' is not known":      "--password=*** is not known",
		"--password other --user u":                "--password ***",
		"GET /o?access_token=other&alt=json":       "GET /o?access_token=***&alt=json",
		"GET /o?q=1&password=other HTTP/1.1":       "GET /o?q=1&password=*** HTTP/1.1",
		`got {"client_secret": "oth\"er", "n": 1}`: `got {"client_secret": ***, "n": 1}`,
		// Where a password without quotes ends is known to nobody.
		"password=an other & one: refused\r\nagain": "password=***\r\nagain",
		`sent "{\"password\": \"an other\"}" twice`: `sent "{\"password\": ***`,
		`password: "an "other" one" is wrong`:       `password: ***`,
		"password='it''s other' is wrong":           "password=***",
		"Authorization: Basic b3RoZXI=":             "Authorization: ***",
		"-H 'X-Auth: Bearer other' https://h":       "-H 'X-Auth: Bearer *** https://h",
		"the bearer token: other":                   "the bearer token: ***",

		// Nothing is hidden there, and it says why the command failed.
		"denied for 'u'@'h' (using password: YES) at 1":   "denied for 'u'@'h' (using password: YES) at 1",
		"denied (using password: NO), then token=other":   "denied (using password: NO), then token=***",
		"unexpected token at 5, duplicate for key = 'uk'": "unexpected token at 5, duplicate for key = 'uk'",
		"mongodb://db:27017 refused 'u'@'h'":              "mongodb://db:27017 refused 'u'@'h'",
		"an invalid bearer token\nmongodb://a:1,b:2/ x":   "an invalid bearer token\nmongodb://a:1,b:2/ x",
	} {
		got := (masker{}).mask(said)
		if got != want {
			t.Errorf("%q is logged as %q, want %q", said, got, want)
		}
		// What a command said is masked once by itself and once within the error.
		if again := (masker{}).mask(got); again != got {
			t.Errorf("%q becomes %q when it is masked again", got, again)
		}
	}
}

// To look through the rest of a line again for every secret in it takes minutes
// when the line has a few megabytes.
func TestAVeryLongLineIsMaskedInGoodTime(t *testing.T) {
	took := func(text string) time.Duration {
		started := time.Now()
		(masker{}).mask(text)
		return time.Since(started)
	}
	for _, part := range []string{"x://h:80 ", "token=a ", "password: NO) "} {
		lines := strings.Repeat(strings.Repeat(part, 200)+"\n", 32)
		line := strings.ReplaceAll(lines, "\n", " ")
		// Compared with the same in lines, because the race detector makes both a
		// lot slower, and tried more than once, because the computer can be busy.
		var one, several time.Duration
		for try := 0; try < 5; try++ {
			if one, several = took(line), took(lines); one < 5*several {
				break
			}
		}
		t.Logf("%q: %v in one line, %v in several", part, one, several)
		if one >= 5*several {
			t.Errorf("%d KB of %q took %v in one line and %v in several", len(line)>>10, part, one, several)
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
