package export

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// TestAMongoPasswordNeverReachesTheCommandLine covers the leak the MySQL path
// was already fixed for.
//
// Anything in argv is in /proc/<pid>/cmdline for the life of the process,
// readable by anyone on the node, and this is the password to the payment
// database. Masking only ever applied to the copy that was logged.
func TestAMongoPasswordNeverReachesTheCommandLine(t *testing.T) {
	for given, want := range map[string]struct{ uri, password string }{
		"mongodb://backup:hunter2@mongos:27017/?authSource=admin": {
			"mongodb://backup@mongos:27017/?authSource=admin", "hunter2"},
		"mongodb+srv://b%40ckup:p%40s%3As@cluster/x": {"mongodb+srv://b%40ckup@cluster/x", "p@s:s"},
		"mongodb://u:hunter2@a:1,b:2/x?authMechanismProperties=A:b%40c": {
			"mongodb://u@a:1,b:2/x?authMechanismProperties=A:b%40c", "hunter2"},
		"mongodb://acc:hunter2==@acc.example.com:10255/?ssl=true&appName=@acc@&w=1": {
			"mongodb://acc@acc.example.com:10255/?ssl=true&appName=@acc@&w=1", "hunter2=="},
		"mongodb://u:hunter2@db:1/x?authMechanismProperties=TOKEN_RESOURCE:api://a@b": {
			"mongodb://u@db:1/x?authMechanismProperties=TOKEN_RESOURCE:api://a@b", "hunter2"},
		"mongodb://u:hun?ter2@db:1/x": {"mongodb://u@db:1/x", "hun?ter2"},
		// The driver refuses these, and mongoexport never meets the password.
		"mongodb://u:hun@ter2@db:27017/":          {"mongodb://u@db:27017/", "hun@ter2"},
		"mongodb://u:hun:ter2@a:1,b:2/":           {"mongodb://u@a:1,b:2/", "hun:ter2"},
		"mongodb://u:hun@&appName=ter2@db:27017/": {"mongodb://u@db:27017/", "hun@&appName=ter2"},
		"mongodb://me@corp:hun%40t:e@r2@db/?w=1":  {"mongodb://me%40corp@db/?w=1", "hun@t:e@r2"},
		// url.Parse does not read a socket's path, and the driver does.
		"mongodb://u:hunter2@%2Ftmp%2Fmongodb.sock/x": {"mongodb://u@%2Ftmp%2Fmongodb.sock/x", "hunter2"},
		// A source with no authentication is left exactly as it was.
		"mongodb://mongos:27017/?directConnection=true": {"mongodb://mongos:27017/?directConnection=true", ""},
		"mongodb://u@mongos:27017/":                     {"mongodb://u@mongos:27017/", ""},
	} {
		uri, password, err := splitMongoPassword(given)
		if err != nil || uri != want.uri || password != want.password {
			t.Errorf("%s came back as %q and %q (%v)", given, uri, password, err)
		}
		if password == "" || strings.HasPrefix(given, "mongodb+srv:") { // which asks a name server
			continue
		}
		// To list the collections the driver is given the password too, and has to
		// read the same one: what it takes for a server is in its errors.
		again, err := mongoDriverURI(given)
		read := options.Client().ApplyURI(again)
		if err != nil || read.Auth == nil || read.Auth.Password != password || strings.Contains(strings.Join(read.Hosts, ","), "ter2") {
			t.Errorf("of %s the driver reads %+v at %v (%v)", given, read.Auth, read.Hosts, err)
		}
	}
}

// One that mongoexport cannot use was handed to it as it was, with the password.
func TestAMongoAddressThatCannotBeUsedDoesNotReachTheCommandLine(t *testing.T) {
	for _, address := range []string{
		"mongodb://u:hunter%zz2@db:27017/", "mongodb://u:hun/ter2@db:27017/", "mongodb://u%zz:hunter2@db:27017/",
		"mongodb://svc:pw@mongodb://u:hunter2@db:27017/", "u:hunter2@db:27017",
		"mongodb://u:hun@ter/zz2@db:27017/", "mongodb://u:hun@ter?zz2@db:27017/", "mongodb://u:hun@ter/a?b=zz2@db:27017/",
		"mongodb://u:hun@ter/a?appName=x&b=zz2@db:27017/", "mongodb://u:hun@ter/a&appName=zz2@db:27017/",
		"mongodb://u:hun@?appName=ter2@db:27017/", "mongodb://db:27017/hun?b=ter2@zz",
	} {
		t.Run(address, func(t *testing.T) {
			binDir := stubPATH(t)
			stubBin(t, binDir, "mongoexport", mongoexportStubBody, 0)
			err := newExecutor().executeExternalMongoExportWithOptions(context.Background(), address, "shop",
				"orders", filepath.Join(t.TempDir(), "orders.json"), mongoBackupConfig(""))
			if err == nil || !strings.Contains(err.Error(), "host:port") {
				t.Fatalf("err = %v, want one that says what the address has to be", err)
			}
			for _, part := range []string{"hun", "ter", "zz", "pw"} {
				if strings.Contains(err.Error(), part) {
					t.Errorf("%v holds a part of the password", err)
				}
			}
			stubWasNotInvoked(t, binDir, "mongoexport")

			// Nor does the driver get it, which would quote what it cannot read.
			address, whole := strings.CutPrefix(address, "mongodb://")
			if !whole {
				return
			}
			config := mongoBackupConfig("")
			config.Database.URL = address
			if _, err := newExecutor().getMongoDBCollections(context.Background(), &config, "^orders"); err == nil ||
				!strings.Contains(err.Error(), "host:port") {
				t.Errorf("listing the collections: err = %v, want the same", err)
			}
		})
	}
}

func TestTheMongoCredentialsFileIsPrivateAndTemporary(t *testing.T) {
	path, remove, err := mongoConfigFile(`pa"ss\word`)
	if err != nil {
		t.Fatalf("mongoConfigFile: %v", err)
	}
	defer remove()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("mode = %o, want 0600", mode)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.Contains(string(body), `password: "pa\"ss\\word"`) {
		t.Errorf("file = %q, want the password quoted", body)
	}

	remove()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Error("the credentials file outlived the export")
	}

	// No password, no file.
	empty, removeEmpty, err := mongoConfigFile("")
	defer removeEmpty()
	if err != nil || empty != "" {
		t.Errorf("mongoConfigFile(\"\") = %q (%v), want no file", empty, err)
	}
}

// A credentials file that cannot be written is an error, not a backup that
// quietly runs without the password and exports nothing.
func TestACredentialsFileThatCannotBeWrittenIsReported(t *testing.T) {
	// TMPDIR at a path that is not a directory: CreateTemp cannot work there.
	blocker := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocker: %v", err)
	}
	t.Setenv("TMPDIR", blocker)

	path, remove, err := mongoConfigFile("hunter2")
	defer remove()
	if err == nil {
		t.Errorf("mongoConfigFile wrote %q under a TMPDIR that is a file", path)
	}
	if path != "" {
		t.Errorf("a failed write still returned a path: %q", path)
	}
}
