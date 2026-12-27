package export

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"

	_ "github.com/go-sql-driver/mysql"
	"github.com/sirupsen/logrus"

	"github.com/retail-ai-inc/sync/internal/platform/dsn"
)

// buildMongoDBConnectionString builds the URI mongodump reads through. It goes
// through the shared builder so a backup addresses a cluster the same way
// replication does.
func buildMongoDBConnectionString(url, username, password string) string {
	return dsn.BuildDSNByType("mongodb", map[string]string{
		"user":     username,
		"password": password,
		"host":     url,
	})
}

// parseMySQLConnectionURL reads the host and port a backup connects to. The
// field is labelled a connection URL in the interface, so an operator fills in
// an ordinary DSN — and this used to be Split(url, ":") taking the first two
// parts, so "mysql://u:p@db:3306" gave the host "mysql" and the port "//u",
// and mysqldump went looking for a machine called mysql.
func parseMySQLConnectionURL(url string) (host, port string, err error) {
	unreadable := errors.New("the job's MySQL address cannot be used: it has to be host:port")
	address := strings.TrimSpace(url)
	if _, rest, found := strings.Cut(address, "://"); found {
		address = rest
	}
	if atInOption.MatchString(address) {
		return "", "", unreadable
	}
	// Credentials, which this does not use, end at the last @: a password that was
	// not escaped can hold any of what separates the parts, and no part of it may
	// be taken for the host, which is on the command line and in the log.
	address = address[strings.LastIndex(address, "@")+1:]
	// A trailing path is the database name, which the job names separately, and
	// options follow it.
	address = upTo(address, "/?")
	// A DSN in go-sql-driver's own form wraps the address in tcp(...).
	if inside, wrapped := strings.CutPrefix(address, "tcp("); wrapped {
		address = upTo(inside, ")")
	}

	host, port, _ = strings.Cut(address, ":")
	if strings.Trim(port, "0123456789") != "" {
		return "", "", unreadable
	}
	return cmp.Or(host, "localhost"), cmp.Or(port, "3306"), nil
}

// atInOption finds an address with an @ after the name of an option. That @ is
// a part of the value, or it ends a password that holds all that is before it,
// and nothing tells which.
var atInOption = regexp.MustCompile(`^(?:.*@)?(?:\w*\([^()]*\)|\[[^][]*\](?::\d*)?|[^/?@:]*(?::\d*)?)` +
	`(?:/[^?@]*)?\?[^=@]*=.*@`)

func buildMySQLConnectionString(url, username, password string) (host, port, user, pass string, err error) {
	host, port, err = parseMySQLConnectionURL(url)
	return host, port, username, password, err
}

func (e *BackupExecutor) maskMySQLPassword(args []string) string {
	maskedArgs := make([]string, len(args))
	copy(maskedArgs, args)

	for i, arg := range maskedArgs {
		// Mask password argument (-pPASSWORD)
		if strings.HasPrefix(arg, "-p") && len(arg) > 2 {
			maskedArgs[i] = "-p***"
		}
	}

	return strings.Join(maskedArgs, " ")
}

func (e *BackupExecutor) maskSensitiveArgs(args []string) string {
	maskedArgs := make([]string, len(args))
	copy(maskedArgs, args)

	for i, arg := range maskedArgs {
		if arg == "--uri" && i+1 < len(maskedArgs) {
			// Mask credentials in URI
			uri := maskedArgs[i+1]
			if strings.Contains(uri, "://") && strings.Contains(uri, "@") {
				// Format: mongodb://username:password@host:port/...
				parts := strings.Split(uri, "://")
				if len(parts) == 2 {
					protocolPart := parts[0] + "://"
					remaining := parts[1]

					if atIndex := strings.Index(remaining, "@"); atIndex != -1 {
						hostPart := remaining[atIndex:]
						credPart := remaining[:atIndex]

						if strings.Contains(credPart, ":") {
							maskedArgs[i+1] = protocolPart + "***:***" + hostPart
						}
					}
				}
			}
		}
	}

	return strings.Join(maskedArgs, " ")
}

// textOption finds the options of a MongoDB URI that hold any text. The addresses
// Azure gives out end with appName=@account@.
var textOption = regexp.MustCompile(`(?i)[?&](?:appName|authMechanismProperties)=[^&]*`)

// withoutTextOptions takes them out of an address. Before the ? there are none,
// and what looks like one is a part of a password.
func withoutTextOptions(address string) string {
	before, _, _ := strings.Cut(address, "?")
	return before + textOption.ReplaceAllString(address[len(before):], "")
}

// splitMongoPassword takes the password out of a MongoDB URI and returns the
// two separately, so the password never reaches a command line.
//
// The servers end at the first slash, and the password at the last @ before it,
// so an @ or a colon in it may be as it is. With a ? after an @, or with another
// @ after the slash, nothing tells where it ends: such a URI goes no further, and
// the error does not repeat it. Only in a textOption another @ is nothing unusual.
//
// A URI without one comes back unchanged with an empty password, which is what
// a source with no authentication looks like.
func splitMongoPassword(uri string) (string, string, error) {
	scheme, rest, found := strings.Cut(uri, "://")
	if found && !strings.Contains(rest, "@") {
		return uri, "", nil
	}
	servers := upTo(rest, "/")
	_, afterAt, _ := strings.Cut(servers, "@")
	end := strings.LastIndex(servers, "@")
	name, escaped, _ := strings.Cut(rest[:max(end, 0)], ":")
	user, err := url.PathUnescape(name)
	password, err2 := url.PathUnescape(escaped)
	if !found || end < 0 || err != nil || err2 != nil ||
		strings.Contains(afterAt, "?") || strings.Contains(withoutTextOptions(rest[end+1:]), "@") {
		return "", "", errors.New("the job's MongoDB address cannot be used: it has to be host:port, and a " +
			"user name or a password in it needs %, :, / and @ written as %25, %3A, %2F and %40")
	}
	if password == "" {
		return uri, "", nil
	}
	return scheme + "://" + url.User(user).String() + rest[end:], password, nil
}

// mongoDriverURI is a job's MongoDB URI for the driver, which refuses a password
// that is not escaped or takes a part of it for a server, and names that in its
// errors.
func mongoDriverURI(uri string) (string, error) {
	without, password, err := splitMongoPassword(uri)
	if err != nil || password == "" {
		return without, err
	}
	return strings.Replace(without, "@", url.UserPassword("", password).String()+"@", 1), nil
}

// mongoConfigFile writes the password where only this process can read it.
// mongoexport takes --config with a YAML password field, which is how it is
// meant to be given one.
func mongoConfigFile(password string) (string, func(), error) {
	if password == "" {
		return "", func() {}, nil
	}

	file, err := os.CreateTemp("", "mongo-credentials-*.yaml")
	if err != nil {
		return "", func() {}, fmt.Errorf("write the credentials file: %w", err)
	}
	remove := func() {
		if err := os.Remove(file.Name()); err != nil && !os.IsNotExist(err) {
			logrus.Warnf("[BackupExecutor] Failed to remove %s: %v", file.Name(), err)
		}
	}

	// CreateTemp already makes it 0600, which is the point of the file. The
	// value is quoted because a password may hold anything YAML would otherwise
	// read as syntax.
	quoted := strings.NewReplacer("\\", `\\`, `"`, `\"`).Replace(password)
	if _, err := fmt.Fprintf(file, "password: \"%s\"\n", quoted); err != nil {
		_ = file.Close()
		remove()
		return "", func() {}, fmt.Errorf("write the credentials file: %w", err)
	}
	if err := file.Close(); err != nil {
		remove()
		return "", func() {}, fmt.Errorf("write the credentials file: %w", err)
	}
	return file.Name(), remove, nil
}
