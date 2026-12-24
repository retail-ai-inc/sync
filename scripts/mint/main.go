// Command mint prints a bearer token for the API, signed with the
// SYNC_TOKEN_SECRET in the environment. It exists because the API takes a
// Bearer header and has no cookie session, so a shell script needs a token the
// same way the web UI holds one.
package main

import (
	"fmt"
	"os"
	"strconv"

	"github.com/retail-ai-inc/sync/internal/identity/domain"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: mint <username> <access> [session-version]")
		os.Exit(2)
	}
	var version int64
	if len(os.Args) > 3 {
		var err error
		version, err = strconv.ParseInt(os.Args[3], 10, 64)
		if err != nil || version < 0 {
			fmt.Fprintln(os.Stderr, "invalid session version")
			os.Exit(2)
		}
	}
	fmt.Print(domain.GenerateUserSessionToken(os.Args[1], os.Args[2], version))
}
