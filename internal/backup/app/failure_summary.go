package app

import "strings"

// What Slack, the console and the control database are told about a backup that
// failed.
//
// The error itself never goes there. It repeats the output of the command that
// failed, which can hold a password or a token in any form. The words below are
// looked for in it, and only what stands beside them is told. The whole error
// is in the log, with the job's own credentials masked.

type phrase struct{ in, says string }

// failedSteps are the errors of the export and transfer packages, by what was
// being done.
var failedSteps = []phrase{
	{"failed to expand table patterns", "listing the tables"},
	{"mongoexport", "MongoDB export"},
	{"mysqldump", "MySQL export"},
	{"MySQL export failed", "MySQL export"},
	{"mysql command failed", "MySQL export"},
	{"python csv conversion failed", "CSV conversion"},
	{"zip failed", "compression"},
	{"GCS upload failed", "upload"},
	{"gsutil upload failed", "upload"},
	{"the upload reported success", "check of the upload"},
	{"snapshot", "copy of the control database"},
}

// failureCauses are in small letters, as they are compared.
var failureCauses = []phrase{
	{"no table was selected", "no table was selected"},
	{"unsupported database type", "the database type is not supported"},
	{"it has to be host:port", "the address is not host:port"},
	{"open backup credentials", "the credentials could not be read"},
	{"access denied", "access denied"},
	{"accessdenied", "access denied"},
	{"authentication failed", "access denied"},
	{"not authorized", "access denied"},
	{"permission denied", "permission denied"},
	{"does not have storage.", "permission denied"},
	{"no such host", "the host was not found"},
	{"unknown mysql server host", "the host was not found"},
	{"connection refused", "the server could not be reached"},
	{"can't connect to", "the server could not be reached"},
	{"server selection", "the server could not be reached"},
	{"no reachable servers", "the server could not be reached"},
	{"lost connection", "the connection was lost"},
	{"connection reset", "the connection was lost"},
	{"unknown database", "the database does not exist"},
	{"bucketnotfound", "the bucket does not exist"},
	{"bucket does not exist", "the bucket does not exist"},
	{"no space left", "the disk is full"},
	{"executable file not found", "the command is not installed"},
	{"deadline exceeded", "it took too long"},
	{"i/o timeout", "it took too long"},
	{"signal: killed", "the command was killed"},
}

// failureSummary names the first step that failed, and its cause when that is a
// known one.
func failureSummary(message string) string {
	if summaries[message] {
		return message
	}
	step, rest, found := first(message, failedSteps)
	if found {
		// A job with several tables can have failed in several ways. A cause from
		// after another step began is not the cause of this one.
		for _, other := range failedSteps {
			if at := strings.Index(rest, other.in); at >= 0 && other.says != step {
				rest = rest[:at]
			}
		}
	}
	cause, _, known := first(strings.ToLower(rest), failureCauses)
	switch {
	case found && known:
		return step + ": " + cause
	case found:
		return step + ", see the log"
	case known:
		return cause
	}
	return "see the log"
}

// summaries are all the answers of failureSummary. The history holds them, and the
// report sums up what it finds there again, so that nothing else can get out.
var summaries = func() map[string]bool {
	all := map[string]bool{"see the log": true}
	for _, cause := range failureCauses {
		all[cause.says] = true
		for _, step := range failedSteps {
			all[step.says+": "+cause.says] = true
			all[step.says+", see the log"] = true
		}
	}
	return all
}()

// first finds the phrase that comes first in a text, and answers what it says
// and the text from there on.
func first(text string, phrases []phrase) (says, rest string, found bool) {
	from := len(text)
	for _, p := range phrases {
		if at := strings.Index(text, p.in); at >= 0 && at < from {
			from, says, found = at, p.says, true
		}
	}
	if !found {
		return "", text, false
	}
	return says, text[from:], true
}
