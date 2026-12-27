package export

import (
	"bytes"
	"io"
	"os"
	"strings"
)

// Keeping what a failed command said.
//
// The external commands wrote their standard error to this process's, so the
// reason a backup failed went into the container log and the job's recorded
// outcome said "exit status 1". By the time anybody read that outcome the log
// had rotated or the container had been replaced, and the answer to "why did
// last night's backup fail" was gone.

// stderrTailBytes is how much of a command's complaint is worth keeping. A
// failing mysql says its piece in a line or two; a command that fails per row
// could say megabytes, and the outcome is a column of the control database.
const stderrTailBytes = 4 << 10

// longestLine is how much of a line is held back until its end is there. No
// message is that long, so a longer line is left out rather than waited for.
const longestLine = 64 << 10

// complaint collects what a command writes to standard error, keeping the last
// few kilobytes of it, and passes it through to this process's standard error
// so the container log still has the whole of it.
//
// Both without the credentials, and so by whole lines: a command writes whenever
// its buffer is full, and what tells a password can be in another write than the
// password. end has to be called once the command has ended.
type complaint struct {
	// kept is masked before it is cut, or the end of a password could be left at
	// the start of it.
	kept string
	// line is the last line so far, and tooLong says that it is being left out.
	line        []byte
	tooLong     bool
	credentials masker
}

func (c *complaint) Write(p []byte) (int, error) {
	first := bytes.IndexAny(p, "\r\n") + 1
	if first == 0 {
		c.hold(p)
		return len(p), nil
	}
	c.hold(p[:first])
	last := bytes.LastIndexAny(p, "\r\n") + 1
	err := c.pass(c.held() + string(p[first:last]))
	c.hold(p[last:])
	return len(p), err
}

// end passes on a last line that the command did not finish.
func (c *complaint) end() { _ = c.pass(c.held()) }

func (c *complaint) hold(part []byte) {
	if c.tooLong = c.tooLong || len(c.line)+len(part) > longestLine; c.tooLong {
		c.line = nil
		return
	}
	c.line = append(c.line, part...)
}

// held is the line that was held back, which is then no longer held.
func (c *complaint) held() string {
	line := string(c.line)
	if c.tooLong {
		line = "(a line of over 64 KB is left out)\n"
	}
	c.line, c.tooLong = nil, false
	return line
}

func (c *complaint) pass(text string) error {
	if text == "" {
		return nil
	}
	masked := c.credentials.mask(text)
	c.kept += masked
	c.kept = c.kept[len(c.kept)-min(len(c.kept), stderrTailBytes):]
	_, err := io.WriteString(os.Stderr, masked)
	return err
}

// String is what to put in the error, or "" when the command said nothing.
func (c *complaint) String() string { return strings.TrimSpace(c.kept) }

// said renders a command's complaint for an error message, with a leading
// separator when there is anything to say.
func (c *complaint) said() string {
	kept := c.String()
	if kept == "" {
		return " (the command said nothing on standard error)"
	}
	return ": " + kept
}

var _ io.Writer = (*complaint)(nil)
