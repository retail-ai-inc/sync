package export

import (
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

// complaint collects what a command writes to standard error, keeping the last
// few kilobytes of it, and passes it through to this process's standard error
// so the container log still has the whole of it.
//
// Both without the credentials, and so by whole lines: a command writes whenever
// its buffer is full, and neither half of a password is one.
type complaint struct {
	// kept is masked before it is cut, or the end of a password could be left at
	// the start of it.
	kept string
	// line is the part of the last line that has been written so far.
	line        string
	credentials masker
}

func (c *complaint) Write(p []byte) (int, error) {
	text := c.line + string(p)
	end := strings.LastIndexByte(text, '\n') + 1
	if len(text)-end > 2*stderrTailBytes {
		// A line this long is not waited for. What goes ahead is masked, and leaves
		// behind more than a password can be long.
		text = c.credentials.mask(text)
		end = len(text) - min(len(text), stderrTailBytes)
	}
	c.line = text[end:]
	return len(p), c.pass(text[:end])
}

// end passes on a last line that the command did not finish. To be called when
// the command has ended.
func (c *complaint) end() {
	line := c.line
	c.line = ""
	_ = c.pass(line)
}

func (c *complaint) pass(text string) error {
	if text == "" {
		return nil
	}
	masked := c.credentials.mask(text)
	c.kept = tail(c.kept + masked)
	_, err := io.WriteString(os.Stderr, masked)
	return err
}

func tail(text string) string { return text[len(text)-min(len(text), stderrTailBytes):] }

// String is what to put in the error, or "" when the command said nothing.
func (c *complaint) String() string {
	return strings.TrimSpace(tail(c.kept + c.credentials.mask(c.line)))
}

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
