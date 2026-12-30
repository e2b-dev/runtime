//go:build linux

package filesystem

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

// maxToolOutput is the most a tool may print where the output is kept: the
// filesystem decides how much there is.
const maxToolOutput = 16 << 20

// Tool runs one e2fsprogs tool with its standard output and error on out. An exit
// status of the tool, and of nothing that was needed to run it, is a ToolExitError.
type Tool func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) error

// ToolExitError is the exit status of a tool that ran and ended with a failure.
type ToolExitError int

func (e ToolExitError) Error() string { return fmt.Sprintf("exit status %d", int(e)) }

// HostTool runs a tool as this process, for a filesystem that is trusted.
func HostTool(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	// The output is parsed, so the host's locale must not translate it.
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, out

	err := cmd.Run()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok && exit.ExitCode() >= 0 {
		return ToolExitError(exit.ExitCode())
	}

	return err
}

// Offline changes an ext4 filesystem that is not mounted.
type Offline struct {
	Path string
	Run  Tool
}

var errTooMuchOutput = errors.New("the tool printed too much")

// limitedBuffer does not embed the buffer: io.Copy would find its ReadFrom, which
// has no limit.
type limitedBuffer struct {
	buf  bytes.Buffer
	over bool // more than maxToolOutput was written
}

// Write drops what is over the limit and reports no error. An error would close the
// tool's output, and a tool that writes to a disk could die of that halfway through.
func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.over = b.over || b.buf.Len()+len(p) > maxToolOutput
	if b.over {
		return len(p), nil
	}

	return b.buf.Write(p)
}

func (b *limitedBuffer) String() string { return b.buf.String() }

func (o Offline) output(ctx context.Context, name string, args ...string) (string, error) {
	var out limitedBuffer
	err := o.Run(ctx, nil, &out, name, args...)
	if out.over {
		// In place of the exit status, which a caller could accept.
		err = errors.Join(errTooMuchOutput, ctx.Err())
	}
	if err != nil {
		return out.String(), fmt.Errorf("%s: %w", name, err)
	}

	return out.String(), nil
}

// fsck runs e2fsck on the whole filesystem and accepts the exit bits given.
func (o Offline) fsck(ctx context.Context, mode string, accepted int) (string, error) {
	out, err := o.output(ctx, "e2fsck", "-f", mode, o.Path)
	if exit, ok := errors.AsType[ToolExitError](err); ok && int(exit)&^accepted == 0 {
		return out, nil
	}

	return out, err
}

// Check replays the journal and makes the safe repairs if fix is set, and
// otherwise only passes a filesystem without an error.
func (o Offline) Check(ctx context.Context, fix bool) error {
	mode, accepted := "-n", 0
	if fix {
		mode, accepted = "-p", e2fsckErrorsCorrected|e2fsckRebootRecommended
	}
	_, err := o.fsck(ctx, mode, accepted)

	return err
}

func (o Offline) header(ctx context.Context) (map[string]string, error) {
	out, err := o.output(ctx, "dumpe2fs", "-h", o.Path)
	if err != nil {
		return nil, err
	}
	header := map[string]string{}
	for line := range strings.Lines(out) {
		if name, value, ok := strings.Cut(line, ":"); ok {
			header[name] = strings.TrimSpace(value)
		}
	}

	return header, nil
}
