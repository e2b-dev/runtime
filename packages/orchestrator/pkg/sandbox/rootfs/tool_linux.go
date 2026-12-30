//go:build linux

package rootfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/filesystem"
)

const (
	// jailedToolTimeout bounds one run of a tool that may read a whole filesystem.
	jailedToolTimeout = 5 * time.Minute
	// Stopping a tool: it is killed at once, so only a stuck device takes longer.
	toolStopTimeout  = 15 * time.Second
	toolStopAttempts = 3
)

// ErrToolNotStarted reports that this node could not start a jailed tool: it has
// no such tool where the jail looks, or could not make the jail. The jail looks
// in the image of the node, which has to have e2fsck, resize2fs, tune2fs and
// dumpe2fs in /usr/sbin and a shell in /bin/sh.
var ErrToolNotStarted = errors.New("this node cannot start the filesystem tool")

// jailedToolScript runs the tool and tells what became of it, each time on a line
// of its own that starts with the mark in $0. The launcher's exit status cannot
// tell: it fails with statuses that e2fsck uses for a repaired filesystem.
const jailedToolScript = `echo "$0 started"; "$@"; status=$?; echo; echo "$0 ended $status"; exit $status`

// RunJailedTool runs an e2fsprogs tool on the rootfs device, in the jail that
// every tool parsing a tenant's filesystem on the host runs in, with limits on
// memory, processes, CPU and its share of the disk. Its standard output and
// error go to out.
//
// The end of ctx kills the tool, also halfway through a write: only for a disk
// that is thrown away then. ended is false if the tool could not be shown to
// have ended, and then the device must not be given to another sandbox.
//
// An exit status in err, a filesystem.ToolExitError, is the tool's own and says that it
// ended by itself. ErrToolNotStarted says that nothing showed a start of this tool
// before the launcher ended. It is no promise about the disk: tools before this
// one may have written to it and, if ended is false, this one still may.
func RunJailedTool(ctx context.Context, devicePath string, in io.Reader, out io.Writer, name string, args ...string) (ended bool, err error) {
	return runJailedTool(ctx, "/sys/fs/cgroup", devicePath, in, out, name, args...)
}

func runJailedTool(ctx context.Context, cgroupRoot, devicePath string, in io.Reader, out io.Writer, name string, args ...string) (ended bool, err error) {
	if !nbdDevicePath.MatchString(devicePath) {
		return true, fmt.Errorf("%w %q", errDeviceRefused, devicePath)
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	ctx, cancel := context.WithTimeout(ctx, jailedToolTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()

	unit := toolUnit{name: "rootfs-tool-" + uuid.NewString() + ".service", cgroupRoot: cgroupRoot}
	// The unit's own limit is for a tool that outlives this process.
	jail := append(jailProperties(unit.name, time.Until(deadline)+toolStopTimeout, devicePath),
		"--slice="+toolSlice, "--property=MemoryMax=2G", "--property=MemorySwapMax=0", "--property=TasksMax=16",
		"--property=CPUQuota=100%", "--property=IOWeight=10",
		"--", "/bin/sh", "-c", jailedToolScript, unit.name, "/usr/sbin/"+name)
	cmd := exec.CommandContext(ctx, "systemd-run", append(jail, args...)...)
	report := &toolReport{mark: unit.name, out: out}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, report, report
	cmd.WaitDelay = 2 * time.Second // the tool has the output open until its unit is stopped
	err = report.result(name, cmd.Run())
	if report.ended && unit.empty() == nil {
		return true, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = errors.Join(ctxErr, textOf(err))
	}
	// Nothing starts the tool later without a launcher.
	if cmd.Process == nil && unit.empty() == nil {
		return true, err
	}
	if stopErr := unit.stop(context.WithoutCancel(ctx)); stopErr != nil {
		// No exit status is good enough while the tool may still run. The stop's
		// error can be unwrapped, but is never a filesystem.ToolExitError.
		if _, ok := errors.AsType[filesystem.ToolExitError](err); ok {
			err = textOf(err)
		}

		return false, errors.Join(err, stopErr)
	}

	return true, err
}

// textOf is err without anything to unwrap.
func textOf(err error) error {
	if err == nil {
		return nil
	}

	return errors.New(err.Error())
}

// toolReport passes on what the tool prints and keeps what jailedToolScript says
// about it, and the start of what is printed for the error of a tool that did not
// start.
type toolReport struct {
	mark string
	out  io.Writer

	line    []byte // the last line, while it can still become one with the mark
	inLine  bool   // the start of the last line was passed on, so its rest has no mark
	said    []byte
	started bool
	ended   bool
	status  int
}

func (r *toolReport) Write(p []byte) (int, error) {
	for rest := p; len(rest) > 0; {
		n := bytes.IndexByte(rest, '\n') + 1
		whole := n > 0
		if !whole {
			n = len(rest)
		}
		r.line = append(r.line, rest[:n]...)
		rest = rest[n:]
		// How the output was cut into writes must not matter.
		own := r.mark + " "
		canBeOwn := !r.inLine && len(r.line) <= 2*len(own) && strings.HasPrefix(own, string(r.line[:min(len(own), len(r.line))]))
		switch {
		case canBeOwn && !whole:
		case canBeOwn:
			r.note(strings.Fields(string(r.line[len(own):])))
			r.line = r.line[:0]
		default:
			r.inLine = !whole
			if err := r.pass(); err != nil {
				return 0, err
			}
		}
	}

	return len(p), nil
}

func (r *toolReport) note(words []string) {
	switch {
	case len(words) == 1 && words[0] == "started":
		r.started = true
	case len(words) == 2 && words[0] == "ended" && r.started:
		if status, err := strconv.Atoi(words[1]); err == nil {
			r.ended, r.status = true, status
		}
	}
}

func (r *toolReport) pass() error {
	const keep = 512
	r.said = append(r.said, r.line[:min(len(r.line), max(0, keep-len(r.said)))]...)
	line := r.line
	r.line = r.line[:0]
	if r.out == nil {
		return nil
	}
	_, err := r.out.Write(line)

	return err
}

// result is how the tool ended. runErr, the launcher's own end, is text for a
// diagnosis and nothing to unwrap.
func (r *toolReport) result(name string, runErr error) error {
	switch {
	// The shell's "cannot run it" and "not found". No exit status of e2fsprogs
	// has these bits.
	case !r.started, r.ended && (r.status == 126 || r.status == 127):
		return fmt.Errorf("%w: %s: %v: %q", ErrToolNotStarted, name, runErr, append(r.said, r.line...)) //nolint:errorlint // not a tool's status
	case !r.ended:
		return fmt.Errorf("%s started and did not tell its end: %v", name, runErr) //nolint:errorlint // not a tool's status
	case r.status != 0:
		return filesystem.ToolExitError(r.status)
	}

	return nil
}

// toolSlice is where systemd puts the cgroup of a tool's service.
const toolSlice = "system.slice"

// toolUnit is the transient service one tool runs in.
type toolUnit struct {
	name       string
	cgroupRoot string // where the unified cgroup hierarchy is mounted
}

// stop kills the service and returns nil once its cgroup has no process left.
// The state systemd reports is no evidence of that: a service whose process
// does not die of SIGKILL, because it waits for a device, becomes "failed" after
// TimeoutStopSec and is then forgotten, with the process still there.
func (u toolUnit) stop(ctx context.Context) error {
	var err error
	for range toolStopAttempts {
		if err = u.tryStop(ctx); err == nil {
			return nil
		}
	}

	return fmt.Errorf("stop %s: %w", u.name, err)
}

// unitNotLoaded is systemctl's exit status for a service that is gone or never was.
const unitNotLoaded = 5

func (u toolUnit) tryStop(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, toolStopTimeout)
	defer cancel()
	// An answer is needed, or systemd may still have the start before it.
	err := exec.CommandContext(ctx, "systemctl", "stop", "--quiet", u.name).Run()
	var exit *exec.ExitError
	if err != nil && (!errors.As(err, &exit) || exit.ExitCode() != unitNotLoaded) {
		return fmt.Errorf("systemctl stop: %w", errors.Join(ctx.Err(), err))
	}

	return u.empty()
}

// empty returns nil if no process is in the service's cgroup. A cgroup that is
// gone had none, as the kernel only removes an empty one.
func (u toolUnit) empty() error {
	// Without this an unmounted or a legacy hierarchy would look like a cgroup that is gone.
	if _, err := os.Stat(filepath.Join(u.cgroupRoot, "cgroup.controllers")); err != nil {
		return fmt.Errorf("no unified cgroup hierarchy: %w", err)
	}
	events, err := os.ReadFile(filepath.Join(u.cgroupRoot, toolSlice, u.name, "cgroup.events"))
	switch {
	case errors.Is(err, os.ErrNotExist), errors.Is(err, unix.ENODEV): // ENODEV: removed after the open
		return nil
	case err != nil:
		return err
	}
	for line := range strings.Lines(string(events)) {
		if strings.TrimSpace(line) == "populated 0" {
			return nil
		}
	}

	return errToolStillRuns
}

var errToolStillRuns = errors.New("the tool's cgroup still has a process")
