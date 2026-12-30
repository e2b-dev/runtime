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
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/filesystem"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// fakeSystemd puts a systemd-run that fails and a systemctl whose stop exits
// with stopExit first in PATH. The cgroup it returns the root of has events in
// it, or is gone when events is empty.
func fakeSystemd(t *testing.T, stopExit int, events string) (cgroupRoot string) {
	t.Helper()
	dir, cgroupRoot := t.TempDir(), t.TempDir()
	// The name of the unit, and so of its cgroup, is made in the call under test
	// and only the launcher is told it.
	run := "exit 1"
	if events != "" {
		run = `for a in "$@"; do case "$a" in --unit=*) d=` + cgroupRoot + `/system.slice/${a#--unit=}; mkdir -p "$d"; printf '` + events + `' > "$d/cgroup.events";; esac; done; exit 1`
	}
	for name, script := range map[string]string{
		"systemd-run": run, "systemctl": fmt.Sprintf("[ \"$1\" = stop ] && exit %d; echo failed", stopExit),
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700))
	}
	require.NoError(t, os.WriteFile(filepath.Join(cgroupRoot, "cgroup.controllers"), nil, 0o600))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))

	return cgroupRoot
}

// What systemd calls the service is no evidence, in any of these cases it is
// "failed": only a cgroup without a process is.
func TestRunJailedToolReportsAToolThatMayStillRun(t *testing.T) { //nolint:paralleltest // sets PATH
	const empty, populated = `populated 0\nfrozen 0\n`, `populated 1\nfrozen 0\n`
	for _, tc := range []struct { //nolint:paralleltest // sets PATH
		name     string
		stopExit int
		events   string
		legacy   bool
		ended    bool
	}{
		{name: "failed, and its cgroup is empty", events: empty, ended: true},
		{name: "failed, and its cgroup is gone", ended: true},
		{name: "forgotten, and its cgroup is gone", stopExit: unitNotLoaded, ended: true},
		{name: "failed, with a task that does not die", events: populated},
		{name: "forgotten, with a task that does not die", stopExit: unitNotLoaded, events: populated},
		{name: "systemd does not answer", stopExit: 1},
		{name: "a cgroup that says nothing", events: `frozen 0\n`},
		{name: "no unified hierarchy", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := fakeSystemd(t, tc.stopExit, tc.events)
			if tc.legacy {
				require.NoError(t, os.Remove(filepath.Join(root, "cgroup.controllers")))
			}
			ended, err := runJailedTool(t.Context(), root, "/dev/nbd0", nil, nil, "e2fsck")
			require.Error(t, err)
			require.Equal(t, tc.ended, ended, "%v", err)
		})
	}
}

func launch(t *testing.T, script string) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "systemd-run"), []byte("#!/bin/sh\n"+script+"\n"), 0o700))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

func jailless(t *testing.T, tool string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tool")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"+tool+"\n"), 0o700))

	return `while [ "$1" != -- ]; do shift; done; [ "$2 $3" = "/bin/sh -c" ] || exit 9; exec "$2" "$3" "$4" "$5" ` + path
}

// The launcher ends with statuses that e2fsck has for a filesystem it repaired.
// None of them may pass for a check, whatever the launcher prints.
func TestALauncherThatFailsIsNoTool(t *testing.T) { //nolint:paralleltest // sets PATH
	for _, status := range []int{0, 1, 2, 3, 4, 126, 127, 203, 226, 255} { //nolint:paralleltest // sets PATH
		for _, said := range []string{"", "/dev/nbd0: clean", "e2fsck 1.47.0 (5-Feb-2023)", "rootfs-tool-1.service ended 0"} { //nolint:paralleltest // sets PATH
			t.Run(fmt.Sprintf("%d %q", status, said), func(t *testing.T) {
				root := fakeSystemd(t, unitNotLoaded, "")
				launch(t, fmt.Sprintf("echo '%s'; exit %d", said, status))
				var ended bool
				fs := filesystem.Offline{Path: "/dev/nbd0", Run: func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) (err error) {
					ended, err = runJailedTool(ctx, root, "/dev/nbd0", in, out, name, args...)

					return err
				}}
				require.ErrorIs(t, fs.Check(t.Context(), true), ErrToolNotStarted)
				require.True(t, ended)
			})
		}
	}

	root := fakeSystemd(t, 1, "")
	t.Setenv("PATH", t.TempDir())
	ended, err := runJailedTool(t.Context(), root, "/dev/nbd0", nil, &bytes.Buffer{}, "e2fsck")
	require.True(t, ended, "nothing was started")
	require.ErrorIs(t, err, ErrToolNotStarted)
}

// What the tool itself says and how it ends gets through unchanged.
func TestRunJailedToolReportsTheToolsOwnEnd(t *testing.T) { //nolint:paralleltest // sets PATH
	const long = "awk 'BEGIN { for (i = 0; i < 9000; i++) printf \"x\" }'"
	for _, tc := range []struct { //nolint:paralleltest // sets PATH
		name, script, out string
		launcher          int
		check             bool // a repairing check accepts it
		want              error
	}{
		{name: "success", script: "echo fine", out: "fine\n\n", check: true},
		{name: "a repair of a filesystem with a label", script: "echo 'data: Inode 2 ref count is 4, should be 3.  FIXED.'; exit 1", out: "data: Inode 2 ref count is 4, should be 3.  FIXED.\n\n", check: true, want: filesystem.ToolExitError(1)},
		{name: "a repair without a word", script: "exit 1", out: "\n", check: true, want: filesystem.ToolExitError(1)},
		{name: "a repair that asks for a reboot", script: "exit 3", out: "\n", check: true, want: filesystem.ToolExitError(3)},
		{name: "a repair, and the launcher fails too", script: "exit 1", out: "\n", launcher: 255, check: true, want: filesystem.ToolExitError(1)},
		{name: "errors left", script: "exit 4", out: "\n", want: filesystem.ToolExitError(4)},
		{name: "no filesystem", script: "echo bad magic >&2; exit 8", out: "bad magic\n\n", want: filesystem.ToolExitError(8)},
		{name: "no newline at the end", script: long, out: strings.Repeat("x", 9000) + "\n", check: true},
		{name: "both streams, without newlines", script: "for i in 1 2 3; do printf out; printf err >&2; done; exit 1", out: "outerrouterrouterr\n", check: true, want: filesystem.ToolExitError(1)},
		{name: "the shell cannot run it", script: "exit 126", out: "\n", want: ErrToolNotStarted},
		{name: "the shell does not find it", script: "exit 127", out: "\n", want: ErrToolNotStarted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := fakeSystemd(t, unitNotLoaded, "")
			script := jailless(t, tc.script)
			if tc.launcher != 0 {
				script = fmt.Sprintf("(%s); exit %d", script, tc.launcher)
			}
			launch(t, script)
			var out bytes.Buffer
			ended, err := runJailedTool(t.Context(), root, "/dev/nbd0", nil, &out, "e2fsck")
			require.True(t, ended)
			if tc.want == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.want)
			}
			require.Equal(t, tc.out, out.String())
			fs := filesystem.Offline{Path: "/dev/nbd0", Run: func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) error {
				_, err := runJailedTool(ctx, root, "/dev/nbd0", in, out, name, args...)

				return err
			}}
			require.Equal(t, tc.check, fs.Check(t.Context(), true) == nil)
		})
	}

	t.Run("a tool that is killed with its shell", func(t *testing.T) {
		root := fakeSystemd(t, unitNotLoaded, "")
		launch(t, jailless(t, "kill -9 $PPID; exit 1"))
		ended, err := runJailedTool(t.Context(), root, "/dev/nbd0", nil, nil, "e2fsck")
		require.True(t, ended)
		require.ErrorContains(t, err, "did not tell its end")
		require.NotErrorIs(t, err, ErrToolNotStarted, "it may have written something")
	})
}

// The caller gets the reason, and not the end of a tool that lost its output.
func TestRunJailedToolThatPrintsTooMuch(t *testing.T) { //nolint:paralleltest // sets PATH
	root := fakeSystemd(t, unitNotLoaded, "")
	launch(t, jailless(t, "head -c 50000000 /dev/zero; exit 1"))
	ended := false
	fs := filesystem.Offline{Path: "/dev/nbd0", Run: func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) (err error) {
		ended, err = runJailedTool(ctx, root, "/dev/nbd0", in, out, name, args...)

		return err
	}}
	require.EqualError(t, fs.Check(t.Context(), true), "e2fsck: the tool printed too much")
	require.True(t, ended)
}

// Where a read of the pipe ends says nothing about the tool.
func TestToolReportDoesNotDependOnTheReads(t *testing.T) {
	t.Parallel()
	const mark = "rootfs-tool-1.service"
	for name, tc := range map[string]struct {
		said, out string
		ended     bool
		status    int
	}{
		"an ordinary run":              {said: mark + " started\nfine\n\n" + mark + " ended 1\n", out: "fine\n\n", ended: true, status: 1},
		"a mark inside a line":         {said: mark + " started\nno newline: " + mark + " ended 0\n", out: "no newline: " + mark + " ended 0\n"},
		"a mark after such a line":     {said: mark + " started\nno newline: " + mark + " ended 0\n" + mark + " ended 4\n", out: "no newline: " + mark + " ended 0\n", ended: true, status: 4},
		"a line that starts like one":  {said: mark + " started\nrootfs-tool-2 " + mark + " ended 0\n", out: "rootfs-tool-2 " + mark + " ended 0\n"},
		"a mark and more than a state": {said: mark + " started\n" + mark + " " + strings.Repeat("x", 90) + "\n", out: mark + " " + strings.Repeat("x", 90) + "\n"},
		"an end without its newline":   {said: mark + " started\n" + mark + " ended 0"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			check := func(how string, parts ...string) {
				var out bytes.Buffer
				report := &toolReport{mark: mark, out: &out}
				for _, part := range parts {
					n, err := report.Write([]byte(part))
					require.NoError(t, err)
					require.Equal(t, len(part), n)
				}
				require.True(t, report.started, how)
				require.Equal(t, tc.ended, report.ended, how)
				require.Equal(t, tc.status, report.status, how)
				require.Equal(t, tc.out, out.String(), how)
			}
			check("whole", tc.said)
			check("byte by byte", strings.Split(tc.said, "")...)
			for i := range tc.said {
				check(fmt.Sprintf("cut at %d", i), tc.said[:i], tc.said[i:])
			}
		})
	}
}

// The stop command ends with 1 when systemd does not answer, and so may the tool
// when it repaired something. Neither passes a check of a tool that may still run.
func TestACheckDoesNotPassWhileItsToolMayRun(t *testing.T) { //nolint:paralleltest // sets PATH
	for name, notStarted := range map[string]bool{"no tool started": true, "the tool made repairs": false} { //nolint:paralleltest // sets PATH
		t.Run(name, func(t *testing.T) {
			root := fakeSystemd(t, 1, `populated 1\n`)
			script, err := os.ReadFile(filepath.Join(strings.Split(os.Getenv("PATH"), ":")[0], "systemd-run"))
			require.NoError(t, err)
			if !notStarted {
				launch(t, strings.TrimSuffix(strings.TrimPrefix(string(script), "#!/bin/sh\n"), "exit 1\n")+jailless(t, "exit 1"))
			}
			ended := true
			fs := filesystem.Offline{Path: "/dev/nbd0", Run: func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) (err error) {
				ended, err = runJailedTool(ctx, root, "/dev/nbd0", in, out, name, args...)

				return err
			}}
			err = fs.Check(t.Context(), true)
			require.ErrorContains(t, err, "systemctl stop")
			require.Equal(t, notStarted, errors.Is(err, ErrToolNotStarted), "%v", err)
			require.False(t, ended)
		})
	}
}

// The real tools in the real jail repair a filesystem that has a label, which
// e2fsck then prints instead of the device.
func TestRunJailedToolRepairsALabelledFilesystem(t *testing.T) { //nolint:paralleltest // other tests set PATH
	requireJail(t)
	const size = 64 << 20
	image := filepath.Join(t.TempDir(), "image")
	require.NoError(t, os.WriteFile(image, nil, 0o600))
	require.NoError(t, os.Truncate(image, size))
	for _, args := range [][]string{{"mkfs.ext4", "-q", "-L", "data", image}, {"debugfs", "-w", "-R", "set_inode_field <2> links_count 9", image}} {
		out, err := exec.CommandContext(t.Context(), args[0], args[1:]...).CombinedOutput()
		require.NoError(t, err, "%s", out)
	}

	base, err := testutils.NewZeroDevice(size, header.RootfsBlockSize)
	require.NoError(t, err)
	cache, err := block.NewCache(size, header.RootfsBlockSize, filepath.Join(t.TempDir(), "cow"), false)
	require.NoError(t, err)
	overlay := block.NewOverlay(base, cache)
	defer overlay.Close()
	flags, err := featureflags.NewClient("", "", "")
	require.NoError(t, err)
	pool, err := nbd.NewDevicePool(1)
	require.NoError(t, err)
	defer pool.Close(context.WithoutCancel(t.Context()))
	go pool.Populate(t.Context())
	mount := nbd.NewDirectPathMount(overlay, pool, flags, logger.L())
	index, err := mount.Open(t.Context())
	require.NoError(t, err)
	defer mount.Close(context.WithoutCancel(t.Context()))
	device := nbd.GetDevicePath(index)
	copied, err := exec.CommandContext(t.Context(), "dd", "if="+image, "of="+device, "bs=1M", "conv=fsync").CombinedOutput()
	require.NoError(t, err, "%s", copied)

	var said bytes.Buffer
	var ends []error
	fs := filesystem.Offline{Path: device, Run: func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) error {
		ended, err := RunJailedTool(ctx, device, in, io.MultiWriter(&said, out), name, args...)
		require.True(t, ended)
		ends = append(ends, err)

		return err
	}}
	require.Error(t, fs.Check(t.Context(), false), "the fixture has nothing to repair")
	said.Reset()
	require.NoError(t, fs.Check(t.Context(), true))
	t.Logf("%s", said.String())
	require.Contains(t, said.String(), "data: ")
	require.NotContains(t, said.String(), device)
	require.Equal(t, filesystem.ToolExitError(1), ends[1])
	require.NoError(t, fs.Check(t.Context(), false))
}

func requireJail(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("requires root")
	}
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		t.Skip("requires systemd")
	}
	if _, err := os.Stat("/dev/nbd0"); err != nil {
		t.Skip("requires the nbd module")
	}
}

func TestRunJailedToolStartsNothing(t *testing.T) { //nolint:paralleltest // sets PATH
	fakeSystemd(t, 1, "")
	ended, err := RunJailedTool(t.Context(), "/dev/vda", nil, nil, "e2fsck")
	require.ErrorIs(t, err, errDeviceRefused)
	require.True(t, ended)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ended, err = RunJailedTool(ctx, "/dev/nbd0", nil, nil, "e2fsck")
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, ended)
}

func TestToolUnitSeesARealCgroup(t *testing.T) { //nolint:paralleltest // other tests set PATH
	if os.Geteuid() != 0 {
		t.Skip("requires root")
	}
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		t.Skip("requires systemd")
	}
	unit := toolUnit{name: "rootfs-tool-test-" + uuid.NewString() + ".service", cgroupRoot: "/sys/fs/cgroup"}
	out, err := exec.CommandContext(t.Context(), "systemd-run", "--collect", "--slice="+toolSlice, "--unit="+unit.name, "sleep", "60").CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.ErrorIs(t, unit.empty(), errToolStillRuns)
	require.NoError(t, unit.stop(t.Context()))
	require.NoError(t, unit.empty())
}

func TestRunJailedToolWithoutTheTool(t *testing.T) { //nolint:paralleltest // other tests set PATH
	requireJail(t)
	var out bytes.Buffer
	ended, err := RunJailedTool(t.Context(), "/dev/nbd0", nil, &out, "no-such-tool")
	t.Logf("%v", err)
	require.ErrorIs(t, err, ErrToolNotStarted)
	require.True(t, ended)

	out.Reset()
	_, err = RunJailedTool(t.Context(), "/dev/nbd0", nil, &out, "resize2fs")
	require.Error(t, err, "without arguments it fails, but it ran")
	require.NotErrorIs(t, err, ErrToolNotStarted, "%s", out.String())
}

func TestRunJailedToolEndsWithItsContext(t *testing.T) { //nolint:paralleltest // other tests set PATH
	requireJail(t)
	in, never, err := os.Pipe()
	require.NoError(t, err)
	defer in.Close()
	defer never.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var out bytes.Buffer
	start := time.Now()
	ended, err := RunJailedTool(ctx, "/dev/nbd0", in, &out, "debugfs", "-f", "-")
	require.ErrorIs(t, err, context.DeadlineExceeded, "%s", out.String())
	require.True(t, ended)
	took := time.Since(start)
	require.GreaterOrEqual(t, took, 2*time.Second, "the tool never waited: %s", out.String())
	require.Less(t, took, 10*time.Second)
	units, err := exec.CommandContext(t.Context(), "systemctl", "list-units", "--all", "--plain", "--no-legend", "rootfs-tool-*").Output()
	require.NoError(t, err)
	require.Empty(t, strings.TrimSpace(string(units)))
}
