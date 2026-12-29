//go:build linux

package fsgrow

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/envd/internal/services/fsfreeze"
)

const (
	smallDisk = 64 << 20
	largeDisk = 1 << 30
)

func run(ctx context.Context, t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	require.NoErrorf(t, err, "%s %s: %s", name, strings.Join(args, " "), out)

	return strings.TrimSpace(string(out))
}

func scratchDisk(t *testing.T, mountFlags uintptr, mkfsArgs ...string) (mountpoint, device string, setSize func(int64)) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("requires root (mount(2) and the resize both need it)")
	}
	for _, tool := range []string{"losetup", "mkfs.ext4", "e2fsck"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("requires %s: %v", tool, err)
		}
	}
	control, err := os.Open("/dev/loop-control")
	if err != nil {
		t.Skipf("requires loop devices: %v", err)
	}
	require.NoError(t, control.Close())

	dir := t.TempDir()
	image := filepath.Join(dir, "scratch.img")
	require.NoError(t, os.WriteFile(image, nil, 0o600))
	require.NoError(t, os.Truncate(image, smallDisk))
	device = run(t.Context(), t, "losetup", "--find", "--show", image)
	t.Cleanup(func() { run(context.WithoutCancel(t.Context()), t, "losetup", "--detach", device) })

	run(t.Context(), t, "mkfs.ext4", append([]string{"-q", "-b", "4096"}, append(mkfsArgs, device)...)...)
	mountpoint = filepath.Join(dir, "mnt")
	require.NoError(t, os.Mkdir(mountpoint, 0o755))
	require.NoError(t, unix.Mount(device, mountpoint, "ext4", mountFlags, ""))
	t.Cleanup(func() { assert.NoError(t, unix.Unmount(mountpoint, unix.MNT_DETACH)) })

	return mountpoint, device, func(size int64) {
		require.NoError(t, os.Truncate(image, size))
		run(t.Context(), t, "losetup", "--set-capacity", device)
	}
}

func TestGrowMountedFilesystem(t *testing.T) {
	t.Parallel()
	mountpoint, _, setSize := scratchDisk(t, 0, "-O", "^sparse_super2")
	kept := filepath.Join(mountpoint, "kept")
	require.NoError(t, os.WriteFile(kept, []byte("before the grow"), 0o644))

	same, err := New().Grow(t.Context(), mountpoint, 0)
	require.NoError(t, err)
	assert.Equal(t, uint64(smallDisk), same.Device)
	assert.Equal(t, same.FreeBefore, same.Free, "a filesystem that fills its disk is left alone")

	setSize(largeDisk)
	grown, err := New().Grow(t.Context(), mountpoint, largeDisk)
	require.NoError(t, err)
	assert.Equal(t, uint64(largeDisk), grown.Device)
	assert.Greater(t, grown.Filesystem, uint64(largeDisk*9/10))
	assert.Greater(t, grown.Free, same.Free)
	assert.Greater(t, grown.Reserved, same.Reserved, "the reserve is the kernel's, which scales it")

	again, err := New().Grow(t.Context(), mountpoint, largeDisk)
	require.NoError(t, err)
	assert.Equal(t, grown.Filesystem, again.Filesystem)
	got, err := os.ReadFile(kept)
	require.NoError(t, err)
	assert.Equal(t, "before the grow", string(got))
}

func TestGrowRefusesWhatTheKernelCannotResize(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		mountFlags uintptr
		mkfsArgs   []string
	}{
		"sparse_super2":      {mkfsArgs: []string{"-O", "sparse_super2"}},
		"a read-only mount":  {mountFlags: unix.MS_RDONLY, mkfsArgs: []string{"-O", "^sparse_super2"}},
		"no ext4 filesystem": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			mountpoint := "/proc"
			if tt.mkfsArgs != nil {
				var setSize func(int64)
				mountpoint, _, setSize = scratchDisk(t, tt.mountFlags, tt.mkfsArgs...)

				_, err := New().Grow(t.Context(), mountpoint, 0)
				require.ErrorIs(t, err, ErrUnsupported, "asking before the disk grew has to tell")
				setSize(largeDisk)
			}
			_, err := New().Grow(t.Context(), mountpoint, 0)
			require.ErrorIs(t, err, ErrUnsupported)
		})
	}
}

// A filesystem-only pause freezes the filesystem, which can meet a grow.
func TestGrowOfAFrozenFilesystemWaitsForTheThaw(t *testing.T) {
	t.Parallel()
	mountpoint, device, setSize := scratchDisk(t, 0, "-O", "^sparse_super2")
	setSize(largeDisk)
	freezer := fsfreeze.New()
	require.NoError(t, freezer.Freeze(mountpoint))
	thawed := false
	t.Cleanup(func() {
		if !thawed {
			_ = freezer.Thaw(mountpoint)
		}
	})

	done := make(chan error, 1)
	go func() {
		_, err := New().Grow(context.WithoutCancel(t.Context()), mountpoint, largeDisk)
		done <- err
	}()
	select {
	case err := <-done:
		require.Fail(t, "the grow of a frozen filesystem returned", "%v", err)
	case <-time.After(300 * time.Millisecond):
	}
	// What the pause would store: a filesystem no step of the grow has touched.
	run(t.Context(), t, "e2fsck", "-fn", "-E", "journal_only", device)

	thawed = true
	require.NoError(t, freezer.Thaw(mountpoint))
	require.NoError(t, <-done)
}

func TestGrowWaitsForTheDeviceSize(t *testing.T) {
	t.Parallel()
	mountpoint, _, setSize := scratchDisk(t, 0, "-O", "^sparse_super2")

	g := New()
	g.deviceWait = 20 * time.Millisecond
	_, err := g.Grow(t.Context(), mountpoint, largeDisk)
	require.ErrorIs(t, err, ErrDeviceTooSmall)

	g.deviceWait = time.Minute
	reads := 0
	g.deviceSize = func(fd int) (uint64, error) {
		if reads++; reads == 3 {
			setSize(largeDisk)
		}

		return deviceSize(fd)
	}
	grown, err := g.Grow(t.Context(), mountpoint, largeDisk)
	require.NoError(t, err)
	assert.Equal(t, uint64(largeDisk), grown.Device)
}

func TestResizeWaitsOutARunningResize(t *testing.T) {
	t.Parallel()
	busy := 3
	g := Grower{resize: func(int, uint64) error {
		if busy--; busy >= 0 {
			return unix.EBUSY
		}

		return nil
	}}
	require.NoError(t, g.resizeWhenIdle(t.Context(), 0, 1))

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	g.resize = func(int, uint64) error { return unix.EBUSY }
	err := g.resizeWhenIdle(ctx, 0, 1)
	require.ErrorIs(t, err, unix.EBUSY)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	g.resize = func(int, uint64) error { return unix.ENOSPC }
	err = g.resizeWhenIdle(t.Context(), 0, 1)
	require.ErrorIs(t, err, unix.ENOSPC)
	require.NotErrorIs(t, err, ErrUnsupported)
}
