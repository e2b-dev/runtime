//go:build linux

package rootfs

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

const growBlockSize = int64(header.RootfsBlockSize)

func TestCheckGrowth(t *testing.T) {
	t.Parallel()
	const current = 4 * growBlockSize
	for name, tt := range map[string]struct {
		size int64
		want error
	}{
		"the size it has":      {size: current},
		"a block more":         {size: current + growBlockSize},
		"the largest disk":     {size: maxDiskSize},
		"a block less":         {size: current - growBlockSize, want: ErrShrink},
		"nothing":              {size: 0, want: ErrInvalidSize},
		"a negative size":      {size: -growBlockSize, want: ErrInvalidSize},
		"a part of a block":    {size: current + 1, want: ErrInvalidSize},
		"more than a disk has": {size: maxDiskSize + growBlockSize, want: ErrInvalidSize},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, CheckGrowth(current, tt.size), tt.want)
		})
	}
}

type faultyAttachment struct {
	Attachment

	size      int64
	sizeErr   error
	resize    func(size int64) error
	pathErr   error
	closeCall int
	sync      func()
	syncs     int
}

func (f *faultyAttachment) Sync(context.Context) error {
	f.syncs++
	f.sync()

	return nil
}
func (f *faultyAttachment) Path() (string, error) { return "/dev/nbd0", f.pathErr }
func (f *faultyAttachment) Close(context.Context) error {
	f.closeCall++

	return nil
}
func (f *faultyAttachment) DeviceSize() (int64, error) { return f.size, f.sizeErr }

func (f *faultyAttachment) Resize(_ context.Context, size int64) error { return f.resize(size) }

func newGrowDisk(t *testing.T, a *faultyAttachment) (*AttachedDisk, *OverlayDisk) {
	t.Helper()
	base, err := testutils.NewZeroDevice(4*growBlockSize, growBlockSize)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "rootfs.cow")
	cache, err := block.NewCache(4*growBlockSize, growBlockSize, path, false)
	require.NoError(t, err)
	disk := &OverlayDisk{Overlay: block.NewOverlay(base, cache), blockSize: growBlockSize, cachePath: path}
	a.size = 4 * growBlockSize
	p := NewProvider(disk, a, logger.NewNopLogger())
	t.Cleanup(func() { _ = p.Close(context.WithoutCancel(t.Context())) })

	return p, disk
}

// Whatever step fails, the disk and its device end at one size, or at the
// larger disk where the device's size is not known or its tail is in use.
func TestGrowRollsBackToTheDevicesSize(t *testing.T) {
	t.Parallel()
	refused, unknown := errors.New("the kernel refused"), errors.New("no size")
	const before, after = 4 * growBlockSize, 8 * growBlockSize

	for _, tc := range []struct {
		name       string
		deviceSize int64
		sizeErr    error
		writeTail  bool
		want       int64
		wantErrs   []error
	}{
		{name: "the device keeps its size", deviceSize: before, want: before, wantErrs: []error{refused}},
		{name: "the device grew and the call failed", deviceSize: after, want: after, wantErrs: []error{refused}},
		{name: "the device cannot say its size", deviceSize: before, sizeErr: unknown, want: after, wantErrs: []error{refused, unknown}},
		{name: "the tail was written", deviceSize: before, writeTail: true, want: after, wantErrs: []error{refused}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := &faultyAttachment{}
			p, disk := newGrowDisk(t, a)
			a.resize = func(int64) error {
				if tc.writeTail {
					_, err := disk.WriteAt(bytes.Repeat([]byte{1}, int(growBlockSize)), before)
					require.NoError(t, err)
				}
				a.size, a.sizeErr = tc.deviceSize, tc.sizeErr

				return refused
			}
			err := p.Grow(t.Context(), after, nil)
			for _, want := range tc.wantErrs {
				require.ErrorIs(t, err, want)
			}
			size, err := p.Size(t.Context())
			require.NoError(t, err)
			require.Equal(t, tc.want, size)

			a.sizeErr = nil
			a.resize = func(size int64) error {
				a.size = size

				return nil
			}
			require.NoError(t, p.Grow(t.Context(), after, nil))
			size, err = p.Size(t.Context())
			require.NoError(t, err)
			require.Equal(t, after, size)
			require.Equal(t, after, a.size)
		})
	}
}

// A capture flushes the device and swaps the cache a grow works on.
func TestGrowAndCaptureKeepOutOfEachOther(t *testing.T) {
	t.Parallel()
	a := &faultyAttachment{}
	p, disk := newGrowDisk(t, a)
	const after = 8 * growBlockSize
	captures := map[string]func() error{
		"swap": func() error {
			_, err := p.SwapForBackgroundSeal(t.Context())

			return err
		},
		"export": func() error {
			_, err := p.ExportDiffInPlace(t.Context(), nil)

			return err
		},
	}
	a.resize = func(size int64) error {
		for name, capture := range captures {
			require.ErrorIs(t, capture(), errDeviceHeld, name)
		}
		a.size = size

		return nil
	}
	a.sync = func() {
		require.ErrorIs(t, p.Grow(t.Context(), 2*after, nil), errDeviceHeld)
		size, err := disk.Size(t.Context())
		require.NoError(t, err)
		require.Equal(t, after, size)
	}
	require.NoError(t, p.Grow(t.Context(), after, nil))
	require.Equal(t, 0, a.syncs, "no flush during the resize")
	require.NoError(t, captures["swap"]())
	require.Equal(t, 1, a.syncs)
}

// Close ends a stuck open. A grow or a tool that waits for the device must not
// keep it from that.
func TestCloseEndsAnOpenThatAGrowWaitsFor(t *testing.T) {
	t.Parallel()
	for name, wait := range map[string]func(ctx context.Context, p *NBDProvider) error{
		"grow": func(ctx context.Context, p *NBDProvider) error { return p.Grow(ctx, 2*growBlockSize, nil) },
		"tool": func(ctx context.Context, p *NBDProvider) error {
			return p.HoldDevice(ctx, func(string) (bool, error) { return true, nil })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{}), openEntered: make(chan context.Context, 1), openRelease: make(chan struct{})}
				close(m.release)
				base, err := testutils.NewZeroDevice(growBlockSize, growBlockSize)
				require.NoError(t, err)
				p, err := NewNBDProvider(t.Context(), base, filepath.Join(t.TempDir(), "rootfs.cow"), nil, nil, logger.NewNopLogger())
				require.NoError(t, err)
				p.attachment.(*NBDAttachment).mnt = m
				started, waited := make(chan error, 1), make(chan error, 1)
				go func() { started <- p.Start(t.Context()) }()
				opening := <-m.openEntered
				go func() {
					<-opening.Done()
					close(m.openRelease)
				}()
				go func() { waited <- wait(t.Context(), p) }()
				synctest.Wait()

				start := time.Now()
				require.ErrorIs(t, p.Close(t.Context()), context.Canceled)
				require.Zero(t, time.Since(start))
				require.NoError(t, <-started, "whoever waits for the device gets the error")
				require.ErrorIs(t, <-waited, context.Canceled)
				require.False(t, p.DeviceRetained())
			})
		})
	}
}

// The budget is for the holder. What the close itself takes afterwards, a flush
// for example, has the bounds it has without one.
func TestCloseMayTakeLongerThanItsHolderMay(t *testing.T) {
	t.Parallel()
	m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{})}
	p := newHeldNBDProvider(t, m)
	p.heldBudget = 500 * time.Millisecond
	inUse, done := make(chan struct{}), make(chan struct{})
	held := make(chan error, 1)
	go func() {
		held <- p.HoldDevice(t.Context(), func(string) (bool, error) {
			close(inUse)
			<-done

			return true, nil
		})
	}()
	<-inUse
	closed := make(chan error, 1)
	go func() { closed <- p.Close(t.Context()) }()
	<-p.deviceHeld
	close(done)
	require.NoError(t, <-held)
	<-m.entered
	time.Sleep(p.heldBudget + p.heldBudget/2)
	require.Empty(t, closed)
	close(m.release)
	require.NoError(t, <-closed)
	require.False(t, p.DeviceRetained())
}

func TestHoldDevice(t *testing.T) {
	t.Parallel()
	a := &faultyAttachment{}
	p, _ := newGrowDisk(t, a)
	failure := errors.New("the tool failed")
	require.ErrorIs(t, p.HoldDevice(t.Context(), func(path string) (bool, error) {
		require.Equal(t, "/dev/nbd0", path)
		require.ErrorIs(t, p.Grow(t.Context(), 8*growBlockSize, nil), errDeviceHeld)

		return true, failure
	}), failure)
	require.NoError(t, p.HoldDevice(t.Context(), func(string) (bool, error) { return true, nil }))
	require.NoError(t, p.Close(t.Context()))
	require.Error(t, p.HoldDevice(t.Context(), func(string) (bool, error) {
		require.Fail(t, "a closed device was handed out")

		return true, nil
	}))
}

// A close that waited for a grow comes after the size the grow ended with.
func TestCloseComesAfterTheGrowsSize(t *testing.T) {
	t.Parallel()
	const before, after = 4 * growBlockSize, 8 * growBlockSize
	refused := errors.New("the kernel refused")
	for name, tt := range map[string]struct {
		resizeErr error
		want      int64
	}{
		"the device grows": {want: after},
		"the device stays": {resizeErr: refused, want: before},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a := &faultyAttachment{}
			p, _ := newGrowDisk(t, a)
			inResize, release := make(chan struct{}), make(chan struct{})
			a.resize = func(size int64) error {
				close(inResize)
				<-release
				if tt.resizeErr == nil {
					a.size = size
				}

				return tt.resizeErr
			}
			var applied atomic.Int64
			grown := make(chan error, 1)
			go func() { grown <- p.Grow(t.Context(), after, applied.Store) }()
			<-inResize
			closed := make(chan int64, 1)
			go func() {
				assert.NoError(t, p.Close(t.Context()))
				closed <- applied.Load()
			}()
			require.Eventually(t, func() bool { return p.custody.Load() != diskAvailable }, 5*time.Second, time.Millisecond)
			require.Empty(t, closed)
			close(release)
			require.Equal(t, tt.want, <-closed)
			require.ErrorIs(t, <-grown, tt.resizeErr)

			require.Error(t, p.Grow(t.Context(), after, func(int64) { assert.Fail(t, "a size after the close") }))
		})
	}
}

type cancellingDisk struct {
	*OverlayDisk

	cancel context.CancelFunc
}

func (d cancellingDisk) Grow(ctx context.Context, size int64) error {
	defer d.cancel()

	return d.OverlayDisk.Grow(ctx, size)
}

func TestGrowStartsNoStepAfterItsContext(t *testing.T) {
	t.Parallel()
	const before = 4 * growBlockSize
	a := &faultyAttachment{resize: func(int64) error {
		assert.Fail(t, "the device was resized for nobody")

		return nil
	}}
	p, disk := newGrowDisk(t, a)
	ctx, cancel := context.WithCancel(t.Context())
	p.disk = cancellingDisk{disk, cancel}
	var applied int64
	require.ErrorIs(t, p.Grow(ctx, 8*growBlockSize, func(size int64) { applied = size }), context.Canceled)
	require.Equal(t, before, applied, "the disk went back to its device's size")
	require.ErrorIs(t, p.Grow(ctx, 8*growBlockSize, nil), context.Canceled)
	size, err := p.Size(t.Context())
	require.NoError(t, err)
	require.Equal(t, before, size)
}

func TestPathGivesUpWithItsContext(t *testing.T) {
	t.Parallel()
	m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{}), openEntered: make(chan context.Context, 1), openRelease: make(chan struct{})}
	close(m.release)
	base, err := testutils.NewZeroDevice(growBlockSize, growBlockSize)
	require.NoError(t, err)
	p, err := NewNBDProvider(t.Context(), base, filepath.Join(t.TempDir(), "rootfs.cow"), nil, nil, logger.NewNopLogger())
	require.NoError(t, err)
	p.attachment.(*NBDAttachment).mnt = m
	started := make(chan error, 1)
	go func() { started <- p.Start(t.Context()) }()
	<-m.openEntered
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, p.HoldDevice(ctx, func(string) (bool, error) {
		assert.Fail(t, "there is no device yet")

		return true, nil
	}), context.DeadlineExceeded)
	close(m.openRelease)
	require.NoError(t, <-started)
	require.NoError(t, p.Close(t.Context()))
}

// A tool that cannot be shown to have ended may still write to the device. The
// close reports it, in bounded time, and neither detaches the device, which
// would give it to the next sandbox, nor closes the disk behind it.
func TestCloseLeavesAHeldDeviceAttached(t *testing.T) {
	t.Parallel()
	m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{})}
	close(m.release)
	p := newHeldNBDProvider(t, m)
	p.heldBudget = 50 * time.Millisecond
	stuck := errors.New("still running")
	require.ErrorIs(t, p.HoldDevice(t.Context(), func(string) (bool, error) { return false, stuck }), stuck)

	require.ErrorIs(t, p.Close(t.Context()), errDeviceHeld)
	require.Zero(t, m.calls.Load(), "the device was detached")
	_, err := p.disk.(*OverlayDisk).WriteAt(make([]byte, growBlockSize), 0)
	require.NoError(t, err, "the disk was closed")
	require.True(t, p.DeviceRetained())
	require.Positive(t, RetainedDevices())

	p.growMu.Unlock() // the end of the process, for this test
	<-p.closed
	require.EqualValues(t, 1, m.calls.Load())
}
