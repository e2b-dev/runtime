//go:build linux

package nbd

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

type heldDeviceRead struct {
	block.Device

	offset   int64
	reads    atomic.Uint64
	entered  chan struct{}
	release  chan struct{}
	returned chan error
}

func (d *heldDeviceRead) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	// A repeated kernel read must not close entered twice or wait behind the first read.
	if off != d.offset || d.reads.Add(1) != 1 {
		return d.Device.ReadAt(ctx, p, off)
	}

	close(d.entered)
	<-d.release
	// A backing call such as a page fault can outlive request cancellation.
	n, err := d.Device.ReadAt(context.WithoutCancel(ctx), p, off)
	d.returned <- err

	return n, err
}

func TestPathDirect_CloseJoinsCancelledKernelRead(t *testing.T) { //nolint:paralleltest // Measures the process-wide handler join counter.
	featureFlags, err := featureflags.NewClient("", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = featureFlags.Close(context.WithoutCancel(t.Context())) })

	overlay := setupOverlay(t, 16*1024*1024)
	const offset = 4 * 1024 * 1024
	pattern := newPattern(int(header.RootfsBlockSize))
	_, err = overlay.WriteAt(pattern, offset)
	require.NoError(t, err)

	held := &heldDeviceRead{
		Device: overlay, offset: offset, entered: make(chan struct{}),
		release: make(chan struct{}), returned: make(chan error, 1),
	}
	mnt, path := setupNBDMount(t, featureFlags, held)
	release := sync.OnceFunc(func() { close(held.release) })
	t.Cleanup(release)

	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_DIRECT, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	buf, err := unix.Mmap(-1, 0, len(pattern), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_SHARED)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unix.Munmap(buf)) })

	readDone := make(chan error, 1)
	go func() {
		_, err := file.ReadAt(buf, offset)
		readDone <- err
	}()
	<-held.entered
	// Exercise a repeated backing read without waiting for a kernel timeout.
	repeated := make([]byte, len(pattern))
	n, err := held.ReadAt(t.Context(), repeated, offset)
	require.NoError(t, err)
	require.Equal(t, len(pattern), n)
	require.Equal(t, pattern, repeated)
	mnt.cancelfn()
	require.ErrorIs(t, <-readDone, unix.EIO, "the kernel must receive the cancellation response before backing I/O returns")
	require.NoError(t, file.Close())

	const stalled = "NBD close waiting for handlers"
	before := slowCloseCount(t, "handler_join")
	logged := testLogObserver.FilterMessage(stalled).Len()
	closed := make(chan error, 1)
	go func() { closed <- mnt.Close(t.Context()) }()
	// Observe the watchdog before releasing the backing read, not after Close.
	assert.Eventually(t, func() bool { return testLogObserver.FilterMessage(stalled).Len() > logged },
		2*deviceCloseWarnThreshold, 50*time.Millisecond)
	assert.Equal(t, before+1, slowCloseCount(t, "handler_join"))
	select {
	case err := <-closed:
		assert.Failf(t, "mount closed before the backing call returned", "close error: %v", err)
		release()
		require.NoError(t, <-held.returned)

		return
	default:
	}

	release()
	require.NoError(t, <-closed)
	require.NoError(t, <-held.returned)
	// Detaching the transport must leave the authoritative overlay usable.
	got := make([]byte, len(pattern))
	_, err = overlay.ReadAt(t.Context(), got, offset)
	require.NoError(t, err)
	require.Equal(t, pattern, got)
}

// The join deadline informs observers without letting Close release the backing device.
func TestHandlerJoinTimeoutKeepsMountUntilPhysicalCompletion(t *testing.T) { //nolint:paralleltest // Asserts the change in a process-wide counter.
	before := slowCloseCount(t, "handler_join_timeout")
	runtime := sandboxtypes.RuntimeMetadata{SandboxID: t.Name()}
	logCount := func() int {
		return testLogObserver.FilterMessage("NBD handler join timed out; retaining device until handlers return").FilterField(zap.String("sandbox.id", runtime.SandboxID)).Len()
	}
	previous := logCount()
	synctest.Test(t, func(t *testing.T) {
		d := NewDirectPathMount(nil, nil, nil, runtime.Logger())
		d.handlersWg.Add(1)
		release := sync.OnceFunc(d.handlersWg.Done)
		defer release()
		closed := make(chan error, 1)
		go func() { closed <- d.Close(t.Context()) }()
		synctest.Wait()
		time.Sleep(ioTimeout - time.Nanosecond)
		select {
		case <-d.HandlerJoinTimedOut():
			require.Fail(t, "join timeout before its budget")
		default:
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case <-d.HandlerJoinTimedOut():
		default:
			require.Fail(t, "join timeout not reported")
		}
		select {
		case <-closed:
			require.Fail(t, "mount closed with a live handler")
		default:
		}
		release()
		require.NoError(t, <-closed)
	})
	require.Equal(t, before+1, slowCloseCount(t, "handler_join_timeout"))
	require.Equal(t, previous+1, logCount())
}
