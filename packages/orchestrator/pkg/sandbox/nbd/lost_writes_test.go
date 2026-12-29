//go:build linux

package nbd

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// refusingProv refuses writes while refuse is set. The test sends one request
// at a time, so the replies order its accesses.
type refusingProv struct {
	nopProv

	refuse bool
}

func (p *refusingProv) WriteAt(b []byte, _ int64) (int, error) { return p.result(len(b)) }

func (p *refusingProv) WriteZeroesAt(_, length int64) (int, error) { return p.result(int(length)) }

func (p *refusingProv) result(n int) (int, error) {
	if p.refuse {
		return 0, errBackendWrite
	}

	return n, nil
}

// A refused write is answered with an error, but its writer may have been told
// it landed long before: the range must not read as its older content, and no
// flush may succeed, until something is stored there.
func TestDispatchFailsReadsAndFlushesOfLostWrites(t *testing.T) {
	t.Parallel()

	const bs = uint32(4096)
	prov := &refusingProv{}
	conn := &replyConn{reqCh: make(chan []byte, 8), replies: make(chan Response, 8)}
	d := NewDispatch(conn, prov, true, logger.L())
	done := make(chan error, 1)
	go func() { done <- d.Handle(t.Context()) }()

	var handle uint64
	send := func(typ uint16, block uint64, blocks uint32) error {
		handle++
		request := nbdRequest(typ, handle, block*uint64(bs), blocks*bs)
		if typ == NBDCmdWrite {
			request = append(request, bytes.Repeat([]byte{1}, int(blocks*bs))...)
		}
		conn.reqCh <- request
		select {
		case reply := <-conn.replies:
			require.Equal(t, handle, reply.Handle)
			if reply.Error != 0 {
				return errors.New("refused")
			}
			if typ == NBDCmdRead {
				// replyConn also cuts the payload into replies.
				for range blocks * bs / 16 {
					<-conn.replies
				}
			}

			return nil
		case <-time.After(5 * time.Second):
			require.Fail(t, "no reply")

			return nil
		}
	}

	require.NoError(t, send(NBDCmdFlush, 0, 0))

	prov.refuse = true
	require.Error(t, send(NBDCmdWrite, 10, 4))
	require.Error(t, send(NBDCmdWriteZeroes, 20, 1))
	require.Error(t, send(NBDCmdTrim, 30, 1))
	prov.refuse = false

	require.Error(t, send(NBDCmdFlush, 0, 0))
	require.Error(t, send(NBDCmdFlush, 0, 0), "a flush keeps failing, unlike an fsync")
	require.Error(t, send(NBDCmdRead, 13, 4), "a read that touches a lost block")
	require.Error(t, send(NBDCmdRead, 20, 1))
	require.NoError(t, send(NBDCmdRead, 14, 6), "the blocks between the lost ones")
	require.NoError(t, send(NBDCmdRead, 30, 1), "a trim the backend refused loses nothing")

	require.NoError(t, send(NBDCmdWrite, 10, 3))
	require.NoError(t, send(NBDCmdRead, 10, 3))
	require.Error(t, send(NBDCmdRead, 13, 1), "only the rewritten blocks are whole again")
	require.NoError(t, send(NBDCmdTrim, 13, 1))
	require.Error(t, send(NBDCmdFlush, 0, 0))
	require.NoError(t, send(NBDCmdWriteZeroes, 20, 1))
	require.NoError(t, send(NBDCmdFlush, 0, 0), "nothing is lost any more")

	close(conn.reqCh)
	require.Error(t, <-done)
}

func writeOf(offset uint64, length int64) command {
	return command{op: opWrite, offset: offset, length: length}
}

func (l *lostWrites) has(block uint64) bool {
	return l.checkRead(writeOf(block*lostWriteBlockSize, lostWriteBlockSize)) != nil
}

// The backend call and its record are two steps, so mutations of one range that
// overlap in time may record in either order. Whichever does, a refusal is not
// cleared by a write that was already under way.
func TestLostWritesOverlapInTime(t *testing.T) {
	t.Parallel()

	const bs = lostWriteBlockSize
	t.Run("a write under way does not clear a refusal", func(t *testing.T) {
		t.Parallel()
		var l lostWrites
		stored := l.begin(writeOf(0, 4*bs))
		refused := l.begin(writeOf(1*bs, bs))
		l.lose(refused)
		l.store(stored)
		require.False(t, l.has(0))
		require.True(t, l.has(1))
		require.False(t, l.has(2))
	})
	t.Run("a write under way still clears what was lost before it", func(t *testing.T) {
		t.Parallel()
		var l lostWrites
		l.lose(l.begin(writeOf(0, 4*bs)))
		stored := l.begin(writeOf(0, 4*bs))
		l.lose(l.begin(writeOf(3*bs, 2*bs)))
		l.store(stored)
		require.False(t, l.has(0))
		require.True(t, l.has(3))
		require.True(t, l.has(4))
	})
	t.Run("a refusal recorded last wins", func(t *testing.T) {
		t.Parallel()
		var l lostWrites
		refused := l.begin(writeOf(0, bs))
		l.store(l.begin(writeOf(0, bs)))
		l.lose(refused)
		require.True(t, l.has(0))
	})
	t.Run("a refused trim clears and loses nothing", func(t *testing.T) {
		t.Parallel()
		var l lostWrites
		l.lose(l.begin(writeOf(0, bs)))
		l.drop(l.begin(writeOf(0, 2*bs)))
		require.True(t, l.has(0))
		require.False(t, l.has(1))
		require.Empty(t, l.running)
	})
}

// However many refusals overlap one mutation that is held, the record of it
// stays one span, and it clears nothing they touched.
func TestLostWritesOverlapIsBounded(t *testing.T) {
	t.Parallel()

	const (
		bs     = lostWriteBlockSize
		blocks = 1 << 10
	)
	var l lostWrites
	l.lose(l.begin(writeOf(0, blocks*bs)))
	held := l.begin(writeOf(0, blocks*bs))
	for i := range uint64(100_000) {
		l.lose(l.begin(writeOf((100+i%200)*bs, bs)))
	}
	require.Equal(t, blockRange{100, 300}, held.refused)
	require.Len(t, l.running, 1)
	l.store(held)
	require.EqualValues(t, 200, l.count.Load(), "only the span stays lost")
	require.False(t, l.has(99))
	require.True(t, l.has(100))
	require.True(t, l.has(299))
	require.False(t, l.has(300))
	l.store(l.begin(writeOf(100*bs, 200*bs)))
	require.NoError(t, l.checkFlush())
}

// A request that covers part of a block loses the block but does not make it whole.
func TestLostWritesPartialBlocks(t *testing.T) {
	t.Parallel()

	const bs = lostWriteBlockSize
	var l lostWrites
	l.lose(l.begin(writeOf(512, bs)))
	require.True(t, l.has(0))
	require.True(t, l.has(1))
	l.store(l.begin(writeOf(512, bs)))
	require.True(t, l.has(0))
	require.True(t, l.has(1))
	l.store(l.begin(writeOf(0, bs+512)))
	require.False(t, l.has(0))
	require.True(t, l.has(1))
	l.store(l.begin(writeOf(bs, bs)))
	require.NoError(t, l.checkFlush())
}

// The worst case for the record is every other block lost.
func TestLostWritesMemoryBound(t *testing.T) {
	t.Parallel()

	const blocks = (64 << 30) / lostWriteBlockSize
	var l lostWrites
	for block := uint64(0); block < blocks; block += 2 {
		l.blocks.Add(block)
	}
	size := l.blocks.GetSizeInBytes()
	t.Logf("64 GiB with every other block lost: %d KiB", size>>10)
	require.LessOrEqual(t, size, uint64(blocks/8+blocks/8/64), "one bit per block and the container headers")
}

// A loss at no known place refuses every flush for good and fails no read.
func TestLostWritesUnlocated(t *testing.T) {
	t.Parallel()

	var l lostWrites
	l.loseUnlocated(unix.EIO)
	l.store(l.begin(writeOf(0, lostWriteBlockSize)))
	require.ErrorIs(t, l.checkFlush(), ErrLostWrite)
	require.ErrorIs(t, l.checkFlush(), unix.EIO)
	require.False(t, l.has(0))
}

// Two checks of one disk overlap, and the kernel reports the same refusals to
// each. The first samples no refusal, then two arrive and the second check
// samples both. If the second could end meanwhile, the first would find both
// reported and take its own failure for a loss of unknown place, which nothing
// the guest writes would ever clear.
func TestLostWritesOverlappingSyncs(t *testing.T) {
	t.Parallel()

	var l lostWrites
	failed := func() error { return unix.EIO }
	second := make(chan error, 1)
	overlapped := false
	require.ErrorIs(t, l.checkSync(func() error {
		for block := range uint64(2) {
			l.lose(l.begin(writeOf(block*lostWriteBlockSize, lostWriteBlockSize)))
		}
		go func() { second <- l.checkSync(failed) }()
		select {
		case err := <-second:
			overlapped = true
			second <- err
		case <-time.After(500 * time.Millisecond):
		}

		return failed()
	}), unix.EIO)
	require.ErrorIs(t, receive(t, second, "the second check"), unix.EIO)

	for block := range uint64(2) {
		l.store(l.begin(writeOf(block*lostWriteBlockSize, lostWriteBlockSize)))
	}
	require.NoError(t, l.checkSync(func() error { return nil }), "every refused block is stored again")
	assert.False(t, overlapped, "the second check waits for the first")
}

// A refusal explains the kernel's report of a failed write, and no other
// failure of the same sync.
func TestLostWritesSyncErrorBesideARefusal(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		err       error
		explained bool
	}{
		"failed write":    {unix.EIO, true},
		"unrelated error": {unix.ENOMEM, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var l lostWrites
			l.lose(l.begin(writeOf(0, lostWriteBlockSize)))
			require.ErrorIs(t, l.checkSync(func() error { return &os.PathError{Op: "sync", Err: tc.err} }), tc.err)
			l.store(l.begin(writeOf(0, lostWriteBlockSize)))

			err := l.checkSync(func() error { return nil })
			if tc.explained {
				require.NoError(t, err)

				return
			}
			require.ErrorIs(t, err, ErrLostWrite)
			require.ErrorIs(t, err, tc.err)
		})
	}
}

// shortProv takes only part of a request and reports no error.
type shortProv struct{ nopProv }

func (shortProv) WriteAt(b []byte, _ int64) (int, error) { return len(b) - 1, nil }

func (shortProv) WriteZeroesAt(_, length int64) (int, error) { return int(length) - 1, nil }

func TestDispatchShortWritesAreLost(t *testing.T) {
	t.Parallel()

	for name, typ := range map[string]uint16{"write": NBDCmdWrite, "zeroes": NBDCmdWriteZeroes} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			conn := &replyConn{reqCh: make(chan []byte, 1), replies: make(chan Response, 1)}
			d := NewDispatch(conn, shortProv{}, true, logger.L())
			go func() { _ = d.Handle(t.Context()) }()
			request := nbdRequest(typ, 1, 0, 4096)
			if typ == NBDCmdWrite {
				request = append(request, make([]byte, 4096)...)
			}
			conn.reqCh <- request
			require.NotZero(t, (<-conn.replies).Error)
			require.ErrorIs(t, d.lost.checkFlush(), ErrLostWrite)
			close(conn.reqCh)
		})
	}
}

// heldRefusal refuses a write only once released.
type heldRefusal struct {
	block.Device

	entered chan struct{}
	release chan struct{}
}

func (h *heldRefusal) WriteAt([]byte, int64) (int, error) {
	h.entered <- struct{}{}
	<-h.release

	return 0, errBackendWrite
}

// heldCallTimeout bounds each wait of the test that holds a write. It is far
// above what a call takes and below the kernel's timeout of the held request.
const heldCallTimeout = 30 * time.Second

// receive fails the test if nothing arrives in time.
func receive[T any](t *testing.T, from <-chan T, what string) T {
	t.Helper()

	select {
	case v := <-from:
		return v
	case <-time.After(heldCallTimeout):
		require.Failf(t, "nothing arrived", "%s did not arrive in %s", what, heldCallTimeout)
	}

	var none T

	return none
}

// Close and a preflight share one descriptor. Close waits for the preflight that
// uses it, and one that comes later finds no device instead of a closed
// descriptor, or one whose number names another file by then. The slow-close
// watchdog counts the wait.
func TestPathDirect_WritebackAgainstClose(t *testing.T) {
	t.Parallel()

	flags, err := featureflags.NewClient("", "", "")
	require.NoError(t, err)
	overlay := setupOverlay(t, 10<<20)
	backend := &heldRefusal{Device: overlay, entered: make(chan struct{}, 8), release: make(chan struct{})}
	core, logs := observer.New(zap.WarnLevel)
	mnt := NewDirectPathMount(backend, newPartitionedPool(t), flags, logger.NewTracedLoggerFromCore(core))
	index, err := mnt.Open(t.Context())
	require.NoError(t, err)

	// A failed check must leave nothing held: the cleanup lets the write go,
	// closes the writer and the mount, and joins every call, before the pool closes.
	ctx := context.WithoutCancel(t.Context())
	var device *os.File
	var calls []<-chan error
	start := func(call func(context.Context) error) <-chan error {
		done := make(chan error, 1)
		calls = append(calls, done)
		go func() {
			defer close(done)
			done <- call(ctx)
		}()

		return done
	}
	release := sync.OnceFunc(func() { close(backend.release) })
	closeMount := sync.OnceValue(func() <-chan error { return start(mnt.Close) })
	t.Cleanup(func() {
		release()
		_ = device.Close()
		closeMount()
		for _, done := range calls {
			select {
			case <-done:
			case <-time.After(heldCallTimeout):
				assert.Fail(t, "a call on the mount did not return after the release")
			}
		}
	})

	device, err = os.OpenFile(GetDevicePath(index), os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = device.WriteAt(newPattern(header.RootfsBlockSize), 0)
	require.NoError(t, err)
	fd := int(mnt.deviceFile.Fd())

	written := start(mnt.Writeback)
	receive(t, backend.entered, "the held write")
	closed := closeMount()
	require.Eventually(t, func() bool {
		if mnt.deviceMu.TryRLock() {
			mnt.deviceMu.RUnlock()

			return false
		}

		return true
	}, 5*time.Second, time.Millisecond, "Close waits for the descriptor")
	var stat unix.Stat_t
	require.NoError(t, unix.Fstat(fd, &stat))
	require.EqualValues(t, unix.S_IFBLK, stat.Mode&unix.S_IFMT, "the descriptor in use still names the device")
	require.Empty(t, closed)
	require.Eventually(t, func() bool {
		return logs.FilterMessage("NBD device descriptor close stalled").Len() == 1
	}, 6*deviceCloseWarnThreshold, 10*time.Millisecond, "the warning comes while the preflight holds the descriptor")

	late := start(mnt.Writeback)
	release()
	require.ErrorIs(t, receive(t, written, "the result of the preflight"), ErrLostWrite)
	require.NoError(t, device.Close())
	require.ErrorIs(t, receive(t, closed, "the result of Close"), ErrFlushFailed)
	finished := logs.FilterMessage("NBD device descriptor close finished after stalling").All()
	require.Len(t, finished, 1)
	require.Greater(t, finished[0].ContextMap()["duration"], deviceCloseWarnThreshold, "the duration includes the wait")
	require.ErrorIs(t, receive(t, late, "the result of the late preflight"), ErrDeviceNotOpen)
	require.ErrorIs(t, mnt.Flush(t.Context()), ErrDeviceNotOpen)
}

// heldWrite stores a write only once released.
type heldWrite struct {
	block.Device

	release chan struct{}
	calls   atomic.Int32
}

func (h *heldWrite) WriteAt(b []byte, off int64) (int, error) {
	h.calls.Add(1)
	<-h.release

	return h.Device.WriteAt(b, off)
}

// releaseOnCleanup returns the release and also runs it, once, when the test
// ends: called after setupNBDMount, it comes before the close of the mount, which
// waits for the held writes.
func (h *heldWrite) releaseOnCleanup(t *testing.T) func() {
	t.Helper()

	release := sync.OnceFunc(func() { close(h.release) })
	t.Cleanup(release)

	return release
}

func connectionFlags(t *testing.T, connections int) *featureflags.Client {
	t.Helper()

	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.NBDConnectionsPerDevice.Key()).ValueForAll(ldvalue.Int(connections)))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)

	return flags
}

// A write the backend answers late, after the kernel gave up on a connection
// and sent it again on another, is no loss: nothing refuses the disk then or later.
func TestPathDirect_TimeoutThenSuccessIsNoLoss(t *testing.T) {
	t.Parallel()

	backend := &heldWrite{Device: setupOverlay(t, 10<<20), release: make(chan struct{})}
	mnt, devicePath := setupNBDMount(t, connectionFlags(t, 4), backend, WithIOTimeout(time.Second))
	release := backend.releaseOnCleanup(t)
	device, err := os.OpenFile(devicePath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer device.Close()
	pattern := newPattern(header.RootfsBlockSize)
	_, err = device.WriteAt(pattern, 0)
	require.NoError(t, err)

	written := make(chan error, 1)
	go func() { written <- mnt.Writeback(t.Context()) }()
	require.Eventually(t, func() bool { return backend.calls.Load() > 1 }, 10*time.Second, time.Millisecond, "the kernel sends the write again")
	release()
	require.NoError(t, receive(t, written, "the result of the writeback"))

	_, err = device.WriteAt(pattern, header.RootfsBlockSize)
	require.NoError(t, err)
	require.NoError(t, mnt.Writeback(t.Context()))
	got := make([]byte, header.RootfsBlockSize)
	_, err = backend.ReadAt(t.Context(), got, header.RootfsBlockSize)
	require.NoError(t, err)
	require.Equal(t, pattern, got, "the device works on")
}

// Once every connection timed out the kernel fails each write of the device
// itself, also after the backend has stored the one it gave up on. The kernel
// reports that once; the disk is refused for good, as it is dead for good.
func TestPathDirect_DeadDeviceStaysRefused(t *testing.T) {
	t.Parallel()

	backend := &heldWrite{Device: setupOverlay(t, 10<<20), release: make(chan struct{})}
	mnt, devicePath := setupNBDMount(t, connectionFlags(t, 1), backend, WithIOTimeout(time.Second))
	release := backend.releaseOnCleanup(t)
	device, err := os.OpenFile(devicePath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer device.Close()
	pattern := newPattern(header.RootfsBlockSize)
	_, err = device.WriteAt(pattern, 0)
	require.NoError(t, err)

	require.ErrorIs(t, mnt.Writeback(t.Context()), unix.EIO)
	release()
	got := make([]byte, header.RootfsBlockSize)
	require.Eventually(t, func() bool {
		_, err := backend.ReadAt(t.Context(), got, 0)

		return err == nil && bytes.Equal(pattern, got)
	}, 5*time.Second, time.Millisecond, "the backend stores the write late")
	require.Zero(t, mnt.lost.count.Load(), "the backend refused nothing")
	for range 2 {
		require.ErrorIs(t, mnt.Writeback(t.Context()), ErrLostWrite)
	}

	_, err = device.WriteAt(pattern, header.RootfsBlockSize)
	require.NoError(t, err, "the page cache takes it")
	require.ErrorIs(t, device.Sync(), unix.EIO, "and the device does not")
}

// Firecracker syncs its descriptor of the device for every snapshot. A device
// whose connections ended with nothing left to write misses nothing, so that
// sync must not fail for the connections alone.
func TestPathDirect_CleanDeadDeviceSyncs(t *testing.T) {
	t.Parallel()

	overlay := setupOverlay(t, 10<<20)
	mnt, devicePath := setupNBDMount(t, connectionFlags(t, 1), overlay)
	device, err := os.OpenFile(devicePath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer device.Close()
	_, err = device.WriteAt(newPattern(header.RootfsBlockSize), 0)
	require.NoError(t, err)
	require.NoError(t, mnt.Writeback(t.Context()))

	for _, connection := range mnt.socksServer {
		require.NoError(t, connection.Close())
	}
	require.Eventually(t, func() bool {
		mnt.lost.mu.Lock()
		defer mnt.lost.mu.Unlock()

		return mnt.lost.disconnected
	}, 5*time.Second, time.Millisecond)

	require.NoError(t, mnt.Writeback(t.Context()), "the backend holds every write")
	require.NoError(t, device.Sync())
}

// The kernel reports a failed writeback to a descriptor once. The flush asks
// the backend's record, so a guest's fsync fails for as long as a write is lost.
func TestPathDirect_FlushFailsUntilTheLostWriteIsStored(t *testing.T) {
	t.Parallel()

	backend := &refusingOnce{Device: setupOverlay(t, 10<<20)}
	_, devicePath := setupNBDMount(t, connectionFlags(t, 1), backend, WithGuestFlush(true))
	device, err := os.OpenFile(devicePath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer device.Close()
	pattern := newPattern(header.RootfsBlockSize)
	_, err = device.WriteAt(pattern, 0)
	require.NoError(t, err)

	for range 3 {
		require.ErrorIs(t, device.Sync(), unix.EIO)
	}
	_, err = device.WriteAt(pattern, 0)
	require.NoError(t, err)
	require.NoError(t, device.Sync())
}

// refusingOnce refuses the first write.
type refusingOnce struct {
	block.Device

	refused atomic.Bool
}

func (r *refusingOnce) WriteAt(b []byte, off int64) (int, error) {
	if r.refused.CompareAndSwap(false, true) {
		return 0, errBackendWrite
	}

	return r.Device.WriteAt(b, off)
}

// mixedWrites refuses the first write of block 0 and holds those of block 8.
type mixedWrites struct {
	heldWrite

	refused chan struct{}
	once    sync.Once
}

func (m *mixedWrites) WriteAt(b []byte, off int64) (int, error) {
	if off != 0 {
		return m.heldWrite.WriteAt(b, off)
	}
	first := false
	m.once.Do(func() { first = true })
	if first {
		close(m.refused)

		return 0, errBackendWrite
	}

	return m.Device.WriteAt(b, off)
}

// One failed sync can hide a write the kernel gave up on behind one the
// backend refused. Storing the refused one again does not make the disk whole.
func TestPathDirect_RefusalDoesNotExplainADeadDevice(t *testing.T) {
	t.Parallel()

	const heldOffset = 8 * header.RootfsBlockSize
	backend := &mixedWrites{
		heldWrite: heldWrite{Device: setupOverlay(t, 10<<20), release: make(chan struct{})},
		refused:   make(chan struct{}),
	}
	mnt, devicePath := setupNBDMount(t, connectionFlags(t, 1), backend, WithIOTimeout(2*time.Second))
	backend.releaseOnCleanup(t)
	device, err := os.OpenFile(devicePath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer device.Close()
	pattern := newPattern(header.RootfsBlockSize)
	for _, offset := range []int64{0, heldOffset} {
		_, err = device.WriteAt(pattern, offset)
		require.NoError(t, err)
	}

	written := make(chan error, 1)
	go func() { written <- mnt.Writeback(t.Context()) }()
	<-backend.refused
	require.Eventually(t, func() bool {
		if _, err := device.WriteAt(pattern, 0); err != nil {
			return false
		}
		_ = unix.SyncFileRange(int(device.Fd()), 0, header.RootfsBlockSize, unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)

		return mnt.lost.count.Load() == 0
	}, time.Second, time.Millisecond, "the refused block is stored again")
	require.Empty(t, written, "the other write is still held")
	require.ErrorIs(t, <-written, unix.EIO)

	require.Eventually(t, func() bool { return errors.Is(mnt.Writeback(t.Context()), ErrLostWrite) }, 5*time.Second, time.Millisecond)
	require.ErrorIs(t, mnt.Writeback(t.Context()), ErrLostWrite)
}

// Close cancels the requests that are still under way and answers them before
// the backend does. A refusal that arrives only then is still reported.
func TestCloseReportsARefusalAfterCancellation(t *testing.T) {
	t.Parallel()

	backend := &heldRefusal{entered: make(chan struct{}, 1), release: make(chan struct{})}
	mnt := NewDirectPathMount(backend, nil, nil, logger.L())
	ctx, cancel := context.WithCancel(t.Context())
	mnt.cancelfn = cancel
	conn := &replyConn{reqCh: make(chan []byte, 1), replies: make(chan Response, 1)}
	d := NewDispatch(conn, backend, true, logger.L())
	d.lost = &mnt.lost
	mnt.handlersWg.Go(func() {
		defer d.Drain()
		_ = d.Handle(ctx)
	})
	conn.reqCh <- append(nbdRequest(NBDCmdWrite, 1, 0, 4096), make([]byte, 4096)...)
	<-backend.entered

	closed := make(chan error, 1)
	go func() { closed <- mnt.Close(t.Context()) }()
	require.NotZero(t, (<-conn.replies).Error, "the cancelled request is answered first")
	close(conn.reqCh)
	require.Empty(t, closed)
	close(backend.release)
	err := <-closed
	require.ErrorIs(t, err, ErrFlushFailed)
	require.ErrorIs(t, err, ErrLostWrite)
}

// The writable cache of a real device on a real volume that fills up: whatever
// an fsync acknowledged reads back, whatever it refused fails to read, and the
// device is whole again once the volume has room and the writer writes again.
func TestPathDirect_FullCacheVolume(t *testing.T) {
	t.Parallel()

	for _, fs := range []string{"ext4", "xfs"} {
		for name, viaIoctl := range map[string]bool{"netlink": false, "ioctl": true} {
			t.Run(fs+"/"+name, func(t *testing.T) {
				t.Parallel()

				const (
					size  = 128 << 20
					chunk = 1 << 20
				)
				volume := mountTestVolume(t, fs)
				base, err := testutils.NewZeroDevice(size, header.RootfsBlockSize)
				require.NoError(t, err)
				cache, err := block.NewCache(size, header.RootfsBlockSize, filepath.Join(volume, "cow"), false)
				require.NoError(t, err)
				overlay := block.NewOverlay(base, cache)
				t.Cleanup(func() { overlay.Close() })

				var flags *featureflags.Client
				if viaIoctl {
					flags = ioctlTestFlags(t, 1)
				} else {
					flags, err = featureflags.NewClient("", "", "")
					require.NoError(t, err)
				}
				mnt, devicePath := setupNBDMount(t, flags, overlay)
				ballast := fillTestVolume(t, volume, 48<<20)

				device, err := os.OpenFile(devicePath, os.O_RDWR, 0)
				require.NoError(t, err)
				defer device.Close()

				random := rand.New(rand.NewPCG(1, 2))
				data := make([]byte, size)
				for i := range data {
					data[i] = byte(random.Uint32() | 1)
				}
				at := func(i int) []byte { return data[i*chunk : (i+1)*chunk] }
				lost := map[int]bool{}
				for i := range size / chunk {
					_, err := device.WriteAt(at(i), int64(i*chunk))
					require.NoError(t, err, "a buffered write is acknowledged from the page cache")
					lost[i] = device.Sync() != nil
				}
				require.False(t, lost[0], "the volume had room for the first write")
				require.True(t, lost[size/chunk-1], "the volume had no room for the last write")

				require.ErrorIs(t, mnt.Writeback(t.Context()), ErrLostWrite)
				require.ErrorIs(t, mnt.Flush(t.Context()), ErrFlushFailed)

				got := make([]byte, chunk)
				firstLost := 0
				for i := range size / chunk {
					_, err := device.ReadAt(got, int64(i*chunk))
					if !lost[i] {
						require.NoError(t, err, "chunk %d was acknowledged", i)
						require.True(t, bytes.Equal(at(i), got), "chunk %d was acknowledged", i)

						continue
					}
					require.ErrorIs(t, err, unix.EIO, "refused chunk %d must not read as the content before it", i)
					if firstLost == 0 {
						firstLost = i
						t.Logf("the volume refused chunk %d of %d first", i, size/chunk)
					}
				}

				require.NoError(t, os.Remove(ballast))
				for i := firstLost; i < size/chunk; i++ {
					_, err := device.WriteAt(at(i), int64(i*chunk))
					require.NoError(t, err)
				}
				require.NoError(t, device.Sync())
				require.NoError(t, mnt.Flush(t.Context()))
				for i := range size / chunk {
					_, err := device.ReadAt(got, int64(i*chunk))
					require.NoError(t, err)
					require.True(t, bytes.Equal(at(i), got), "chunk %d", i)
				}
			})
		}
	}
}

func mountTestVolume(t *testing.T, fs string) string {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("mounting a volume requires root")
	}
	if _, err := exec.LookPath("mkfs." + fs); err != nil {
		t.Skipf("no mkfs.%s", fs)
	}
	dir := t.TempDir()
	image, volume := filepath.Join(dir, "image"), filepath.Join(dir, "volume")
	require.NoError(t, os.Mkdir(volume, 0o755))
	f, err := os.Create(image)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(400<<20))
	require.NoError(t, f.Close())
	ctx := context.WithoutCancel(t.Context())
	out, err := exec.CommandContext(ctx, "mkfs."+fs, "-q", image).CombinedOutput()
	require.NoError(t, err, "%s", out)
	out, err = exec.CommandContext(ctx, "mount", "-t", fs, "-o", "loop", image, volume).CombinedOutput()
	// The mount loads a filesystem's module, so the kernel's list is only
	// conclusive after it.
	if err != nil && !kernelHasFilesystem(t, fs) {
		t.Skipf("the kernel has no %s: %s", fs, out)
	}
	require.NoError(t, err, "%s", out)
	t.Cleanup(func() {
		out, err := exec.CommandContext(ctx, "umount", volume).CombinedOutput()
		require.NoError(t, err, "%s", out)
	})

	return volume
}

func kernelHasFilesystem(t *testing.T, fs string) bool {
	t.Helper()
	list, err := os.ReadFile("/proc/filesystems")
	require.NoError(t, err)

	return slices.Contains(strings.Fields(string(list)), fs)
}

// fillTestVolume allocates all but room bytes of the volume to one file.
func fillTestVolume(t *testing.T, volume string, room int64) string {
	t.Helper()
	var st unix.Statfs_t
	require.NoError(t, unix.Statfs(volume, &st))
	path := filepath.Join(volume, "ballast")
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, int64(st.Bavail)*st.Bsize-room))

	return path
}
