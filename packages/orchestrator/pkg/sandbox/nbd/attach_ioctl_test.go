//go:build linux

package nbd

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Merovius/nbd/nbdnl"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const ioctlTestDeviceSize = 8 << 20

func ioctlTestFlags(t *testing.T, connections int) *featureflags.Client {
	t.Helper()
	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.NBDAttachViaIoctlFlag.Key()).VariationForAll(true))
	td.Update(td.Flag(featureflags.NBDConnectionsPerDevice.Key()).ValueForAll(ldvalue.Int(connections)))
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	return ff
}

func ioctlTestBackend(t *testing.T) block.Device {
	t.Helper()
	zero, err := testutils.NewZeroDevice(ioctlTestDeviceSize, 4096)
	require.NoError(t, err)
	cache, err := block.NewCache(ioctlTestDeviceSize, 4096, os.TempDir()+"/nbd-ioctl-"+uuid.NewString(), false)
	require.NoError(t, err)
	overlay := block.NewOverlay(zero, cache)
	t.Cleanup(func() { _ = overlay.Close() })

	return overlay
}

// openIoctlMount attaches a mount through the ioctl interface, its kernel
// steps adjusted first; closed reports whether the caller closed it already.
func openIoctlMount(t *testing.T, ff *featureflags.Client, adjust ...func(*deviceOps)) (*DirectPathMount, uint32, *bool) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool := newPartitionedPool(t)
	mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ff, logger.L())
	for _, f := range adjust {
		f(mnt.ops)
	}

	return openIoctlMountOn(t, mnt)
}

func openIoctlMountOn(t *testing.T, mnt *DirectPathMount) (*DirectPathMount, uint32, *bool) {
	t.Helper()
	idx, err := mnt.Open(t.Context())
	require.NoError(t, err)
	closed := new(bool)
	t.Cleanup(func() {
		if *closed {
			return
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
		defer cancel()
		assert.NoError(t, mnt.Close(ctx))
	})

	return mnt, idx, closed
}

// afterConfigure runs hook on the session thread once the session has claimed
// and configured its device, before the attach learns of it.
func afterConfigure(ops *deviceOps, hook func(index uint32)) {
	configure := ops.configure
	ops.configure = func(fd uintptr, cfg ioctlAttachConfig, sockFds []int) (bool, error) {
		claimed, err := configure(fd, cfg, sockFds)
		if err == nil {
			hook(cfg.index)
		}

		return claimed, err
	}
}

// beforeConfigure runs hook on the session thread once it has opened the
// device, before the first NBD_SET_SOCK.
func beforeConfigure(ops *deviceOps, hook func(index uint32)) {
	open := ops.openForSession
	ops.openForSession = func(index uint32) (*os.File, error) {
		f, err := open(index)
		if err == nil {
			hook(index)
		}

		return f, err
	}
}

// afterAttach runs hook once Open's attach holds the device, on either
// interface: after the netlink connect, or once an ioctl session's device
// reads as started.
func afterAttach(ops *deviceOps, hook func(index uint32)) {
	connect := ops.netlinkConnect
	ops.netlinkConnect = func(index uint32, socks []*os.File, size uint64, serverFlags nbdnl.ServerFlags, opts ...nbdnl.ConnectOption) (uint32, error) {
		idx, err := connect(index, socks, size, serverFlags, opts...)
		if err == nil {
			hook(idx)
		}

		return idx, err
	}
	started := ops.deviceStarted
	ops.deviceStarted = func(index uint32) bool {
		if !started(index) {
			return false
		}
		hook(index)

		return true
	}
}

// recordSessionThread stores the session thread's id in tid once the thread
// has configured its device; it is the thread that parks in NBD_DO_IT.
func recordSessionThread(tid *int) func(*deviceOps) {
	return func(ops *deviceOps) {
		afterConfigure(ops, func(uint32) { *tid = unix.Gettid() })
	}
}

// singleSlotPool is a pool with one known free device buffered and no feeder,
// so a test can say which device an Open takes and whether its slot came back.
// The slot channel is closed behind that device: an Open that retries fails
// at once in GetDevice instead of waiting there until the go test timeout.
func singleSlotPool(t *testing.T) (*DevicePool, DeviceSlot) {
	t.Helper()
	pool := poolInWindow(t)
	slot, err := pool.getFreeDeviceSlot()
	require.NoError(t, err)
	pool.slots <- *slot
	close(pool.slots)

	return pool, *slot
}

func slotHeld(pool *DevicePool, slot DeviceSlot) bool {
	pool.mu.Lock()
	defer pool.mu.Unlock()

	return pool.usedSlots.Test(uint(slot))
}

func writeReadDevice(t *testing.T, idx uint32, seed byte) {
	t.Helper()
	f, err := os.OpenFile(GetDevicePath(idx), os.O_RDWR|unix.O_DIRECT, 0)
	require.NoError(t, err)
	defer f.Close()
	buf := make([]byte, 64*1024)
	for i := range buf {
		buf[i] = seed + byte(i%7)
	}
	_, err = f.WriteAt(buf, 1<<20)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	got := make([]byte, len(buf))
	_, err = f.ReadAt(got, 1<<20)
	require.NoError(t, err)
	require.Equal(t, buf, got)
}

func TestIoctlAttachServesIO(t *testing.T) {
	t.Parallel()
	mnt, idx, closed := openIoctlMount(t, ioctlTestFlags(t, 1))
	require.NotNil(t, mnt.ioctlSession, "the flag selects the ioctl interface")
	require.True(t, ioctlDeviceStarted(idx))
	writeReadDevice(t, idx, 1)
	got := make([]byte, 4096)
	_, err := mnt.Backend.ReadAt(t.Context(), got, 1<<20)
	require.NoError(t, err)
	require.Equal(t, byte(1), got[0])

	*closed = true
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, mnt.Close(ctx))
	require.False(t, ioctlDeviceConnected(idx), "the device reads as free after Close")
	select {
	case <-mnt.ioctlSession.done:
	default:
		require.Fail(t, "the NBD_DO_IT thread did not return")
	}
	require.True(t, mnt.ioctlSession.disconnectRequested.Load(), "a Close is an end this process asked for, not one the kernel chose")
}

// An attach whose caller goes away while the device is being configured ends
// its session at once and leaves the device free, instead of parking a thread
// nobody owns or waiting out the disconnect bound.
func TestIoctlAttachAbandonedAfterConfigureEndsTheSession(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool := poolInWindow(t)
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	t.Cleanup(func() { client.Close(); server.Close() })

	var elapsed time.Duration
	var idx DeviceSlot
	for {
		idx = freeSlotInWindow(t, pool)
		ctx, cancel := context.WithCancel(t.Context())
		// The hook cancels on a device this attach has claimed; a lost race
		// never reaches it and is retried with the next free slot.
		ops := linuxDeviceOps()
		afterConfigure(ops, func(uint32) { cancel() })
		cfg := ioctlAttachConfig{
			index: idx, socks: []*os.File{client}, size: ioctlTestDeviceSize, blockSize: 4096,
			timeout: time.Minute, flags: uint64(nbdnl.FlagHasFlags), maxDevices: pool.MaxDevices(),
			ops: ops,
		}
		start := time.Now()
		_, err = attachIoctl(ctx, cfg, logger.L())
		elapsed = time.Since(start)
		cancel()
		if errors.Is(err, errIoctlDeviceTaken) {
			continue
		}
		require.ErrorIs(t, err, context.Canceled)

		break
	}
	require.Less(t, elapsed, 5*time.Second, "the abandoned caller is answered without waiting out the disconnect bound")
	// The caller closes its sockets on the way out, which ends a session
	// that finished configuring after the caller left.
	require.NoError(t, server.Close())
	awaitDeviceReleased(t, heldDevice(t, err))
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(idx) }, 5*time.Second, 10*time.Millisecond, "the abandoned device is free")
	require.NoError(t, pool.ReleaseDevice(t.Context(), idx, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// A caller that leaves before the first NBD_SET_SOCK and closes its socket
// files, as Open does, does not hand the kernel a reused descriptor: the
// session owns duplicates. A fresh socket pair takes the closed numbers, and
// the session must end on its own sockets' closed peers rather than live on
// the new pair.
func TestIoctlAttachCancelledBeforeTheClaimUsesItsOwnSockets(t *testing.T) { //nolint:paralleltest // relies on descriptor numbers being reused, which parallel tests' opens would defeat
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	entered := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-entered
		cancel()
	}()
	ops := linuxDeviceOps()
	beforeConfigure(ops, func(uint32) {
		close(entered)
		<-release
	})
	sess, err := attachIoctl(ctx, ioctlAttachConfig{
		index: slot, socks: []*os.File{client}, size: ioctlTestDeviceSize, blockSize: 4096, timeout: time.Minute, maxDevices: pool.MaxDevices(),
		ops: ops,
	}, logger.L())
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, sess)
	deviceReleased := heldDevice(t, err)

	// The caller's way out: its files close, and new ones take their numbers.
	require.NoError(t, client.Close())
	require.NoError(t, server.Close())
	fresh, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	t.Cleanup(func() { unix.Close(fresh[0]); unix.Close(fresh[1]) })
	require.Equal(t, socks[0], fresh[0], "the test needs the closed descriptor number reused")

	releaseOnce()
	awaitDeviceReleased(t, deviceReleased)
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond, "the session must end on its own sockets, not live on the fresh pair")
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// heldDevice returns the channel that closes once the session a failed attach
// left behind lets go of its device; the attach must report such a session.
func heldDevice(t *testing.T, err error) <-chan struct{} {
	t.Helper()
	var held *ioctlSessionHeldError
	require.ErrorAs(t, err, &held, "the attach must report the session it left on the device")

	return held.deviceReleased
}

// awaitDeviceReleased waits for a session an attach left behind to let go of
// its device, so a test releases the device only once it is really free:
// sysfs reads a session that has not entered NBD_DO_IT yet as free.
func awaitDeviceReleased(t *testing.T, deviceReleased <-chan struct{}) {
	t.Helper()
	select {
	case <-deviceReleased:
	case <-time.After(disconnectTimeout):
		require.Fail(t, "the session the attach left behind never let go of its device")
	}
}

// poolInWindow builds a one-slot pool confined to its own device window and
// closes it on cleanup. Unlike singleSlotPool it pushes no slot: its callers
// claim a fresh in-window device per attempt through freeSlotInWindow.
func poolInWindow(t *testing.T) *DevicePool {
	t.Helper()
	pool, err := NewDevicePool(1)
	require.NoError(t, err)
	releasePadding := claimSlotWindow(t, pool)
	t.Cleanup(func() {
		releasePadding()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
		defer cancel()
		assert.NoError(t, pool.Close(ctx))
	})

	return pool
}

// freeSlotInWindow hands out a free device from the pool's window and marks it
// used, so successive calls give distinct devices: an attach that loses the
// race for one (a parallel test or the smoke-test binary grabs it between the
// sysfs check and NBD_SET_SOCK) retries on the next rather than failing, as
// production Open does with a feeder.
func freeSlotInWindow(t *testing.T, pool *DevicePool) DeviceSlot {
	t.Helper()
	slot, err := pool.getFreeDeviceSlot()
	require.NoError(t, err)
	pool.mu.Lock()
	pool.usedSlots.Set(uint(*slot))
	pool.mu.Unlock()

	return *slot
}

// A caller that goes away while the configuration is still blocked gets its
// answer at once; the session is ended once the configuration finishes. The
// blocking hook runs only on a claimed device, so a lost device race is
// retried with the next free slot rather than mistaken for the cancellation.
func TestIoctlAttachCancelledWhileConfigurationBlocksReturns(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool := poolInWindow(t)
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	t.Cleanup(func() { client.Close(); server.Close() })
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)

	var elapsed time.Duration
	var slot DeviceSlot
	var deviceReleased <-chan struct{}
	for {
		slot = freeSlotInWindow(t, pool)
		ctx, cancel := context.WithCancel(t.Context())
		entered := make(chan struct{})
		cancelled := make(chan struct{})
		go func() {
			defer close(cancelled)
			select {
			case <-entered:
				cancel()
			case <-ctx.Done():
			}
		}()
		// The hook stands in for a device open or ioctl blocked on the
		// device's lock; it runs only once this attach has claimed the device.
		ops := linuxDeviceOps()
		afterConfigure(ops, func(uint32) {
			close(entered)
			<-release
		})
		start := time.Now()
		sess, err := attachIoctl(ctx, ioctlAttachConfig{
			index: slot, socks: []*os.File{client}, size: ioctlTestDeviceSize, blockSize: 4096, timeout: time.Minute, maxDevices: pool.MaxDevices(),
			ops: ops,
		}, logger.L())
		elapsed = time.Since(start)
		cancel()
		<-cancelled
		if errors.Is(err, errIoctlDeviceTaken) {
			continue
		}
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, sess)
		deviceReleased = heldDevice(t, err)

		break
	}
	require.Less(t, elapsed, 3*time.Second, "the attach must answer the cancelled caller while the configuration still blocks")

	releaseOnce()
	// The caller closes its sockets on the way out; that is what ends the
	// session the kernel still holds.
	require.NoError(t, server.Close())
	awaitDeviceReleased(t, deviceReleased)
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond, "the session must be ended once its configuration finishes")
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// Open with a caller that goes away while the device is being configured
// reports no device, and keeps the slot claimed until the session it left
// lets go of the device: sysfs reads the device as free while the session
// still configures it, so a slot given back earlier could reach another
// attach.
func TestIoctlOpenCancelledDuringConfigureKeepsTheSlotUntilTheSessionEnds(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	// A pool whose feeder stops inside the attach: afterwards the only slots
	// taken in its window are the one buffered and the one under test.
	pool := poolInWindow(t)
	// The feeder claims a slot before it looks at stop, so it is stopped and
	// joined inside the hook, before the unwind releases the slot under test.
	stopAndJoinFeeder := feedSlots(t, pool)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 1), logger.L())
	configured := DeviceSlot(math.MaxUint32)
	afterConfigure(mnt.ops, func(deviceIndex uint32) {
		configured = deviceIndex
		stopAndJoinFeeder()
		cancel()
		<-release
	})
	idx, err := mnt.Open(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, uint32(math.MaxUint32), idx, "Open must keep reporting that it owns no device")
	require.NotEqual(t, DeviceSlot(math.MaxUint32), configured, "no configured device was observed, so nothing was tested")
	require.True(t, slotHeld(pool, configured), "slot %d must stay claimed while the session Open left still configures its device", configured)

	// The session ends on the sockets Open closed on its way out.
	releaseOnce()
	require.Eventually(t, func() bool { return !slotHeld(pool, configured) }, 10*time.Second, 10*time.Millisecond, "slot %d was never given back once the session ended", configured)
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(configured) }, 5*time.Second, 10*time.Millisecond, "nbd%d is still connected after a cancelled Open", configured)
	assert.NoError(t, mnt.Close(t.Context()), "closing after a failed Open stays harmless")
}

// A device another session holds refuses a second attach with EBUSY and
// keeps serving: the losing side changes nothing on a device it did not claim.
func TestIoctlAttachLosingTheDeviceLeavesItsOwnerAlone(t *testing.T) {
	t.Parallel()
	mnt, idx, _ := openIoctlMount(t, ioctlTestFlags(t, 1))
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	t.Cleanup(func() { client.Close(); server.Close() })

	_, err = attachIoctl(t.Context(), ioctlAttachConfig{
		index: idx, socks: []*os.File{client}, size: 2 * ioctlTestDeviceSize, blockSize: 4096,
		timeout: time.Minute, flags: uint64(nbdnl.FlagHasFlags), maxDevices: mnt.devicePool.MaxDevices(),
	}, logger.L())
	require.ErrorIs(t, err, unix.EBUSY)
	require.ErrorIs(t, err, errIoctlDeviceTaken, "a lost race is retryable")
	select {
	case <-mnt.ioctlSession.done:
		require.Failf(t, "the owner's session ended", "exit error: %v", mnt.ioctlSession.exitErr)
	default:
	}
	require.Equal(t, strconv.Itoa(ioctlTestDeviceSize/512), sysfsAttr(t, idx, "size"), "the owner's geometry is untouched")
	writeReadDevice(t, idx, 4)
}

// A device a netlink attach holds refuses the ioctl claim with EINVAL rather
// than EBUSY. Open treats it as a lost race, gives the slot up and takes the
// next device, which is what the netlink attach does on EBUSY, and the
// netlink owner keeps serving. One pool and one slot window serve both.
func TestIoctlOpenRetriesPastANetlinkOwnedDevice(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool := poolInWindow(t)
	netlinkFlags, err := featureflags.NewClient("", "", "")
	require.NoError(t, err)
	owner := NewDirectPathMount(ioctlTestBackend(t), pool, netlinkFlags, logger.L())
	// A failed netlink connect retries on a fresh slot. The ioctl Open below
	// still needs the pool when this feeder runs dry.
	stopOwnerFeeder := feedSlotsKeepOpen(t, pool)
	ownerCtx, ownerCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer ownerCancel()
	ownerIdx, err := owner.Open(ownerCtx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, owner.Close(context.WithoutCancel(t.Context()))) })
	stopOwnerFeeder()
	require.Nil(t, owner.ioctlSession, "the owner attached through netlink")
	// The slot the owner's feeder left buffered goes back unused, so the
	// owner's device can be offered first below.
	select {
	case spare := <-pool.slots:
		pool.mu.Lock()
		pool.usedSlots.Clear(uint(spare))
		pool.mu.Unlock()
	default:
	}

	// The owner's device is offered again, ahead of what the feeder finds.
	pool.slots <- ownerIdx
	stopFeeder := feedSlots(t, pool)

	mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 1), logger.L())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	idx, err := mnt.Open(ctx)
	require.NoError(t, err, "the lost race must not fail the attach")
	t.Cleanup(func() { assert.NoError(t, mnt.Close(context.WithoutCancel(t.Context()))) })
	stopFeeder()
	require.NotEqual(t, ownerIdx, idx, "the attach moved to a spare device")
	require.NotNil(t, mnt.ioctlSession)
	require.False(t, slotHeld(pool, ownerIdx), "a lost race must not keep the slot out of the pool")
	// The owner still holds the device through this pool; its release
	// clears the bit again, and nothing offers the device meanwhile.
	pool.mu.Lock()
	pool.usedSlots.Set(uint(ownerIdx))
	pool.mu.Unlock()
	writeReadDevice(t, idx, 5)
	writeReadDevice(t, ownerIdx, 6)
}

func sysfsAttr(t *testing.T, idx uint32, attr string) string {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("%s/nbd%d/%s", sysBlockDir, idx, attr))
	require.NoError(t, err)

	return strings.TrimSpace(string(b))
}

func TestIoctlAttachRejectsInvalidGeometry(t *testing.T) {
	t.Parallel()
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client := os.NewFile(uintptr(socks[0]), "client")
	t.Cleanup(func() { client.Close(); unix.Close(socks[1]) })
	_, err = attachIoctl(t.Context(), ioctlAttachConfig{index: 0, socks: []*os.File{client}, size: 4097, blockSize: 4096, maxDevices: 16}, logger.L())
	require.ErrorIs(t, err, errIoctlInvalidGeometry)
	_, err = attachIoctl(t.Context(), ioctlAttachConfig{index: 0, size: 4096, blockSize: 4096, maxDevices: 16}, logger.L())
	require.ErrorIs(t, err, errIoctlInvalidConfig, "no sockets")
	_, err = attachIoctl(t.Context(), ioctlAttachConfig{index: 0, socks: []*os.File{client}, size: 0, blockSize: 4096, maxDevices: 16}, logger.L())
	require.ErrorIs(t, err, errIoctlInvalidConfig, "zero size")
}

// Every SET_SOCK must come from the thread that enters NBD_DO_IT; two
// connections pin that the session runs them on one thread.
func TestIoctlAttachMultipleConnections(t *testing.T) {
	t.Parallel()
	mnt, idx, _ := openIoctlMount(t, ioctlTestFlags(t, 2))
	require.Len(t, mnt.socksClient, 2)
	writeReadDevice(t, idx, 2)
}

// The parked thread is signalled the way the runtime and the process do it:
// SIGURG by tgkill and SIGCHLD process-wide. With the mask the device keeps
// serving; without it the driver ends the session on the first signal.
func TestIoctlSessionSurvivesSignals(t *testing.T) {
	t.Parallel()
	t.Run("masked", func(t *testing.T) {
		t.Parallel()
		var tid int
		mnt, idx, _ := openIoctlMount(t, ioctlTestFlags(t, 1), recordSessionThread(&tid))
		require.NotZero(t, tid)
		for range 200 {
			require.NoError(t, unix.Tgkill(os.Getpid(), tid, unix.SIGURG))
			require.NoError(t, unix.Tgkill(os.Getpid(), tid, unix.SIGCHLD))
		}
		time.Sleep(50 * time.Millisecond)
		select {
		case <-mnt.ioctlSession.done:
			require.Failf(t, "the session ended under signals", "exit error: %v", mnt.ioctlSession.exitErr)
		default:
		}
		writeReadDevice(t, idx, 3)
	})
	t.Run("unmasked control", func(t *testing.T) {
		t.Parallel()
		if os.Geteuid() != 0 {
			t.Skip("kernel NBD requires root")
		}
		core, logs := observer.New(zap.ErrorLevel)
		mnt := NewDirectPathMount(ioctlTestBackend(t), newPartitionedPool(t), ioctlTestFlags(t, 1), logger.NewTracedLoggerFromCore(core))
		var tid int
		recordSessionThread(&tid)(mnt.ops)
		mnt.ops.blockSignals = func() (func() error, error) { return func() error { return nil }, nil }
		_, err := mnt.Open(t.Context())
		if err != nil {
			// Runtime signals can end this unmasked session before Open returns.
			require.ErrorIs(t, err, errIoctlSessionEnded)
			awaitDeviceReleased(t, heldDevice(t, err))
			entries := logs.FilterMessage("the kernel ended an NBD_DO_IT session nobody disconnected").All()
			require.Len(t, entries, 1)
			require.Equal(t, unix.EBUSY.Error(), entries[0].ContextMap()["error"])

			return
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
			defer cancel()
			assert.NoError(t, mnt.Close(ctx))
		})
		require.NoError(t, unix.Tgkill(os.Getpid(), tid, unix.SIGURG))
		select {
		case <-mnt.ioctlSession.done:
			require.ErrorIs(t, mnt.ioctlSession.exitErr, unix.EBUSY, "the restarted NBD_DO_IT finds the pid set")
		case <-time.After(5 * time.Second):
			require.Fail(t, "an unmasked thread should lose its session to one signal")
		}
	})
}

// A backend that dies ends the session from the kernel's side; Close still
// tears the mount down, frees the device and gives the slot back.
func TestIoctlSessionEndsWhenTheServerCloses(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	mnt, idx, closed := openIoctlMountOn(t, NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 1), logger.L()))
	require.Equal(t, slot, idx)
	for _, s := range mnt.socksServer {
		require.NoError(t, s.Close())
	}
	select {
	case <-mnt.ioctlSession.done:
	case <-time.After(10 * time.Second):
		require.Fail(t, "NBD_DO_IT did not return after the server side closed")
	}
	require.True(t, mnt.ioctlSession.endedByKernel.Load())

	*closed = true
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	err := mnt.Close(ctx)
	// The flush fails on a dead device; the device and its slot must still be released.
	if err != nil {
		require.NotContains(t, err.Error(), "releasing", "close after server death: %v", err)
	}
	require.False(t, ioctlDeviceConnected(idx))
	require.False(t, slotHeld(pool, slot), "the slot of the dead device goes back to the pool")
}

func TestIoctlAttachRejectsDeadconnTimeout(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 1), logger.L(), WithDeadconnTimeout(time.Second))
	start := time.Now()
	_, err := mnt.Open(t.Context())
	require.ErrorIs(t, err, errIoctlDeadconnTimeout)
	require.Less(t, time.Since(start), 5*time.Second, "a refused configuration is final, not retried")
	require.Eventually(t, func() bool { return !slotHeld(pool, slot) }, 5*time.Second, 10*time.Millisecond,
		"the slot the refused attach took goes back to the pool")
	require.False(t, ioctlDeviceConnected(slot))
}

// attachedSession is a session on a known device with a socket pair nobody
// serves; closing server ends it from the kernel's side.
func attachedSession(t *testing.T, cfg ioctlAttachConfig) (*ioctlSession, *os.File) {
	t.Helper()
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	t.Cleanup(func() { client.Close(); server.Close() })
	cfg.socks = []*os.File{client}
	if cfg.size == 0 {
		cfg.size, cfg.blockSize = ioctlTestDeviceSize, 4096
	}
	if cfg.timeout == 0 {
		cfg.timeout = time.Minute
	}
	cfg.flags = uint64(nbdnl.FlagHasFlags)
	sess, err := attachIoctl(t.Context(), cfg, logger.L())
	require.NoError(t, err)

	return sess, server
}

// A disconnect request the driver never answers does not hold the caller past
// its bound: the socket shutdown ends the session anyway.
func TestIoctlDisconnectBoundHoldsWhenTheRequestHangs(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	ops := linuxDeviceOps()
	ops.requestDisconnect = func(int) error {
		<-release

		return nil
	}
	sess, _ := attachedSession(t, ioctlAttachConfig{index: slot, maxDevices: pool.MaxDevices(), ops: ops})
	start := time.Now()
	err := sess.disconnect(t.Context(), 3*time.Second)
	require.Less(t, time.Since(start), 10*time.Second, "disconnect must return within its bound")
	// The hung request keeps its duplicate descriptor, so the device reads as
	// connected until it answers; the bound reports that rather than waiting.
	require.Error(t, err)
	select {
	case <-sess.done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "the socket shutdown must end NBD_DO_IT although the request never answered")
	}
	release <- struct{}{}
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// A descriptor close that stalls in the kernel does not block a disconnect
// caller on the session's lock; the caller gets its bound.
func TestIoctlDisconnectBoundHoldsWhenTheDescriptorCloseHangs(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	ops := linuxDeviceOps()
	ops.closeCtl = func(fd int) error {
		close(entered)
		<-release

		return unix.Close(fd)
	}
	sess, server := attachedSession(t, ioctlAttachConfig{index: slot, maxDevices: pool.MaxDevices(), ops: ops})
	require.NoError(t, server.Close())
	<-entered
	start := time.Now()
	err := sess.disconnect(t.Context(), 2*time.Second)
	require.Less(t, time.Since(start), 10*time.Second, "disconnect must return within its bound")
	require.Error(t, err, "the session cannot finish while its close hangs")
	release <- struct{}{}
	<-sess.done
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// closeWithHungSession opens a mount through the ioctl interface, with before
// setting the hooks that hold part of its teardown and after running on the
// attached mount, closes it under a two-second disconnect bound and asserts
// that Close returned with the slot still claimed.
func closeWithHungSession(t *testing.T, pool *DevicePool, slot DeviceSlot, before, after func(mnt *DirectPathMount)) *DirectPathMount {
	t.Helper()
	mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 1), logger.L())
	if before != nil {
		before(mnt)
	}
	mnt.disconnectTimeout = 2 * time.Second
	idx, err := mnt.Open(t.Context())
	require.NoError(t, err)
	require.Equal(t, slot, idx)
	if after != nil {
		after(mnt)
	}

	start := time.Now()
	err = mnt.Close(t.Context())
	require.Less(t, time.Since(start), 15*time.Second, "Close must return while the session's teardown hangs")
	require.ErrorContains(t, err, "slot release deferred")
	require.True(t, slotHeld(pool, slot), "a slot whose device is still in use must stay claimed")

	return mnt
}

// holdDeviceDescriptor takes a private duplicate of the session's device
// descriptor and counts it, as a disconnect request does, and returns its
// close. The device reads as in use until that duplicate is closed, whatever
// the session itself does.
func holdDeviceDescriptor(t *testing.T, sess *ioctlSession) func() {
	t.Helper()
	sess.ctlMu.Lock()
	defer sess.ctlMu.Unlock()
	require.GreaterOrEqual(t, sess.ctl, 0, "the session must still hold its descriptor")
	fd, err := unix.FcntlInt(uintptr(sess.ctl), unix.F_DUPFD_CLOEXEC, 0)
	require.NoError(t, err)
	sess.requests.Add(1)
	release := sync.OnceFunc(func() {
		_ = unix.Close(fd)
		sess.requests.Done()
	})
	t.Cleanup(release)

	return release
}

// A Close whose ioctl disconnect runs out of time returns instead of waiting
// on the slot: the device reads as in use until the session's hung close
// finishes, and the slot comes back once it does.
func TestCloseReturnsWhileTheSessionCloseHangs(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	mnt := closeWithHungSession(t, pool, slot, func(mnt *DirectPathMount) {
		mnt.ops.closeCtl = func(fd int) error {
			<-release

			return unix.Close(fd)
		}
	}, nil)
	select {
	case <-mnt.ioctlSession.done:
		require.Fail(t, "the held close must keep the session's cleanup from finishing")
	default:
	}

	releaseOnce()
	require.Eventually(t, func() bool { return !slotHeld(pool, slot) }, 10*time.Second, 10*time.Millisecond, "slot %d was never released", slot)
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond)
}

// A disconnect request that hangs keeps its private duplicate of the device
// open after the session's own cleanup has finished, so the device still
// reads as in use once done is closed; Close returns all the same. The
// duplicate is taken here, as the request takes it, so the scenario does not
// depend on the request reaching the descriptor before the cleanup does.
func TestCloseReturnsWhileADisconnectDuplicateIsHeld(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	var release func()
	mnt := closeWithHungSession(t, pool, slot, nil, func(mnt *DirectPathMount) {
		release = holdDeviceDescriptor(t, mnt.ioctlSession)
	})
	select {
	case <-mnt.ioctlSession.done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "the socket shutdown must end the session although a duplicate is held")
	}
	require.True(t, ioctlDeviceConnected(slot), "the held duplicate must keep the device in use")

	release()
	require.Eventually(t, func() bool { return !slotHeld(pool, slot) }, 10*time.Second, 10*time.Millisecond, "slot %d was never released", slot)
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond)
}

// A session whose NBD_DO_IT returned before the device read as started is
// reported as ended at once, without waiting for its cleanup or the start
// deadline.
func TestIoctlAttachReportsAnExitBeforeTheDeviceStarts(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	t.Cleanup(func() { client.Close(); server.Close() })
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	ops := linuxDeviceOps()
	ops.deviceStarted = func(uint32) bool { return false }
	afterConfigure(ops, func(uint32) { _ = server.Close() })
	ops.closeCtl = func(fd int) error {
		<-release

		return unix.Close(fd)
	}
	start := time.Now()
	sess, err := attachIoctl(t.Context(), ioctlAttachConfig{
		index: slot, socks: []*os.File{client}, size: ioctlTestDeviceSize, blockSize: 4096, timeout: time.Minute, maxDevices: pool.MaxDevices(),
		ops: ops,
	}, logger.L())
	require.ErrorIs(t, err, errIoctlSessionEnded)
	require.Nil(t, sess)
	require.Less(t, time.Since(start), 5*time.Second, "the exit must be reported before the start deadline")

	releaseOnce()
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// An attach whose device does not start in time ends its session and reports
// it as still holding the device, as a cancelled attach does: sysfs reads a
// device whose session never started as free, so Open must wait for the
// session rather than release the slot on that reading.
func TestIoctlAttachStartTimeoutReportsTheSessionItEnds(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	t.Cleanup(func() { client.Close(); server.Close() })
	ops := linuxDeviceOps()
	ops.deviceStarted = func(uint32) bool { return false }
	sess, err := attachIoctl(t.Context(), ioctlAttachConfig{
		index: slot, socks: []*os.File{client}, size: ioctlTestDeviceSize, blockSize: 4096, timeout: time.Minute, maxDevices: pool.MaxDevices(),
		ops: ops,
	}, logger.L())
	require.ErrorIs(t, err, errIoctlStartTimeout)
	require.Nil(t, sess)

	awaitDeviceReleased(t, heldDevice(t, err))
	require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// A device that does not start in time is not final for Open: it waits for
// that session as it does for an abandoned one and attaches again, while a
// cancelled caller or a session that ended early is final.
func TestIoctlOpenRetriesAfterAStartTimeout(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool := poolInWindow(t)
	stopFeeder := feedSlots(t, pool)
	mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 1), logger.L())
	// Only the first configured attach stalls; the retry may land on the same
	// device once its session has let go.
	var attaches atomic.Int32
	configure := mnt.ops.configure
	mnt.ops.configure = func(fd uintptr, cfg ioctlAttachConfig, sockFds []int) (bool, error) {
		claimed, err := configure(fd, cfg, sockFds)
		if err == nil {
			attaches.Add(1)
		}

		return claimed, err
	}
	started := mnt.ops.deviceStarted
	mnt.ops.deviceStarted = func(index uint32) bool { return attaches.Load() > 1 && started(index) }

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	idx, err := mnt.Open(ctx)
	require.NoError(t, err, "a device that does not start in time must be retried")
	t.Cleanup(func() { assert.NoError(t, mnt.Close(context.WithoutCancel(t.Context()))) })
	stopFeeder()
	require.Equal(t, int32(2), attaches.Load(), "Open attaches once more after the start timeout")
	writeReadDevice(t, idx, 7)
}

// A session the kernel ends is classified when NBD_DO_IT returns, so a Close
// that arrives while its cleanup is still running cannot relabel it.
func TestIoctlKernelEndedSessionIsClassifiedBeforeCleanup(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	ops := linuxDeviceOps()
	ops.closeCtl = func(fd int) error {
		close(entered)
		<-release

		return unix.Close(fd)
	}
	sess, server := attachedSession(t, ioctlAttachConfig{index: slot, maxDevices: pool.MaxDevices(), ops: ops})
	require.NoError(t, server.Close())
	<-entered
	sess.expectEnd()
	close(release)
	<-sess.done
	require.True(t, sess.endedByKernel.Load(), "the late Close must not hide a session the kernel ended")
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot, WithInfiniteRetry(), WithTimeout(10*time.Second)))
}

// A caller that goes away while the connected device is being opened still
// gets no device, on either interface: the open can wait on the device. The
// pool is fed from its window until the device is attached: a netlink attach
// loses its device to any transient opener (udev probes the window's devices)
// and retries with the next slot, which a single pushed slot could not serve.
func TestOpenCancelledDuringDeviceOpenReturnsNoDevice(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		flags func(t *testing.T) *featureflags.Client
	}{
		{"netlink", func(t *testing.T) *featureflags.Client {
			t.Helper()
			ff, err := featureflags.NewClient("", "", "")
			require.NoError(t, err)

			return ff
		}},
		{"ioctl", func(t *testing.T) *featureflags.Client {
			t.Helper()

			return ioctlTestFlags(t, 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if os.Geteuid() != 0 {
				t.Skip("kernel NBD requires root")
			}
			pool := poolInWindow(t)
			stopAndJoinFeeder := feedSlots(t, pool)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			mnt := NewDirectPathMount(ioctlTestBackend(t), pool, tc.flags(t), logger.L())
			// The device is this mount's from here on, so the feeder stops
			// before the unwind under test releases the slot.
			attached := DeviceSlot(math.MaxUint32)
			afterAttach(mnt.ops, func(deviceIndex uint32) {
				attached = deviceIndex
				stopAndJoinFeeder()
			})
			mnt.ops.openConnected = func(path string) (*os.File, error) {
				cancel()

				return os.Open(path)
			}
			idx, err := mnt.Open(ctx)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, uint32(math.MaxUint32), idx, "Open must keep reporting that it owns no device")
			require.NotEqual(t, DeviceSlot(math.MaxUint32), attached, "no attach was observed, so nothing was tested")
			require.Eventually(t, func() bool { return !slotHeld(pool, attached) }, 10*time.Second, 10*time.Millisecond, "slot %d was never released", attached)
			connected, err := isDeviceConnectedIn(sysBlockDir, attached)
			require.NoError(t, err)
			require.False(t, connected)
			assert.NoError(t, mnt.Close(t.Context()), "closing after a failed Open stays harmless")
		})
	}
}

// A session the kernel ends while the connected device is being opened is
// not handed back, whether its cleanup has finished or is still held.
func TestIoctlOpenRefusesASessionEndedDuringTheDeviceOpen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		holdCleanup bool
	}{
		{name: "cleanup completed"},
		{name: "cleanup held", holdCleanup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if os.Geteuid() != 0 {
				t.Skip("kernel NBD requires root")
			}
			pool, slot := singleSlotPool(t)
			mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 1), logger.L())
			release := make(chan struct{})
			releaseOnce := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseOnce)
			if tc.holdCleanup {
				// The hold lifts while Open is still unwinding: its release
				// of the device waits for the cleanup to finish.
				mnt.ops.closeCtl = func(fd int) error {
					time.AfterFunc(3*time.Second, releaseOnce)
					<-release

					return unix.Close(fd)
				}
			}
			mnt.ops.openConnected = func(path string) (*os.File, error) {
				f, err := os.Open(path)
				if err != nil {
					return nil, err
				}
				// The device stays open, so its attributes outlive the session.
				for _, s := range mnt.socksServer {
					_ = s.Close()
				}
				<-mnt.ioctlSession.exited
				if !tc.holdCleanup {
					<-mnt.ioctlSession.done
				}

				return f, nil
			}
			idx, err := mnt.Open(t.Context())
			require.ErrorIs(t, err, errIoctlSessionEnded)
			require.Equal(t, uint32(math.MaxUint32), idx, "Open must keep reporting that it owns no device")
			require.Eventually(t, func() bool { return !slotHeld(pool, slot) }, 10*time.Second, 10*time.Millisecond, "slot %d was never released", slot)
			require.Eventually(t, func() bool { return !ioctlDeviceConnected(slot) }, 10*time.Second, 10*time.Millisecond)
		})
	}
}

// A configuration that cannot attach is refused once, with the slot given back.
func TestIoctlOpenRejectsInvalidConfigWithoutRetry(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	mnt := NewDirectPathMount(ioctlTestBackend(t), pool, ioctlTestFlags(t, 0), logger.L())
	start := time.Now()
	_, err := mnt.Open(t.Context())
	require.ErrorIs(t, err, errIoctlInvalidConfig)
	require.Less(t, time.Since(start), 5*time.Second)
	require.Eventually(t, func() bool { return !slotHeld(pool, slot) }, 5*time.Second, 10*time.Millisecond)
}

// A configuration the driver refuses after the claim took leaves the device
// free, and is final.
func TestIoctlAttachPartialConfigurationFreesTheDevice(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	pool, slot := singleSlotPool(t)
	socks, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	require.NoError(t, err)
	client, server := os.NewFile(uintptr(socks[0]), "client"), os.NewFile(uintptr(socks[1]), "server")
	t.Cleanup(func() { client.Close(); server.Close() })
	// The driver takes block sizes that are powers of two only.
	_, err = attachIoctl(t.Context(), ioctlAttachConfig{
		index: slot, socks: []*os.File{client}, size: 3000 * 1024, blockSize: 3000,
		timeout: time.Minute, flags: uint64(nbdnl.FlagHasFlags), maxDevices: pool.MaxDevices(),
	}, logger.L())
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid argument")
	require.False(t, ioctlDeviceConnected(slot), "a refused configuration leaves the device free")
	require.NoError(t, pool.ReleaseDevice(t.Context(), slot))
}

// The thread limit is raised once, by one thread per device, on top of
// whatever the process had: the parked threads are additive to the rest.
func TestEnsureThreadLimit(t *testing.T) { //nolint:paralleltest // process-wide thread limit and guard
	restore := debug.SetMaxThreads(threadLimitProbe)
	debug.SetMaxThreads(restore)
	t.Cleanup(func() {
		debug.SetMaxThreads(restore)
		threadLimitMu.Lock()
		threadLimitRaised = false
		threadLimitMu.Unlock()
	})
	for _, tc := range []struct {
		previous int
		devices  uint
	}{
		{previous: 10000, devices: 256},
		{previous: 10000, devices: 4096},
		{previous: 20000, devices: 9000},
	} {
		threadLimitMu.Lock()
		threadLimitRaised = false
		threadLimitMu.Unlock()
		debug.SetMaxThreads(tc.previous)
		ensureThreadLimit(t.Context(), logger.L(), tc.devices)
		want := tc.previous + int(tc.devices)
		require.Equal(t, want, debug.SetMaxThreads(want), "previous %d, devices %d", tc.previous, tc.devices)
		// A second call leaves the raised limit alone.
		ensureThreadLimit(t.Context(), logger.L(), tc.devices)
		require.Equal(t, want, debug.SetMaxThreads(want))
	}
	require.Greater(t, threadLimitProbe, 1<<20, "the probe limit must sit above anything a process reaches")
}

// A disowned slot counts as released: it was counted as acquired when it was
// handed out, and the dashboard reads the difference as leaked slots.
func TestDisownCountsARelease(t *testing.T) { //nolint:paralleltest // reads a process-wide counter that parallel tests move
	pool, err := NewDevicePool(1)
	if errors.Is(err, ErrNBDModuleNotLoaded) {
		t.Skip("NBD module not loaded")
	}
	require.NoError(t, err)
	before := slotsReleasedCount(t)
	pool.mu.Lock()
	pool.usedSlots.Set(3)
	pool.mu.Unlock()
	pool.Disown(t.Context(), 3)
	require.False(t, slotHeld(pool, 3))
	require.Equal(t, before+1, slotsReleasedCount(t))
}

// slotsReleasedCount sums the pool's released counter.
func slotsReleasedCount(t *testing.T) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, testMetricReader.Collect(t.Context(), &rm))
	var total int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "orchestrator.nbd.slots_pool.released" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.Truef(t, ok, "released must be a counter, got %T", m.Data)
			for _, dp := range sum.DataPoints {
				total += dp.Value
			}
		}
	}

	return total
}
