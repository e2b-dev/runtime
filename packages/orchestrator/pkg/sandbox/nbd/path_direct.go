//go:build linux

package nbd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Merovius/nbd/nbdnl"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	// ioTimeout is the per-request timeout for the kernel NBD driver.
	// Must be greater than the backend fetch timeout (60s in streaming_chunk.go)
	// so the dispatch handler has time to respond before the kernel declares
	// the connection dead and returns EIO to the guest.
	ioTimeout = 90 * time.Second

	// The kernel waits here only for a replacement NBD socket. This mount never
	// reconnects: after its last connection is lost, fail queued I/O instead of
	// waiting for a recovery path that does not exist. Keep the separate 90s
	// request timeout so a healthy slow backend still has time to respond.
	deadconnTimeout = 0

	// disconnectTimeout should not be necessary if the disconnect is reliable
	disconnectTimeout = 30 * time.Second

	// Report slow descriptor release or handler joins without cutting either short.
	deviceCloseWarnThreshold = 5 * time.Second
)

var tracer = otel.Tracer("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd")

// ErrFlushFailed identifies writeback failures that make a disk export unsafe.
var ErrFlushFailed = errors.New("NBD flush failed")

// ErrDeviceNotOpen refuses to sync a device that is not attached or is closing.
var ErrDeviceNotOpen = errors.New("no NBD device open")

var (
	nbdFlushCounter = utils.Must(meter.Int64Counter("orchestrator.nbd.device.flush",
		metric.WithDescription("Flushes of the kernel NBD device buffers, by outcome. A sync failure means the backend is missing writes the guest was told had landed, so a snapshot exported from it is incomplete."),
		metric.WithUnit("{flush}"),
	))
	// nbdUnwoundCounter is the only signal that a connect which cannot be handed
	// back was torn down rather than stranded. Without it neither the rate of the
	// failure nor the effect of handling it is visible: the pool counters answer
	// the class-level question (acquired - released has a floor that should return
	// to zero), not which path lost a device.
	nbdUnwoundCounter = utils.Must(meter.Int64Counter("orchestrator.nbd.device.unwound",
		metric.WithDescription("Connected NBD devices torn down by Open because it cannot return them, by the stage that failed. Each count is a kernel device and a pool slot that would otherwise be held for the life of the process."),
		metric.WithUnit("{device}"),
	))

	nbdSlowCloseCounter = utils.Must(meter.Int64Counter("orchestrator.nbd.device.close.slow",
		metric.WithDescription("NBD close stalls by stage. Descriptor and handler stalls report at the warning threshold; handler_join_timeout reports when an export must stop waiting."),
		metric.WithUnit("{close}"),
	))

	nbdCloseDuration = utils.Must(meter.Int64Histogram("orchestrator.nbd.device.close.duration",
		metric.WithDescription("Time to flush writeback and close the NBD device descriptor during mount teardown. The stall watchdog warns past its threshold; this carries the full distribution."),
		metric.WithUnit("ms"),
	))

	nbdFlushSuccess           = metric.WithAttributeSet(attribute.NewSet(attribute.String("result", "success")))
	nbdFlushOpenFailure       = metric.WithAttributeSet(attribute.NewSet(attribute.String("result", "failure"), attribute.String("stage", "open")))
	nbdFlushSyncFailure       = metric.WithAttributeSet(attribute.NewSet(attribute.String("result", "failure"), attribute.String("stage", "sync")))
	nbdFlushInvalidateFailure = metric.WithAttributeSet(attribute.NewSet(attribute.String("result", "failure"), attribute.String("stage", "invalidate")))
)

type CloseStage uint32

const (
	closeStageIdle CloseStage = iota
	CloseStageFlushing
	CloseStageJoining
)

type DirectPathMount struct {
	cancelfn     context.CancelFunc
	devicePool   *DevicePool
	featureFlags *featureflags.Client

	logger logger.Logger

	Backend           block.Device
	lost              lostWrites
	deviceIndex       uint32
	blockSize         uint64
	ioTimeout         time.Duration
	deadconnTimeout   time.Duration
	disconnectTimeout time.Duration
	guestFlush        bool

	// deviceFile is held open for the whole life of the mount so Flush can see
	// every writeback error, not just the ones its own sync produces. The kernel
	// samples the block device's writeback-error sequence when a descriptor is
	// opened and reports only errors recorded after that sample, so a descriptor
	// opened at flush time is blind to a backend failure that happened while the
	// guest was running - which is the failure worth reporting.
	deviceFile *os.File
	// deviceMu guards deviceFile. Its readers hold it for as long as they use
	// the descriptor: once Close has it, a stale one could name another device.
	deviceMu sync.RWMutex

	// ioctlSession is set when the device was attached through the ioctl
	// interface; Close then detaches through the same interface.
	ioctlSession *ioctlSession
	ops          *deviceOps

	socksClient []*os.File
	socksServer []io.Closer

	handlersWg          sync.WaitGroup
	closeStage          atomic.Uint32
	handlerJoinTimedOut chan struct{}
	joinTimeoutOnce     sync.Once
}

// MountOption configures a DirectPathMount.
type MountOption func(*DirectPathMount)

// WithIOTimeout overrides the kernel NBD I/O timeout (default 90s).
func WithIOTimeout(d time.Duration) MountOption {
	return func(m *DirectPathMount) { m.ioTimeout = d }
}

// WithDeadconnTimeout overrides the kernel NBD reconnect wait (default 0).
func WithDeadconnTimeout(d time.Duration) MountOption {
	return func(m *DirectPathMount) { m.deadconnTimeout = d }
}

// WithGuestFlush says whether the guest on the device is given a disk flush. The
// device then takes flushes, so each fsync of the guest asks the backend whether
// it holds every write. Without it an fsync only writes the kernel's pages back.
func WithGuestFlush(given bool) MountOption {
	return func(m *DirectPathMount) { m.guestFlush = given }
}

func NewDirectPathMount(b block.Device, devicePool *DevicePool, featureFlags *featureflags.Client, lg logger.Logger, opts ...MountOption) *DirectPathMount {
	m := &DirectPathMount{
		Backend:             b,
		blockSize:           4096,
		devicePool:          devicePool,
		featureFlags:        featureFlags,
		logger:              lg,
		socksClient:         make([]*os.File, 0),
		socksServer:         make([]io.Closer, 0),
		deviceIndex:         math.MaxUint32,
		ioTimeout:           ioTimeout,
		deadconnTimeout:     deadconnTimeout,
		disconnectTimeout:   disconnectTimeout,
		ops:                 linuxDeviceOps(),
		handlerJoinTimedOut: make(chan struct{}),
	}

	for _, o := range opts {
		o(m)
	}

	return m
}

func (d *DirectPathMount) Open(ctx context.Context) (retDeviceIndex uint32, err error) {
	// The connect + wait-for-connected poll loop (and device-pool contention) are
	// otherwise invisible; both add up when this is opened once per measure/resize.
	ctx, span := tracer.Start(ctx, "direct-path-mount-open")

	// The dispatchers take a context only Close cancels: they serve the
	// writeback flush Close runs before that cancel, and a dispatcher bound
	// to the caller's context returns at its next request - that flush's
	// write - leaving the flush to the kernel's connection timeouts and EIO.
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	d.cancelfn = cancelHandlers

	defer func() {
		// Set the device index to the one returned, correctly capture error values
		d.deviceIndex = retDeviceIndex
		span.SetAttributes(attribute.Int64("nbd.device_index", int64(retDeviceIndex)))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
		d.logger.Debug(ctx, "opening direct path mount", zap.Uint32("device_index", d.deviceIndex), zap.Error(err))
	}()

	telemetry.ReportEvent(ctx, "opening direct path mount")

	size, err := d.Backend.Size(ctx)
	if err != nil {
		return math.MaxUint32, err
	}

	telemetry.ReportEvent(ctx, "got backend size")

	var deviceIndex uint32

	// One attach uses one interface, whatever the flag says mid-retry.
	viaIoctl := d.featureFlags.BoolFlag(ctx, featureflags.NBDAttachViaIoctlFlag)

	for {
		deviceIndex, err = d.devicePool.GetDevice(ctx)
		if err != nil {
			return math.MaxUint32, err
		}

		telemetry.ReportEvent(ctx, "got device index")

		attachStart := time.Now()
		d.socksClient = make([]*os.File, 0)
		d.socksServer = make([]io.Closer, 0)

		connections := d.featureFlags.IntFlag(ctx, featureflags.NBDConnectionsPerDevice)
		asyncWriteZeroes := d.featureFlags.BoolFlag(ctx, featureflags.NBDAsyncWriteZeroesFlag)

		// A failed attempt ends its handlers too, which is no lost connection.
		live, connected := new(atomic.Int64), new(atomic.Bool)
		live.Store(int64(connections))

		for i := range connections {
			// Create the socket pairs
			sockPair, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
			if err != nil {
				closeErr := closeSocketPairs(d.socksClient, d.socksServer)
				releaseErr := d.devicePool.ReleaseDevice(ctx, deviceIndex)

				return math.MaxUint32, errors.Join(err, closeErr, releaseErr)
			}

			client := os.NewFile(uintptr(sockPair[0]), "client")
			server := os.NewFile(uintptr(sockPair[1]), "server")
			serverc, err := net.FileConn(server)
			if err != nil {
				// Close the current iteration's FDs (not yet added to d.socksClient/d.socksServer)
				client.Close()
				server.Close()
				closeErr := closeSocketPairs(d.socksClient, d.socksServer)
				releaseErr := d.devicePool.ReleaseDevice(ctx, deviceIndex)

				return math.MaxUint32, errors.Join(err, closeErr, releaseErr)
			}
			server.Close()

			// Capture deviceIndex here — it's reassigned on each retry
			// iteration of the outer for-loop (not a range loop, so Go 1.22+
			// loop variable fix doesn't apply).
			connLogger := d.logger.With(
				zap.Uint32("device_index", deviceIndex),
				zap.Int("socket_index", i),
			)

			dispatch := NewDispatch(serverc, d.Backend, asyncWriteZeroes, connLogger)
			dispatch.lost = &d.lost
			// Start reading commands on the socket and dispatching them to our provider
			d.handlersWg.Go(func() {
				defer dispatch.Drain()

				handleErr := dispatch.Handle(handlerCtx)
				// The error is expected to happen if the nbd (socket connection) is closed
				connLogger.Info(handlerCtx, "closing handler for NBD commands", zap.Error(handleErr))
				if live.Add(-1) == 0 && connected.Load() && handlerCtx.Err() == nil {
					d.lost.disconnect()
				}
			})

			d.socksServer = append(d.socksServer, serverc)
			d.socksClient = append(d.socksClient, client)
		}

		var opts []nbdnl.ConnectOption
		opts = append(opts, nbdnl.WithBlockSize(d.blockSize))
		opts = append(opts, nbdnl.WithTimeout(d.ioTimeout))
		opts = append(opts, nbdnl.WithDeadconnTimeout(d.deadconnTimeout))

		const flagSendWriteZeroes nbdnl.ServerFlags = 1 << 6 // NBD_FLAG_SEND_WRITE_ZEROES, not in nbdnl
		serverFlags := nbdnl.FlagHasFlags | nbdnl.FlagCanMulticonn |
			nbdnl.FlagSendTrim | flagSendWriteZeroes
		if d.guestFlush {
			serverFlags |= nbdnl.FlagSendFlush
		}

		var idx uint32
		var connectErr error
		attachInterface := "netlink"
		if viaIoctl {
			attachInterface = "ioctl"
			var session *ioctlSession
			session, connectErr = attachIoctl(ctx, ioctlAttachConfig{
				index:      deviceIndex,
				socks:      d.socksClient,
				size:       uint64(size),
				blockSize:  d.blockSize,
				timeout:    d.ioTimeout,
				deadconn:   d.deadconnTimeout,
				flags:      uint64(serverFlags),
				maxDevices: d.devicePool.MaxDevices(),
				ops:        d.ops,
			}, d.logger)
			if connectErr == nil {
				idx = deviceIndex
				d.ioctlSession = session
			}
		} else {
			idx, connectErr = d.ops.netlinkConnect(deviceIndex, d.socksClient, uint64(size), serverFlags, opts...)
		}
		nbdAttachCounter.Add(ctx, 1, metric.WithAttributes(
			attribute.String("interface", attachInterface),
			attribute.String("result", attachResult(connectErr)),
		))
		if connectErr == nil {
			nbdAttachDuration.Record(ctx, time.Since(attachStart).Milliseconds(),
				metric.WithAttributes(attribute.String("interface", attachInterface)))
			// The idx should be the same as deviceIndex, because we are connecting to it,
			// but we will use the one returned by nbdnl
			deviceIndex = idx
			connected.Store(true)

			break
		}

		d.logger.Error(ctx, "error opening NBD, retrying", zap.Error(connectErr), zap.Uint32("device_index", deviceIndex))

		// Sometimes (rare), there seems to be a BADF error here. Lets just retry for now...
		// Close things down and try again...
		err := closeSocketPairs(d.socksClient, d.socksServer)
		if err != nil {
			d.logger.Error(ctx, "error closing socket pairs on error opening NBD", zap.Error(err))
		}
		// A Close after a failed Open must not close them again.
		d.socksClient, d.socksServer = nil, nil

		// A device another owner holds, which both interfaces report with
		// EBUSY and the ioctl one also as a typed lost race, was never this
		// mount's to free: a release would find it in use and keep the slot
		// out of the pool for the life of the process, so the slot is given
		// up instead and the feeder offers it again once the device is free.
		// Every other failure releases the device, on a context that cannot
		// have ended because a cancelled caller is one of the failures, and
		// waits for a session still ending in the kernel within the same
		// bound a disconnect gets.
		taken := errors.Is(connectErr, errIoctlDeviceTaken)
		if !viaIoctl && (errors.Is(connectErr, unix.EBUSY) || strings.Contains(connectErr.Error(), "device or resource busy")) {
			taken = true
		}
		// An ioctl attach that leaves its session on the device, because the
		// caller went away, the session ended before the device started, or
		// the device did not start in time, hands the device to that
		// session's own teardown. The slot stays claimed until the session
		// lets go of the device, then is given up rather than released: the
		// device may be one another owner took when a lost claim's caller had
		// already cancelled, and the feeder re-offers it once sysfs reads it
		// free. Of these, only the start timeout retries.
		var held *ioctlSessionHeldError
		switch {
		case errors.As(connectErr, &held):
			d.devicePool.disownAfter(ctx, deviceIndex, held.deviceReleased, d.logger)
			if !errors.Is(connectErr, errIoctlStartTimeout) {
				return math.MaxUint32, connectErr
			}
		case taken:
			d.devicePool.Disown(ctx, deviceIndex)
		default:
			err = d.devicePool.ReleaseDevice(context.WithoutCancel(ctx), deviceIndex, WithInfiniteRetry(), WithTimeout(disconnectTimeout), WithLogger(d.logger))
			if err != nil {
				d.logger.Error(ctx, "error opening NBD, error releasing device", zap.Error(err), zap.Uint32("device_index", deviceIndex))
			}
		}

		// A lost device race retries with another device, whatever errno the
		// kernel chose for it; the other failures below are final.
		if !taken &&
			(strings.Contains(connectErr.Error(), "invalid argument") ||
				errors.Is(connectErr, errIoctlDeadconnTimeout) || errors.Is(connectErr, errIoctlInvalidGeometry) ||
				errors.Is(connectErr, errIoctlInvalidConfig) || errors.Is(connectErr, errIoctlSignalMask) ||
				errors.Is(connectErr, errIoctlSocketDup)) {
			return math.MaxUint32, connectErr
		}

		select {
		case <-ctx.Done():
			return math.MaxUint32, errors.Join(connectErr, ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}

	// Wait until it's connected... An ioctl attach returns with the device
	// started, so only the netlink attach waits here.
	for d.ioctlSession == nil {
		select {
		case <-ctx.Done():
			closeErr := d.closeConnected(ctx, deviceIndex, "wait_connected")

			return math.MaxUint32, errors.Join(ctx.Err(), closeErr)
		default:
		}

		telemetry.ReportEvent(ctx, "waiting for NBD connection")

		s, err := nbdnl.Status(deviceIndex)
		if err == nil && s.Connected {
			break
		}

		time.Sleep(100 * time.Microsecond)
	}
	// Cancellation that landed after the connect, or while an ioctl session
	// started, still means the caller owns no device.
	if err := ctx.Err(); err != nil {
		closeErr := d.closeConnected(ctx, deviceIndex, "wait_connected")

		return math.MaxUint32, errors.Join(err, closeErr)
	}

	telemetry.ReportEvent(ctx, "connected to NBD")

	// Open the device now, while it is still empty, so the descriptor's
	// writeback-error sample predates every write the guest will make. Flush
	// syncs this descriptor; see the deviceFile field for why a fresh one there
	// would not do.
	devicePath := GetDevicePath(deviceIndex)

	deviceFile, err := d.ops.openConnected(devicePath)
	if err != nil {
		closeErr := d.closeConnected(ctx, deviceIndex, "device_open")

		return math.MaxUint32, errors.Join(
			fmt.Errorf("error opening NBD device %s: %w", devicePath, err),
			closeErr,
		)
	}

	d.deviceMu.Lock()
	d.deviceFile = deviceFile
	d.deviceMu.Unlock()

	// The open can wait on the device, for a partition scan among other
	// things, so a caller that went away during it still gets no device, and
	// neither does one whose session the kernel ended meanwhile.
	if err := ctx.Err(); err != nil {
		closeErr := d.closeConnected(ctx, deviceIndex, "device_open")

		return math.MaxUint32, errors.Join(err, closeErr)
	}
	if d.ioctlSession != nil {
		select {
		case <-d.ioctlSession.exited:
			closeErr := d.closeConnected(ctx, deviceIndex, "device_open")

			return math.MaxUint32, errors.Join(d.ioctlSession.endedError(), closeErr)
		default:
		}
	}

	return deviceIndex, nil
}

// closeConnected tears down a device that is connected but that Open cannot
// return. It hands the work to Close rather than unwinding by hand: Close
// cancels the handlers and drains the dispatchers before disconnecting, and
// releases the slot with infinite retry. Close reads the index off the mount,
// and Open's deferred assignment has not run yet, so set it first. The context
// Close is given has to be detached: the wait_connected caller reaches here
// only after Open's context ended, and on that context Close's disconnect
// wait and slot release return at once, with the device still connected and
// the slot still taken.
func (d *DirectPathMount) closeConnected(ctx context.Context, deviceIndex uint32, stage string) error {
	nbdUnwoundCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", stage)))

	// Warn, not Debug: this is rare, it means a device and a pool slot came within
	// one branch of being stranded, and the build failure the caller reports does
	// not name either of them.
	d.logger.Warn(ctx, "tearing down a connected NBD device Open cannot return",
		zap.Uint32("device_index", deviceIndex),
		zap.String("stage", stage),
	)

	d.deviceIndex = deviceIndex

	return d.Close(context.WithoutCancel(ctx))
}

// Flush writes all pending data through the NBD connection and then clears the
// kernel's block-device buffers. Call this before reading or exporting the
// backend directly so it cannot observe writes that are still cached by Linux.
//
// The sync is the part that can report a failure: writeback errors are
// recorded on the block device's mapping and handed to whoever syncs it, so a
// write the kernel acknowledged to the guest but could not deliver to the
// backend surfaces here and nowhere else. It syncs the descriptor Open kept -
// one opened here would only see errors from its own writeback, missing the
// backend failure that happened while the guest was running. BLKFLSBUF writes
// the device back as well, but blkdev_flushbuf() discards sync_blockdev()'s
// return value and always reports success, so it is kept for the invalidation
// that has to follow - by the time it runs, its own writeback has nothing left
// to do.
func (d *DirectPathMount) Flush(ctx context.Context) error {
	ctx, span := tracer.Start(ctx, "direct-path-mount-flush")
	defer span.End()

	d.deviceMu.RLock()
	defer d.deviceMu.RUnlock()
	file := d.deviceFile
	if file == nil {
		nbdFlushCounter.Add(ctx, 1, nbdFlushOpenFailure)

		return fmt.Errorf("%w to flush", ErrDeviceNotOpen)
	}

	syncErr := d.syncDevice(file)
	if syncErr != nil {
		// The backend is now missing writes the guest was told had landed, so
		// anything exported from it is incomplete. Mark the span - the counter
		// says how often this happens, the span says to which sandbox. The
		// error itself is logged by the caller that handles it.
		span.SetAttributes(attribute.Int64("nbd.device_index", int64(d.deviceIndex)))
		span.RecordError(syncErr)
		span.SetStatus(codes.Error, "NBD device writeback failed, backend is missing acknowledged writes")
	}

	invalidateErr := invalidateDevice(file)

	// One flush, one count, so the rate reads as a share of flushes. A lost
	// writeback outranks a stale cache when both fail.
	switch {
	case syncErr != nil:
		nbdFlushCounter.Add(ctx, 1, nbdFlushSyncFailure)
	case invalidateErr != nil:
		nbdFlushCounter.Add(ctx, 1, nbdFlushInvalidateFailure)
	default:
		nbdFlushCounter.Add(ctx, 1, nbdFlushSuccess)
	}

	var errs []error
	if syncErr != nil {
		errs = append(errs, fmt.Errorf("%w: sync NBD device: %w", ErrFlushFailed, syncErr))
	}

	if invalidateErr != nil {
		errs = append(errs, fmt.Errorf("%w: flush NBD device buffers: %w", ErrFlushFailed, invalidateErr))
	}

	return errors.Join(errs...)
}

// Writeback writes all pending data to the backend and reports whether the
// backend holds every write, without dropping the kernel's buffers as Flush
// does, so it is cheap enough for a device whose guest goes on running.
func (d *DirectPathMount) Writeback(ctx context.Context) error {
	_, span := tracer.Start(ctx, "direct-path-mount-writeback")
	defer span.End()

	d.deviceMu.RLock()
	defer d.deviceMu.RUnlock()
	if d.deviceFile == nil {
		return fmt.Errorf("%w to write back", ErrDeviceNotOpen)
	}
	if err := d.syncDevice(d.deviceFile); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "NBD device writeback failed, backend is missing acknowledged writes")

		return fmt.Errorf("%w: sync NBD device: %w", ErrFlushFailed, err)
	}

	return nil
}

// WriteRefusals counts the writes the backend refused. Each left an error on
// every descriptor of the device that was open then, whatever was written since.
func (d *DirectPathMount) WriteRefusals() uint64 { return d.lost.refusals.Load() }

// syncDevice writes the device's dirty pages back and reports whether the
// backend holds every write. The kernel reports a failed writeback to a
// descriptor only once, so the record of lost writes is asked as well, and
// keeps a failure the kernel reports for which the backend refused nothing. It
// is not an fsync: on a device that takes flushes that ends in an
// NBD_CMD_FLUSH, which fails once the handlers are gone, though nothing was
// left to write.
func (d *DirectPathMount) syncDevice(file *os.File) error {
	const writeAndWait = unix.SYNC_FILE_RANGE_WAIT_BEFORE | unix.SYNC_FILE_RANGE_WRITE | unix.SYNC_FILE_RANGE_WAIT_AFTER

	return d.lost.checkSync(func() error {
		for {
			err := unix.SyncFileRange(int(file.Fd()), 0, 0, writeAndWait)
			if err == nil {
				return nil
			}
			if !errors.Is(err, unix.EINTR) {
				return &os.PathError{Op: "sync", Path: file.Name(), Err: err}
			}
		}
	})
}

// invalidateDevice drops the kernel's block-device cache for the device
// behind file. Callers run it even when the preceding sync failed: the device
// index goes back to the pool either way, and leaving pages of a dead sandbox
// in the cache would outlive the error they are about to return.
func invalidateDevice(file *os.File) error {
	return unix.IoctlSetInt(int(file.Fd()), unix.BLKFLSBUF, 0)
}

// HandlerJoinTimedOut closes when an export must abandon its wait. It does not signal
// that the slot or the backing device is free; only the return from Close does that.
func (d *DirectPathMount) HandlerJoinTimedOut() <-chan struct{} { return d.handlerJoinTimedOut }

// CloseStage reports whether Close is waiting on the descriptor or the handlers.
func (d *DirectPathMount) CloseStage() CloseStage { return CloseStage(d.closeStage.Load()) }

// DetachError reports cleanup that failed after writeback succeeded and every
// backing handler joined. A caller can still export the backing disk in this case.
type DetachError struct{ Err error }

func (e *DetachError) Error() string { return e.Err.Error() }
func (e *DetachError) Unwrap() error { return e.Err }

func (d *DirectPathMount) Close(ctx context.Context) error {
	ctx, span := tracer.Start(ctx, "direct-path-mount-close")
	defer span.End()

	var errs []error

	idx := d.deviceIndex

	// Flush and release the descriptor while the dispatchers still
	// serve the device: the kernel's last-close page-cache teardown waits on
	// pages locked by any in-flight request - speculative readahead reads
	// included, not only dirty writeback - and once the data path below is
	// torn down those requests hang until the kernel gives the connection up
	// (deadconnTimeout; ioTimeout + deadconnTimeout for commands already in
	// flight). Closing here lets them complete through the live path instead.
	// The explicit sync covers the second leg: acknowledged writes land
	// before the descriptor goes away, without betting on this descriptor
	// being the device's last opener - it is not whenever a udev probe holds
	// the device open across Close.
	//
	// The intended contract: against a live but unanswering backend this
	// flush holds the device, its pool slot, and the handlers for up to the
	// kernel ceiling (ioTimeout + deadconnTimeout), ahead of the cancel below
	// -- deliberately. Tearing down first was faster only by abandoning
	// writes the kernel had already acknowledged to the guest.
	//
	// Each event marks a step that can block on the backend, so a stall in a
	// trace is attributable to one step instead of one interval covering
	// several. The watchdog fires while the stall is happening -- tagging the
	// step in progress -- then accounts the total on return, so a stuck
	// teardown is visible during the incident and not only after it.
	//
	// It starts before the lock: a Writeback or Flush that still syncs holds
	// the descriptor, and Close waits for it.
	d.closeStage.Store(uint32(CloseStageFlushing))
	closeStart := time.Now()
	var stage atomic.Value
	stage.Store("sync")
	watchdog := time.AfterFunc(deviceCloseWarnThreshold, func() {
		nbdSlowCloseCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", stage.Load().(string))))
		d.logger.Warn(ctx, "NBD device descriptor close stalled",
			zap.Duration("threshold", deviceCloseWarnThreshold),
			zap.Uint32("device_index", idx),
		)
	})
	d.deviceMu.Lock()
	deviceFile := d.deviceFile
	d.deviceFile = nil
	d.deviceMu.Unlock()
	if deviceFile == nil {
		watchdog.Stop()
		d.closeStage.Store(uint32(closeStageIdle))
	} else {
		telemetry.ReportEvent(ctx, "flushing NBD device writeback")
		d.closeStage.Store(uint32(CloseStageFlushing))
		if syncErr := d.syncDevice(deviceFile); syncErr != nil {
			// Mark the span the way Flush does: the backend is missing writes
			// the guest was told had landed. The error also returns below.
			span.SetAttributes(attribute.Int64("nbd.device_index", int64(idx)))
			span.RecordError(syncErr)
			span.SetStatus(codes.Error, "NBD device writeback failed, backend is missing acknowledged writes")

			errs = append(errs, fmt.Errorf("%w: sync NBD device: %w", ErrFlushFailed, syncErr))
		}

		stage.Store("invalidate")
		if invalidateErr := invalidateDevice(deviceFile); invalidateErr != nil {
			errs = append(errs, fmt.Errorf("%w: flush NBD device buffers: %w", ErrFlushFailed, invalidateErr))
		}

		stage.Store("descriptor_close")
		telemetry.ReportEvent(ctx, "closing NBD device descriptor")
		if err := deviceFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("error closing NBD device: %w", err))
		}
		d.closeStage.Store(uint32(closeStageIdle))

		if !watchdog.Stop() {
			d.logger.Warn(ctx, "NBD device descriptor close finished after stalling",
				zap.Duration("duration", time.Since(closeStart)),
				zap.Uint32("device_index", idx),
			)
		}

		nbdCloseDuration.Record(ctx, time.Since(closeStart).Milliseconds())
	}

	// Closing the server sockets below ends an ioctl session from the kernel's
	// side; the session has to know this process asked for it.
	if d.ioctlSession != nil {
		d.ioctlSession.expectEnd()
	}

	// Cancel the context, which will stop waiting on pending readAt/writeAt...
	telemetry.ReportEvent(ctx, "canceling context")
	if d.cancelfn != nil {
		d.cancelfn()
	}

	// Close all server socket pairs... Clearing the slices keeps a second Close
	// from reporting every socket as already closed, which the Open error path
	// would otherwise trigger for every caller that also closes on failure.
	telemetry.ReportEvent(ctx, "closing socket pairs server")
	for _, v := range d.socksServer {
		err := v.Close()
		if err != nil {
			errs = append(errs, fmt.Errorf("error closing server pair: %w", err))
		}
	}

	d.socksServer = nil

	// Each handler drains its replies and backing calls before returning,
	// including handlers from an earlier failed attach attempt.
	telemetry.ReportEvent(ctx, "await handlers return")
	telemetry.ReportEvent(ctx, "waiting for pending responses")
	joinWatchdog := time.AfterFunc(deviceCloseWarnThreshold, func() {
		nbdSlowCloseCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", "handler_join")))
		d.logger.Warn(ctx, "NBD close waiting for handlers", zap.Uint32("device_index", idx))
	})
	d.closeStage.Store(uint32(CloseStageJoining))
	// Give canceled handlers one full request budget after closing the server sockets.
	// The exporter may leave on expiry; this goroutine still owns the physical teardown.
	joinDeadline := time.AfterFunc(d.ioTimeout, func() {
		d.joinTimeoutOnce.Do(func() {
			close(d.handlerJoinTimedOut)
			nbdSlowCloseCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", "handler_join_timeout")))
			d.logger.Warn(ctx, "NBD handler join timed out; retaining device until handlers return", zap.Uint32("device_index", idx))
		})
	})
	d.handlersWg.Wait()
	d.closeStage.Store(uint32(closeStageIdle))
	if !joinDeadline.Stop() {
		// Publish the timeout before signaling that the attachment has closed.
		<-d.handlerJoinTimedOut
	}
	joinWatchdog.Stop()
	// A request that was cancelled above may have been refused only now.
	if lostErr := d.lost.checkFlush(); lostErr != nil && !errors.Is(errors.Join(errs...), ErrLostWrite) {
		errs = append(errs, fmt.Errorf("%w: %w", ErrFlushFailed, lostErr))
	}
	backingOK := len(errs) == 0

	// Disconnect NBD
	var disconnectErr error
	if idx != math.MaxUint32 {
		disconnectErr = d.disconnectDevice(ctx, idx)
		if disconnectErr != nil {
			errs = append(errs, fmt.Errorf("error disconnecting NBD: %w", disconnectErr))
		}
	}

	// Close all client socket pairs...
	telemetry.ReportEvent(ctx, "closing socket pairs client")
	for _, v := range d.socksClient {
		err := v.Close()
		if err != nil {
			errs = append(errs, fmt.Errorf("error closing socket pair client: %w", err))
		}
	}

	d.socksClient = nil

	// Release the device back to the pool, retry if it is in use
	if idx != math.MaxUint32 {
		telemetry.ReportEvent(ctx, "releasing device to the pool")
		var err error
		if d.ioctlSession != nil && disconnectErr != nil {
			err = d.releaseAfterSession(ctx, idx)
		} else {
			err = d.devicePool.ReleaseDevice(ctx, idx, WithInfiniteRetry(), WithLogger(d.logger))
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("error releasing overlay device: %w", err))
		}
	}

	err := errors.Join(errs...)
	if backingOK && err != nil {
		return &DetachError{Err: err}
	}

	return err
}

func (d *DirectPathMount) disconnectDevice(ctx context.Context, deviceIndex uint32) error {
	if d.ioctlSession != nil {
		return d.ioctlSession.disconnect(ctx, d.disconnectTimeout)
	}

	return disconnectNBDWithTimeout(ctx, deviceIndex, d.disconnectTimeout)
}

// releaseAfterSession releases the slot of an ioctl session whose disconnect
// did not finish. The device reads as in use until every descriptor on it is
// closed, the session's own and the disconnect request's private duplicate,
// and either close can hang on the device; a release here would spin for as
// long as the hang lasts and hold the caller's teardown with it. One attempt
// reclaims a device that has freed since; otherwise the slot stays claimed
// until the session lets go of the device, and the caller learns that it is.
func (d *DirectPathMount) releaseAfterSession(ctx context.Context, deviceIndex uint32) error {
	if err := d.devicePool.ReleaseDevice(context.WithoutCancel(ctx), deviceIndex, WithLogger(d.logger)); err == nil {
		return nil
	}
	d.devicePool.disownAfter(ctx, deviceIndex, d.ioctlSession.deviceReleased(), d.logger)

	return fmt.Errorf("device %d: slot release deferred, its device is still in use", deviceIndex)
}

func disconnectNBDWithTimeout(ctx context.Context, deviceIndex uint32, timeout time.Duration) error {
	// Now ask to disconnect
	telemetry.ReportEvent(ctx, "disconnecting NBD")
	err := nbdnl.Disconnect(deviceIndex)
	if err != nil {
		return err
	}

	// Wait until it's completely disconnected...
	telemetry.ReportEvent(ctx, "waiting for complete disconnection")
	ctxTimeout, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		select {
		case <-ctxTimeout.Done():
			return ctxTimeout.Err()
		default:
		}

		s, err := nbdnl.Status(deviceIndex)
		if err == nil && !s.Connected {
			break
		}
		time.Sleep(100 * time.Microsecond)
	}

	return nil
}

func DisconnectDevice(ctx context.Context, deviceIndex DeviceSlot) error {
	return disconnectNBDWithTimeout(ctx, deviceIndex, disconnectTimeout)
}

func closeSocketPairs(socksClient []*os.File, socksServer []io.Closer) error {
	var errs []error
	for _, sock := range socksClient {
		if sock != nil {
			errs = append(errs, sock.Close())
		}
	}
	for _, sock := range socksServer {
		if sock != nil {
			errs = append(errs, sock.Close())
		}
	}

	return errors.Join(errs...)
}

// attachResult is the attach counter's outcome label. A lost device race is
// retried and a cancelled caller is its own outcome, so neither is lumped with
// a real failure that a rollout alert would watch.
func attachResult(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, errIoctlDeviceTaken) || errors.Is(err, unix.EBUSY) ||
		strings.Contains(err.Error(), "device or resource busy"):
		return "taken"
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		return "cancelled"
	default:
		return "failure"
	}
}
