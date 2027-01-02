//go:build linux

package uffd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/fdexit"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/memory"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/userfaultfd"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var tracer = otel.Tracer("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd")

const (
	uffdMsgListenerTimeout = 10 * time.Second
	fdSize                 = 4
	regionMappingsSize     = 1024
)

type Uffd struct {
	handshakeMu   sync.Mutex
	handshakeConn *net.UnixConn
	stopping      bool

	exit       *utils.ErrorOnce
	readyCh    chan struct{}
	readyOnce  sync.Once
	lis        *net.UnixListener
	socketPath string
	memfile    block.ReadonlyDevice
	memfd      atomic.Pointer[block.Memfd]
	handler    utils.SetOnce[*userfaultfd.Userfaultfd]
	fdExit     utils.SetOnce[*fdexit.FdExit]
	// balloonMode is applied to the handler when it is created, or at once if
	// it already exists; the read that sets it races FC connecting.
	balloonMode atomic.Uint32
	// installDedupOff is applied to the handler the same way; it holds the
	// inverse so the zero value keeps the dedup on (UffdInstallDedupFlag).
	installDedupOff atomic.Bool

	// logger carries the sandbox's identity (sandbox, template, team and
	// build ids), so the serve loop and every component it hands the logger
	// to inherit it instead of re-tagging each line.
	logger logger.Logger

	// syncWP records whether the paired Firecracker was resumed with
	// use_sync_wp (synchronous WP fault delivery). Set once at resume from
	// the same decision passed to fc.Resume; the backend owns its mode so
	// DiffMetadata can refuse the tracker dirty source for a WP_ASYNC
	// sandbox instead of trusting the caller's comment-enforced precondition.
	syncWP atomic.Bool

	// memfdUnusedTail is how much of the end of Firecracker's memfd the guest cannot use, and
	// the handshake leaves unmapped.
	memfdUnusedTail atomic.Int64
}

var (
	_ MemoryBackend       = (*Uffd)(nil)
	_ CoWExporter         = (*Uffd)(nil)
	_ MemoryUsageReporter = (*Uffd)(nil)
)

// New builds a UFFD memory backend. lg is required and is expected to carry
// the sandbox's identity fields.
func New(memfile block.ReadonlyDevice, socketPath string, lg logger.Logger) *Uffd {
	return &Uffd{
		exit:       utils.NewErrorOnce(),
		readyCh:    make(chan struct{}),
		socketPath: socketPath,
		memfile:    memfile,
		handler:    *utils.NewSetOnce[*userfaultfd.Userfaultfd](),
		fdExit:     *utils.NewSetOnce[*fdexit.FdExit](),
		logger:     lg,
	}
}

// SetMemfdUnusedTail sets how much of the end of the memfd the handshake leaves unmapped. It
// must be set before the handshake.
func (u *Uffd) SetMemfdUnusedTail(n int64) {
	u.memfdUnusedTail.Store(n)
}

// ExtendMemfd maps more of the memfd, down to an unused tail of n bytes, before the guest runs.
func (u *Uffd) ExtendMemfd(n int64) error {
	m := u.memfd.Load()
	if m == nil {
		return nil
	}

	return m.Extend(n)
}

// SealMemfd fixes the memfd's mapping once the restore has applied the guest's hotplug size, so a
// later ExtendMemfd is refused instead of replacing a mapping readers may hold.
func (u *Uffd) SealMemfd() {
	if m := u.memfd.Load(); m != nil {
		m.Seal()
	}
}

// SetSyncWP records the sandbox's write-protect delivery mode; see the field.
func (u *Uffd) SetSyncWP(v bool) {
	u.syncWP.Store(v)
}

func (u *Uffd) Prefault(ctx context.Context, offset int64, data []byte) (installed bool, e error) {
	handler, err := u.handler.WaitWithContext(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to get uffd: %w", err)
	}

	return handler.Prefault(ctx, offset, data)
}

// InstallMissing installs the pages of ranges the guest does not have from
// the memory source (userfaultfd.Userfaultfd.InstallMissing).
func (u *Uffd) InstallMissing(ctx context.Context, ranges iter.Seq[block.Range]) (int64, error) {
	handler, err := u.handler.WaitWithContext(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get uffd: %w", err)
	}

	return handler.InstallMissing(ctx, ranges)
}

func (u *Uffd) Start(ctx context.Context) error {
	lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: u.socketPath, Net: "unix"})
	if err != nil {
		return fmt.Errorf("failed listening on socket: %w", err)
	}

	u.lis = lis

	err = os.Chmod(u.socketPath, 0o777)
	if err != nil {
		closeErr := lis.Close()

		return fmt.Errorf("failed setting socket permissions: %w", errors.Join(err, closeErr))
	}

	fdExit, err := fdexit.New()
	if err != nil {
		closeErr := lis.Close()

		return fmt.Errorf("failed to create fd exit: %w", errors.Join(err, closeErr))
	}

	u.fdExit.SetValue(fdExit)

	go func() {
		ctx, span := tracer.Start(ctx, "serve uffd")
		defer span.End()

		handleErr := u.handle(ctx, fdExit)

		// If handle failed before setting the handler value, set an error to unblock
		// any waiters (e.g., prefetcher goroutines waiting on Prefault).
		if handleErr != nil {
			u.handler.SetError(handleErr)
		}
		exitErr := handleErr
		u.handshakeMu.Lock()
		stopping := u.stopping
		u.handshakeMu.Unlock()
		if stopping && (errors.Is(handleErr, net.ErrClosed) || errors.Is(handleErr, context.Canceled)) {
			exitErr = nil
		}

		// A non-nil exitErr here is a genuine userfaultfd serve failure (not an
		// expected close during stop). Surface it: without this the failure was
		// invisible in production, and it propagates through u.exit below, which
		// the resume-path lifecycle watcher turns into a sandbox stop.
		if exitErr != nil {
			u.logger.Error(ctx, "uffd serve loop failed", zap.String("socket_path", u.socketPath), zap.Error(exitErr))
		}

		closeErr := u.lis.Close()
		if errors.Is(closeErr, net.ErrClosed) {
			closeErr = nil
		}
		fdExitErr := fdExit.Close()

		u.exit.SetError(errors.Join(exitErr, closeErr, fdExitErr))

		// Close the ready channel to unblock any waiters (safe to call multiple times via Once)
		u.readyOnce.Do(func() { close(u.readyCh) })
	}()

	return nil
}

func (u *Uffd) handle(ctx context.Context, fdExit *fdexit.FdExit) error {
	err := u.lis.SetDeadline(time.Now().Add(uffdMsgListenerTimeout))
	if err != nil {
		return fmt.Errorf("failed setting listener deadline: %w", err)
	}

	conn, err := u.lis.Accept()
	if err != nil {
		return fmt.Errorf("failed accepting firecracker connection: %w", err)
	}

	unixConn := conn.(*net.UnixConn)
	u.handshakeMu.Lock()
	if u.stopping {
		u.handshakeMu.Unlock()
		_ = unixConn.Close()

		return context.Canceled
	}
	u.handshakeConn = unixConn
	u.handshakeMu.Unlock()
	defer func() {
		u.handshakeMu.Lock()
		if u.handshakeConn == unixConn {
			u.handshakeConn = nil
		}
		u.handshakeMu.Unlock()
		_ = unixConn.Close()
	}()

	regionMappingsBuf := make([]byte, regionMappingsSize)
	// Firecracker may send 1 fd (UFFD) or 2 (UFFD + memfd, on newer versions).
	fdBuf := make([]byte, syscall.CmsgSpace(2*fdSize))

	numBytesMappings, numBytesFd, msgFlags, _, readErr := unixConn.ReadMsgUnix(regionMappingsBuf, fdBuf)

	// Received rights are owned even when the body or transport is invalid.
	controlMsgs, err := syscall.ParseSocketControlMessage(fdBuf[:numBytesFd])
	if err != nil {
		return fmt.Errorf("failed parsing control messages: %w", err)
	}
	var fds []int
	defer func() {
		for _, fd := range fds {
			if fd >= 0 {
				_ = syscall.Close(fd)
			}
		}
	}()
	for _, message := range controlMsgs {
		received, err := syscall.ParseUnixRights(&message)
		if err != nil {
			return fmt.Errorf("failed parsing unix rights: %w", err)
		}
		fds = append(fds, received...)
	}
	if readErr != nil {
		return fmt.Errorf("failed to read unix msg from connection: %w", readErr)
	}
	if msgFlags&(syscall.MSG_CTRUNC|syscall.MSG_TRUNC) != 0 {
		return errors.New("truncated memory handshake")
	}
	if len(controlMsgs) != 1 || len(fds) < 1 || len(fds) > 2 {
		return fmt.Errorf("expected one control message with one or two memory descriptors, got %d messages and %d descriptors", len(controlMsgs), len(fds))
	}
	regionMappingsBuf = regionMappingsBuf[:numBytesMappings]
	var regions []memory.Region
	if err := json.Unmarshal(regionMappingsBuf, &regions); err != nil {
		return fmt.Errorf("failed parsing memory mapping data: %w", err)
	}

	m := memory.NewMapping(regions)

	// The memfile header's generation (pause/resume cycle count) tags this
	// sandbox's fault metrics so latency can be cut by snapshot chain depth.
	var generation uint64
	if h := u.memfile.Header(); h != nil && h.Metadata != nil {
		generation = h.Metadata.Generation
	}

	uffd, err := userfaultfd.NewUserfaultfdFromFd(
		uintptr(fds[0]),
		u.memfile,
		m,
		generation,
		u.logger,
	)
	if err != nil {
		return fmt.Errorf("failed to create uffd: %w", err)
	}
	fds[0] = -1 // The handler owns this descriptor after construction succeeds.

	defer func() {
		// A live CoW window reads pre-images from the memfd mmap below: cancel
		// and drain it first so no copy is in flight when the view is unmapped.
		uffd.CancelActiveCoWWindow(ctx, errors.New("uffd teardown"))

		closeErr := uffd.Close()
		if closeErr != nil {
			u.logger.Error(ctx, "failed to close uffd", zap.String("socket_path", u.socketPath), zap.Error(closeErr))
		}

		if m := u.memfd.Swap(nil); m != nil {
			if closeErr := m.Close(); closeErr != nil {
				u.logger.Error(ctx, "failed to close memfd", zap.Error(closeErr))
			}
		}
	}()

	if len(fds) > 1 {
		tail := u.memfdUnusedTail.Load()
		memfd, err := block.NewFromFdPrefix(fds[1], tail)
		fds[1] = -1 // NewFromFd consumes the descriptor even on error.
		if err != nil {
			return fmt.Errorf("failed to wrap memfd: %w", err)
		}
		if !block.ValidUnusedTail(memfd.FileBytes(), tail) {
			u.logger.Warn(ctx, "memfd unused tail does not fit the file, mapped it whole",
				zap.Int64("unused_tail_bytes", tail), zap.Int64("file_bytes", memfd.FileBytes()))
		}
		u.memfd.Store(memfd)
	}

	u.handler.SetValue(uffd)
	// Publish first: a label stored before this line lands here, one stored after it lands in SetBalloonMode.
	uffd.SetBalloonMode(userfaultfd.BalloonMode(u.balloonMode.Load()))
	uffd.SetInstallDedup(!u.installDedupOff.Load())

	u.readyOnce.Do(func() { close(u.readyCh) })

	err = uffd.Serve(
		ctx,
		fdExit,
	)
	if err != nil {
		return fmt.Errorf("failed handling uffd: %w", err)
	}

	return nil
}

func (u *Uffd) Stop() error {
	fdExit, err := u.fdExit.Result()
	if err != nil {
		return fmt.Errorf("fdExit not set or failed: %w", err)
	}

	// The exit pipe is observed only by Serve, not Accept or ReadMsgUnix.
	// Stop those owned socket operations too so Exit can join early teardown.
	u.handshakeMu.Lock()
	u.stopping = true
	conn := u.handshakeConn
	u.handshakeMu.Unlock()
	signalErr := fdExit.SignalExit()
	var connErr error
	if conn != nil {
		connErr = conn.Close()
		if errors.Is(connErr, net.ErrClosed) {
			connErr = nil
		}
	}
	listenerErr := u.lis.Close()
	if errors.Is(listenerErr, net.ErrClosed) {
		listenerErr = nil
	}

	return errors.Join(signalErr, connErr, listenerErr)
}

func (u *Uffd) Ready() chan struct{} {
	return u.readyCh
}

func (u *Uffd) Exit() *utils.ErrorOnce {
	return u.exit
}

// DiffMetadata waits for the current requests to finish and returns the dirty pages.
//
// It *MUST* be only called after the sandbox was successfully paused via API and after the snapshot endpoint was called.
//
// With useTrackerDirty set (sync-WP sandboxes only, behind the
// sync-wp-tracker-dirty kill switch) the dirty and empty sets come entirely
// from the page tracker — installs plus synchronous WP-fault promotions —
// and Firecracker's GetDirtyMemory pagemap scan is skipped. Otherwise the
// pagemap RPC stays the dirty source and the tracker view is only compared
// against it (the divergence telemetry below: the dirty_divergence metric
// and the per-pause log line), which doubles as the burn-in gate for
// enabling the tracker source: pagemap_only must be zero for sync-WP
// sandboxes, since a page only the pagemap sees dirty is a write the tracker
// missed (snapshot corruption if the RPC were dropped). Flag off is thus the
// dual-source shadow mode: both views are computed each pause and compared,
// with the pagemap staying authoritative.
func (u *Uffd) DiffMetadata(ctx context.Context, f *fc.Process, useTrackerDirty bool) (*header.DiffMetadata, error) {
	handler, err := u.handler.WaitWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get uffd: %w", err)
	}

	// Settle in-flight UFFD workers (WP resolves and the REMOVE batch
	// included) before reading the dirty set, so a Zero→Write install or a
	// pending promotion can't slip in after the readout. The vCPUs are
	// paused, so no new faults arrive after the drain.
	faulted, empty := handler.ExportPageStates()

	// The build this sandbox resumed FROM, to correlate divergence readings
	// with a template/build without a Loki join.
	var buildID string
	if u.memfile != nil {
		if h := u.memfile.Header(); h != nil && h.Metadata != nil {
			buildID = h.Metadata.BuildId.String()
		}
	}

	if useTrackerDirty {
		// Fail closed: under WP_ASYNC no WP events reach the serve loop, so
		// the tracker misses every post-install guest write — a caller bug
		// here must be a loud pause failure, not a silently corrupt snapshot.
		if !u.syncWP.Load() {
			return nil, errors.New("tracker dirty source requested for a sandbox without sync-WP fault delivery")
		}

		// The tracker state bitmaps are disjoint by invariant, so the empty
		// set (zero ∪ removed) never intersects the dirty set. Enforce it
		// anyway: downstream MergeMappings lets EMPTY win on overlap, which
		// would restore a written page as zeros — if the invariant ever
		// breaks, dirty must win (mirrors the pagemap branch below).
		empty.AndNot(faulted)

		handler.Logger().Info(ctx, "dirty source: page tracker (sync-WP)",
			zap.String("metadata_build_id", buildID),
			zap.Uint64("tracker_dirty_pages", faulted.GetCardinality()),
			zap.Uint64("tracker_empty_pages", empty.GetCardinality()))

		return &header.DiffMetadata{
			BlockSize: handler.PageSize(),
			Dirty:     faulted,
			Empty:     empty,
		}, nil
	}

	diff, err := f.DirtyMemory(ctx, handler.PageSize())
	if err != nil {
		return nil, fmt.Errorf("failed to get dirty memory: %w", err)
	}

	// Dirty-source divergence telemetry: compare the page tracker's view with
	// the pagemap readout, as burn-in evidence for the tracker source above.
	//   tracker_only: tracker Dirty, pagemap clean — should converge to zero
	//     now that MODE_WP installs are recorded Clean instead of Dirty.
	//   pagemap_only: pagemap dirty, tracker unaware — expected under WP_ASYNC
	//     (in-kernel WP clears deliver no event); must be zero under sync-WP,
	//     where every clear passes through the serve loop and promotes.
	// Gated on the sandbox's MODE, not on WPFaultsResolved() > 0: a sync-WP
	// sandbox whose WP delivery silently broke resolves zero faults and has
	// massive pagemap_only divergence — exactly the case the burn-in exists
	// to catch, and exactly the case a fault-count gate would suppress.
	// Under WP_ASYNC the pagemap diverges on every pause by design, so
	// those sandboxes stay silent.
	if u.syncWP.Load() {
		trackerOnly, pagemapOnly, pagemapDirty := divergenceCardinalities(faulted, diff.Dirty)
		dirtyDivergencePages.Record(ctx, int64(trackerOnly), dirtyDivergenceAttrs["tracker_only"])
		dirtyDivergencePages.Record(ctx, int64(pagemapOnly), dirtyDivergenceAttrs["pagemap_only"])
		dirtyDivergencePages.Record(ctx, int64(pagemapDirty), dirtyDivergenceAttrs["pagemap_dirty"])
		handler.Logger().Info(ctx, "dirty-source divergence (tracker vs pagemap)",
			zap.String("metadata_build_id", buildID),
			zap.Uint64("tracker_only_pages", trackerOnly),
			zap.Uint64("pagemap_only_pages", pagemapOnly),
			zap.Uint64("tracker_dirty_pages", faulted.GetCardinality()),
			zap.Uint64("pagemap_dirty_pages", pagemapDirty),
			zap.Int64("wp_faults_resolved", handler.WPFaultsResolved()))
	}

	// Pages that were zero-installed and later written show up in diff.Dirty —
	// via the in-kernel WP-async clear or the synchronous WP-fault resolve —
	// so dirty wins over empty for those.
	empty.AndNot(diff.Dirty)

	return &header.DiffMetadata{
		BlockSize: diff.BlockSize,
		Dirty:     diff.Dirty,
		Empty:     empty,
	}, nil
}

// PrefetchData returns page fault data for prefetch mapping.
func (u *Uffd) PrefetchData(ctx context.Context) (block.PrefetchData, error) {
	uffd, err := u.handler.WaitWithContext(ctx)
	if err != nil {
		return block.PrefetchData{}, fmt.Errorf("failed to get uffd: %w", err)
	}

	return uffd.PrefetchData(), nil
}

// Memfd returns the memfd received from Firecracker and transfers ownership to
// the caller. The uffd teardown defer will no longer close it.
func (u *Uffd) Memfd(_ context.Context) *block.Memfd {
	return u.memfd.Swap(nil)
}

// BeginCoWExport arms the dirty set for write-protection on the live UFFD
// handler and installs a CoW window capturing those pages' pause-time content
// into sink, reading pre-images from the borrowed memfd (PeekMemfd
// semantics: the running VM keeps ownership; the caller must finish or
// cancel the window before teardown closes the fd). MUST be called while the
// VM is paused.
func (u *Uffd) BeginCoWExport(_ context.Context, dirty *roaring.Bitmap, sink io.WriterAt) (*userfaultfd.CoWWindow, error) {
	handler, err := u.handler.Result()
	if err != nil {
		return nil, fmt.Errorf("%w: uffd handler not live: %w", ErrCoWExportUnsupported, err)
	}
	memfd := u.memfd.Load()
	if memfd == nil {
		return nil, fmt.Errorf("%w: no memfd from Firecracker", ErrCoWExportUnsupported)
	}

	return handler.BeginCoWExport(dirty, memfd, sink)
}

// EndCoWExport uninstalls the window if it is still the active one.
func (u *Uffd) EndCoWExport(w *userfaultfd.CoWWindow) {
	if handler, err := u.handler.Result(); err == nil {
		handler.EndCoWExport(w)
	}
}

// PeekMemfd returns the memfd without taking ownership (unlike Memfd, which
// swaps it out). The running VM keeps using it after an in-place snapshot.
func (u *Uffd) PeekMemfd(_ context.Context) *block.Memfd {
	return u.memfd.Load()
}

// MemoryUsage remains available after the handler closes, with its final total.
func (u *Uffd) MemoryUsage() (block.MemoryUsage, bool) {
	handler, err := u.handler.Result()
	if err != nil {
		return block.MemoryUsage{}, false
	}

	return handler.MemoryUsage(), true
}

var _ BalloonModeLabeler = (*Uffd)(nil)

// SetBalloonMode labels the serve metrics; it never blocks on the handler.
func (u *Uffd) SetBalloonMode(mode userfaultfd.BalloonMode) {
	u.balloonMode.Store(uint32(mode))
	if handler, err := u.handler.Result(); err == nil {
		handler.SetBalloonMode(mode)
	}
}

// SetInstallDedup applies UffdInstallDedupFlag to the handler, now or when it
// is created; it never blocks on the handler.
func (u *Uffd) SetInstallDedup(on bool) {
	u.installDedupOff.Store(!on)
	if handler, err := u.handler.Result(); err == nil {
		handler.SetInstallDedup(on)
	}
}

// ServeStats returns a cumulative snapshot of demand faults served so far, or a
// zero snapshot if the handler has not been created yet (FC has not connected).
// It never blocks.
func (u *Uffd) ServeStats() userfaultfd.ServeSnapshot {
	handler, err := u.handler.Result()
	if err != nil {
		return userfaultfd.ServeSnapshot{}
	}

	return handler.ServeStats()
}
