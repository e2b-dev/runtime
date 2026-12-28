//go:build linux

package rootfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Attachment exposes a disk to its users without owning the disk. Close flushes
// and joins its backing calls even on error; callers must stop external users first.
type Attachment interface {
	Start(ctx context.Context) error
	Path() (string, error)
	Sync(ctx context.Context) error
	Close(ctx context.Context) error
}

var (
	meter                     = otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs")
	errDescriptorFlushTimeout = fmt.Errorf("NBD descriptor flush timed out: %w", context.DeadlineExceeded)
	errHandlerJoinTimeout     = fmt.Errorf("rootfs handler join timed out: %w", context.DeadlineExceeded)
	errNBDOpenTimeout         = errors.New("NBD open did not stop; retaining the device and backing disk")
	errRootfsClosed           = errors.New("rootfs attachment is closed")
	exportOutcomeCounter      = utils.Must(meter.Int64Counter(
		"orchestrator.rootfs.export.outcomes",
		metric.WithDescription("Rootfs export handoffs by result and cause, including successful exports after sandbox-stop or detach-only failures."),
		metric.WithUnit("{export}"),
	))
	quarantinedNBDAttachments atomic.Int64
	_                         = utils.Must(meter.Int64ObservableGauge(
		"orchestrator.nbd.attachments.quarantined",
		metric.WithDescription("NBD attachments still being torn down after a close or export timeout."),
		metric.WithUnit("{attachment}"),
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(quarantinedNBDAttachments.Load())

			return nil
		}),
	))
)

const (
	diskAvailable uint32 = iota
	diskExportRequested
	diskRetiring
	diskExportTransferred
)

// AttachedDisk owns a disk and the attachment that exposes it to a sandbox.
// Construct it with NewProvider.
type AttachedDisk struct {
	disk       Disk
	attachment Attachment
	logger     logger.Logger

	custody      atomic.Uint32
	closeOnce    sync.Once
	closeErr     error
	detachFailed bool
	stopFailed   bool
	closed       chan struct{}
	quarantineMu sync.Mutex // Serializes counting a timeout with completing Close.
	quarantined  bool
}

// NewProvider owns disk and attachment. Start must run before Close. An export
// takes ownership of the disk while Close still retires the attachment.
func NewProvider(disk Disk, attachment Attachment, lg logger.Logger) *AttachedDisk {
	return &AttachedDisk{disk: disk, attachment: attachment, logger: lg, closed: make(chan struct{})}
}

func (p *AttachedDisk) Start(ctx context.Context) error { return p.attachment.Start(ctx) }
func (p *AttachedDisk) Path() (string, error)           { return p.attachment.Path() }

func (p *AttachedDisk) Writeback(ctx context.Context) error {
	if a, ok := p.attachment.(interface {
		Writeback(ctx context.Context) error
	}); ok {
		return a.Writeback(ctx)
	}

	return p.attachment.Sync(ctx)
}

func (p *AttachedDisk) WriteRefusals() uint64 {
	if a, ok := p.attachment.(interface{ WriteRefusals() uint64 }); ok {
		return a.WriteRefusals()
	}

	return 0
}

func (p *AttachedDisk) Close(ctx context.Context) error {
	return telemetry.Observe0(ctx, tracer, "cow-close", func(ctx context.Context) error {
		a, nbd := p.attachment.(*NBDAttachment)
		p.closeOnce.Do(func() {
			p.custody.CompareAndSwap(diskAvailable, diskRetiring)
			finish := func() { p.finishClose(context.WithoutCancel(ctx)) }
			if nbd {
				go finish()
			} else {
				finish()
			}
		})
		if nbd {
			return p.waitForNBDClose(ctx, a)
		}
		<-p.closed

		return p.closeErr
	})
}

func (p *AttachedDisk) finishClose(ctx context.Context) {
	defer func() {
		p.quarantineMu.Lock()
		defer p.quarantineMu.Unlock()
		if p.quarantined {
			quarantinedNBDAttachments.Add(-1)
		}
		close(p.closed)
	}()
	p.closeErr = p.attachment.Close(ctx)
	if !p.custody.CompareAndSwap(diskExportRequested, diskExportTransferred) {
		diskErr := p.disk.Close()
		p.closeErr = errors.Join(p.closeErr, diskErr)
		if diskErr == nil {
			p.logger.Info(ctx, "rootfs backing disk released")
		}

		return
	}
	if cleanup, ok := p.closeErr.(*nbd.DetachError); ok { //nolint:errorlint // Only a standalone detach failure permits export.
		p.logger.Warn(ctx, "NBD detach failed after flush; exporting the joined disk", zap.Error(cleanup))
		p.detachFailed = true
		p.closeErr = nil
	}
	p.logger.Info(ctx, "rootfs attachment closed; exporter retains backing disk")
}

// quarantineNBD counts a live attachment once, even if several waiters time out.
func (p *AttachedDisk) quarantineNBD() {
	p.quarantineMu.Lock()
	defer p.quarantineMu.Unlock()
	select {
	case <-p.closed:
		return
	default:
	}
	if !p.quarantined {
		p.quarantined = true
		quarantinedNBDAttachments.Add(1)
	}
}

func (p *AttachedDisk) waitForNBDClose(ctx context.Context, a *NBDAttachment) error {
	// Close cancels Open. If a backing call still prevents Open from exiting,
	// leave physical teardown to the sole owner instead of blocking cleanup.
	const openBudget = 90 * time.Second
	openCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), openBudget)
	defer cancel()
	select {
	case <-a.ready.Done:
	case <-a.HandlerJoinTimedOut():
		p.quarantineNBD()

		return errHandlerJoinTimeout
	case <-openCtx.Done():
		select {
		case <-a.ready.Done:
		default:
			p.quarantineNBD()
			p.logger.Warn(ctx, "NBD open did not stop; retaining device and backing disk")

			return errNBDOpenTimeout
		}
	}
	select {
	case <-p.closed:
		return p.closeErr
	case <-a.HandlerJoinTimedOut():
		p.quarantineNBD()

		return errHandlerJoinTimeout
	}
}

func (p *AttachedDisk) stopForExport(ctx context.Context, closeSandbox func(context.Context) error) error {
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- closeSandbox(context.WithoutCancel(ctx))
	}()
	var joinTimeout <-chan struct{}
	a, isNBD := p.attachment.(*NBDAttachment)
	if isNBD {
		joinTimeout = a.HandlerJoinTimedOut()
	}
	var err error
	select {
	case err = <-stopDone:
		if err != nil {
			p.stopFailed = true
			p.logger.Error(ctx, "sandbox cleanup failed during rootfs export", zap.Error(err))
			// Close proves whether this disk was flushed and physically joined.
			// Unrelated network/cgroup cleanup errors must not discard a safe diff.
			select {
			case <-p.closed:
				err = errors.Join(ctx.Err(), p.closeErr)
			default:
				// The callback failed without releasing the disk; export is unsafe.
			}
		} else {
			select {
			case <-p.closed:
				err = errors.Join(ctx.Err(), p.closeErr)
			case <-ctx.Done():
				err = ctx.Err()
			case <-joinTimeout:
			}
		}
	case <-ctx.Done():
		err = ctx.Err()
	case <-joinTimeout:
	}
	// Close can become ready just after the timeout. Do not export in that case either.
	select {
	case <-joinTimeout:
		err = errors.Join(err, errHandlerJoinTimeout)
	default:
	}
	if isNBD && errors.Is(err, context.DeadlineExceeded) && errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(err, errHandlerJoinTimeout) {
		switch a.mnt.CloseStage() {
		case nbd.CloseStageFlushing:
			err = errors.Join(err, errDescriptorFlushTimeout)
		case nbd.CloseStageJoining:
			err = errors.Join(err, errHandlerJoinTimeout)
		}
	}
	if errors.Is(err, errHandlerJoinTimeout) || errors.Is(err, errDescriptorFlushTimeout) {
		p.quarantineNBD()
	}
	if err != nil {
		// Abandon the export, not the backing calls. The first transition wins:
		// either Close still owns cleanup, or it already joined the attachment
		// and transferred disk ownership to this exporter.
		if p.custody.CompareAndSwap(diskExportRequested, diskRetiring) {
			return err
		}
		// The attachment has finished, but finishClose may still be recording
		// its outcome. Wait for it before releasing the disk it handed over.
		<-p.closed

		return errors.Join(err, p.disk.Close())
	}
	telemetry.ReportEvent(ctx, "sandbox stopped")

	return nil
}

func (p *AttachedDisk) unavailable() error {
	select {
	case <-p.closed:
		return errRootfsClosed
	default:
		return errors.New("rootfs close or export is already in progress")
	}
}

func (p *AttachedDisk) ExportDiff(ctx context.Context, out *os.File, closeSandbox func(context.Context) error) (*header.DiffMetadata, error) {
	return telemetry.Observe1(ctx, tracer, "cow-export", func(ctx context.Context) (_ *header.DiffMetadata, err error) {
		if !p.custody.CompareAndSwap(diskAvailable, diskExportRequested) {
			return nil, p.unavailable()
		}
		defer func() { p.recordExportOutcome(ctx, err) }()

		if err := p.stopForExport(ctx, closeSandbox); err != nil {
			return nil, err
		}
		defer func() { err = errors.Join(err, p.disk.Close()) }()
		m, err := p.disk.ExportDiff(ctx, out)
		if err != nil {
			return nil, fmt.Errorf("error exporting rootfs: %w", err)
		}
		telemetry.ReportEvent(ctx, "cache exported")

		return m, nil
	})
}

func (p *AttachedDisk) PrepareExportDiff(ctx context.Context, closeSandbox func(context.Context) error) (*block.Cache, error) {
	return telemetry.Observe1(ctx, tracer, "cow-export-prepare", func(ctx context.Context) (_ *block.Cache, err error) {
		disk, ok := p.disk.(interface{ EjectCache() (*block.Cache, error) })
		if !ok {
			return nil, ErrDeferredExportNotSupported
		}
		if !p.custody.CompareAndSwap(diskAvailable, diskExportRequested) {
			return nil, p.unavailable()
		}
		defer func() { p.recordExportOutcome(ctx, err) }()

		if err := p.stopForExport(ctx, closeSandbox); err != nil {
			return nil, err
		}
		cache, ejectErr := disk.EjectCache()
		if err := errors.Join(ejectErr, p.disk.Close()); err != nil {
			if cache != nil {
				err = errors.Join(err, cache.Close())
			}

			return nil, err
		}

		return cache, nil
	})
}

func (p *AttachedDisk) ExportDiffInPlace(ctx context.Context, out *os.File) (*header.DiffMetadata, error) {
	return telemetry.Observe1(ctx, tracer, "cow-export", func(ctx context.Context) (*header.DiffMetadata, error) {
		disk, ok := p.disk.(interface {
			ExportDiffInPlace(ctx context.Context, out *os.File) (*header.DiffMetadata, error)
		})
		if !ok {
			return nil, errors.New("direct provider does not support in-place export")
		}
		if err := p.attachment.Sync(ctx); err != nil {
			return nil, fmt.Errorf("flushing COW device failed: %w", err)
		}

		return disk.ExportDiffInPlace(ctx, out)
	}, trace.WithAttributes(attribute.Bool("in_place", true)))
}

func (p *AttachedDisk) SwapForBackgroundSeal(ctx context.Context) (*block.Cache, error) {
	return telemetry.Observe1(ctx, tracer, "cow-swap-for-seal", func(ctx context.Context) (*block.Cache, error) {
		disk, ok := p.disk.(interface {
			SwapForBackgroundSeal(ctx context.Context) (*block.Cache, error)
		})
		if !ok {
			return nil, ErrDeferredExportNotSupported
		}
		if err := p.attachment.Sync(ctx); err != nil {
			return nil, fmt.Errorf("flushing COW device failed: %w", err)
		}

		return disk.SwapForBackgroundSeal(ctx)
	})
}

func (p *AttachedDisk) FoldSealed(ctx context.Context) (*block.Cache, error) {
	return telemetry.Observe1(ctx, tracer, "cow-fold-sealed", func(ctx context.Context) (*block.Cache, error) {
		if disk, ok := p.disk.(interface {
			FoldSealed(ctx context.Context) (*block.Cache, error)
		}); ok {
			return disk.FoldSealed(ctx)
		}

		return nil, nil
	})
}

func (p *AttachedDisk) recordExportOutcome(ctx context.Context, err error) {
	result, cause := "success", "none"
	switch {
	case err != nil:
		result = "failure"
		switch {
		case errors.Is(err, errHandlerJoinTimeout):
			cause = "handler_join_timeout"
		case errors.Is(err, errDescriptorFlushTimeout):
			cause = "descriptor_flush_timeout"
		case errors.Is(err, nbd.ErrFlushFailed):
			cause = "flush_error"
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			cause = "canceled"
		default:
			cause = "other"
		}
	case p.stopFailed:
		cause = "stop_error"
	case p.detachFailed:
		cause = "detach_only"
	}
	exportOutcomeCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result), attribute.String("cause", cause)))
}
