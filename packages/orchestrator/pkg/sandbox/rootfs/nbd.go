//go:build linux

package rootfs

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type nbdMount interface {
	Open(ctx context.Context) (uint32, error)
	Flush(ctx context.Context) error
	Writeback(ctx context.Context) error
	WriteRefusals() uint64
	Resize(ctx context.Context, size int64) error
	DeviceSize() (int64, error)
	HandlerJoinTimedOut() <-chan struct{}
	CloseStage() nbd.CloseStage
	Close(ctx context.Context) error
}

// NBDAttachment closes its device and joins backing calls without closing the disk.
type NBDAttachment struct {
	mnt        nbdMount
	ready      *utils.SetOnce[string]
	openMu     sync.Mutex
	closing    bool
	cancelOpen context.CancelFunc
	closeOnce  sync.Once
	closeErr   error
}

func NewNBDAttachment(disk block.Device, pool *nbd.DevicePool, flags *featureflags.Client, lg logger.Logger, opts ...nbd.MountOption) *NBDAttachment {
	return &NBDAttachment{mnt: nbd.NewDirectPathMount(disk, pool, flags, lg, opts...), ready: utils.NewSetOnce[string]()}
}

func (a *NBDAttachment) HandlerJoinTimedOut() <-chan struct{} { return a.mnt.HandlerJoinTimedOut() }

func (a *NBDAttachment) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	a.openMu.Lock()
	if a.closing {
		a.openMu.Unlock()

		return a.ready.SetError(context.Canceled)
	}
	a.cancelOpen = cancel
	a.openMu.Unlock()
	defer func() {
		a.openMu.Lock()
		a.cancelOpen = nil
		a.openMu.Unlock()
	}()

	index, err := a.mnt.Open(ctx)
	if err != nil {
		return a.ready.SetError(fmt.Errorf("error opening overlay file: %w", err))
	}

	return a.ready.SetValue(nbd.GetDevicePath(index))
}

func (a *NBDAttachment) Path() (string, error) { return a.ready.Wait() }

func (a *NBDAttachment) PathWithContext(ctx context.Context) (string, error) {
	return a.ready.WaitWithContext(ctx)
}

func (a *NBDAttachment) Sync(ctx context.Context) error {
	return telemetry.Observe0(ctx, tracer, "sync", func(ctx context.Context) error {
		if _, err := a.ready.WaitWithContext(ctx); err != nil {
			return fmt.Errorf("failed to get cow path: %w", err)
		}
		if err := a.mnt.Flush(ctx); err != nil {
			return fmt.Errorf("%w: %w", nbd.ErrFlushFailed, err)
		}

		return nil
	})
}

func (a *NBDAttachment) Writeback(ctx context.Context) error {
	return telemetry.Observe0(ctx, tracer, "writeback", func(ctx context.Context) error {
		if _, err := a.ready.WaitWithContext(ctx); err != nil {
			return fmt.Errorf("failed to get cow path: %w", err)
		}

		return a.mnt.Writeback(ctx)
	})
}

func (a *NBDAttachment) WriteRefusals() uint64 { return a.mnt.WriteRefusals() }

// Resize grows the attached device (nbd.DirectPathMount.Resize).
func (a *NBDAttachment) Resize(ctx context.Context, size int64) error {
	if _, err := a.ready.WaitWithContext(ctx); err != nil {
		return fmt.Errorf("failed to get cow path: %w", err)
	}

	return a.mnt.Resize(ctx, size)
}

func (a *NBDAttachment) DeviceSize() (int64, error) { return a.mnt.DeviceSize() }

func (a *NBDAttachment) Close(ctx context.Context) error {
	a.closeOnce.Do(func() {
		a.openMu.Lock()
		a.closing = true
		cancelOpen := a.cancelOpen
		a.openMu.Unlock()
		if cancelOpen != nil {
			cancelOpen()
		}
		_, openErr := a.ready.Wait()
		// Close flushes the original descriptor before releasing it. A second
		// Flush here would do another fsync and buffer invalidation.
		a.closeErr = a.mnt.Close(context.WithoutCancel(ctx))
		if openErr != nil {
			a.closeErr = errors.Join(openErr, a.closeErr)
		}
	})

	return a.closeErr
}

type NBDProvider struct {
	*AttachedDisk

	overlay *block.Overlay
}

func NewNBDProvider(ctx context.Context, base block.ReadonlyDevice, cachePath string, pool *nbd.DevicePool, flags *featureflags.Client, lg logger.Logger, opts ...nbd.MountOption) (*NBDProvider, error) {
	disk, err := NewOverlayDisk(ctx, base, cachePath)
	if err != nil {
		return nil, err
	}

	return &NBDProvider{
		AttachedDisk: NewProvider(disk, NewNBDAttachment(disk, pool, flags, lg, opts...), lg),
		overlay:      disk.Overlay,
	}, nil
}

// CacheSize preserves pause admission accounting for writable and sealing caches.
func (o *NBDProvider) CacheSize(ctx context.Context) (int64, error) {
	return o.overlay.CacheSize(ctx)
}

// FillMissingFromBase copies blocks from the base into the writable cache
// where the guest has not written them (block.Overlay.FillMissingFromBase).
func (o *NBDProvider) FillMissingFromBase(ctx context.Context, blocks *roaring.Bitmap) (int64, error) {
	return telemetry.Observe1(ctx, tracer, "cow-fill-from-base", func(ctx context.Context) (int64, error) {
		return o.overlay.FillMissingFromBase(ctx, blocks)
	})
}

// UncachedBlocks counts the blocks FillMissingFromBase would still copy
// (block.Overlay.UncachedBlocks).
func (o *NBDProvider) UncachedBlocks(blocks *roaring.Bitmap) (uint64, error) {
	return o.overlay.UncachedBlocks(blocks)
}

func (o *NBDProvider) CanOpenFrozenDiff() bool {
	return o.overlay.CanOpenFrozenDiff()
}

// OpenFrozenDiff flushes pending NBD writes before capturing the overlay's dirty map.
func (o *NBDProvider) OpenFrozenDiff(ctx context.Context) (*block.FrozenRanges, *header.DiffMetadata, error) {
	unlock, err := o.lockCapture()
	if err != nil {
		return nil, nil, err
	}
	defer unlock()
	if err := o.attachment.Sync(ctx); err != nil {
		return nil, nil, fmt.Errorf("flushing paused disk: %w", err)
	}

	return o.overlay.OpenFrozenDiff()
}
