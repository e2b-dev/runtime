//go:build linux

package rootfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"

	"github.com/RoaringBitmap/roaring/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// CacheSize reports what the writable cache, and the sealing one while there
// is one, occupy on disk.
func (o *NBDProvider) CacheSize(ctx context.Context) (int64, error) {
	return o.overlay.CacheSize(ctx)
}

type nbdMount interface {
	Open(ctx context.Context) (uint32, error)
	Flush(ctx context.Context) error
	Close(ctx context.Context) error
}

type NBDProvider struct {
	overlay      *block.Overlay
	mnt          nbdMount
	featureFlags *featureflags.Client

	logger logger.Logger

	ready *utils.SetOnce[string]

	blockSize int64
	// cachePath is the path of the initial writable cache; fresh caches created
	// by SwapForBackgroundSeal derive a unique path from it.
	cachePath string
	sealGen   atomic.Int64

	finishedOperations chan struct{}
	devicePool         *nbd.DevicePool
}

func NewNBDProvider(ctx context.Context, rootfs block.ReadonlyDevice, cachePath string, devicePool *nbd.DevicePool, featureFlags *featureflags.Client, lg logger.Logger) (Provider, error) {
	size, err := rootfs.Size(ctx)
	if err != nil {
		return nil, fmt.Errorf("error getting device size: %w", err)
	}

	blockSize := rootfs.BlockSize()

	cache, err := block.NewCache(size, blockSize, cachePath, false)
	if err != nil {
		return nil, fmt.Errorf("error creating cache: %w", err)
	}

	overlay := block.NewOverlay(rootfs, cache)

	mnt := nbd.NewDirectPathMount(overlay, devicePool, featureFlags, lg)

	return &NBDProvider{
		mnt:                mnt,
		overlay:            overlay,
		featureFlags:       featureFlags,
		logger:             lg,
		ready:              utils.NewSetOnce[string](),
		finishedOperations: make(chan struct{}, 1),
		blockSize:          blockSize,
		cachePath:          cachePath,
		devicePool:         devicePool,
	}, nil
}

func (o *NBDProvider) Start(ctx context.Context) error {
	deviceIndex, err := o.mnt.Open(ctx)
	if err != nil {
		return o.ready.SetError(fmt.Errorf("error opening overlay file: %w", err))
	}

	return o.ready.SetValue(nbd.GetDevicePath(deviceIndex))
}

// ejectAndStopSandbox detaches the writable cache from the overlay, stops the
// sandbox and waits for the overlay device to be released, returning the ejected
// (now standalone, frozen) cache. The caller owns the returned cache and must
// Close it. Shared by the synchronous ExportDiff and the deferred
// PrepareExportDiff.
func (o *NBDProvider) ejectAndStopSandbox(
	ctx context.Context,
	closeSandbox func(ctx context.Context) error,
) (*block.Cache, error) {
	cache, err := o.overlay.EjectCache()
	if err != nil {
		return nil, fmt.Errorf("error ejecting cache: %w", err)
	}

	// the error is already logged in go routine in SandboxCreate handler
	go func() {
		err := closeSandbox(ctx)
		if err != nil {
			o.logger.Error(ctx, "error stopping sandbox on cow export", zap.Error(err))
		}
	}()

	select {
	case <-o.finishedOperations:
	case <-ctx.Done():
		// Close the cache to avoid leaking the mmaped memory. Log an error
		// if that failed
		closeErr := cache.Close()
		if closeErr != nil {
			o.logger.Warn(ctx, "error closing cache", zap.Error(closeErr))
		}

		return nil, errors.New("timeout waiting for overlay device to be released")
	}
	telemetry.ReportEvent(ctx, "sandbox stopped")

	return cache, nil
}

func (o *NBDProvider) ExportDiff(
	ctx context.Context,
	out *os.File,
	closeSandbox func(ctx context.Context) error,
) (*header.DiffMetadata, error) {
	ctx, span := tracer.Start(ctx, "cow-export")
	defer span.End()

	cache, err := o.ejectAndStopSandbox(ctx, closeSandbox)
	if err != nil {
		return nil, err
	}

	m, err := cache.ExportToDiff(ctx, out)
	if err != nil {
		// Close the cache to avoid leaking the mmaped memory. Log an error
		// if that failed
		closeErr := cache.Close()
		if closeErr != nil {
			o.logger.Warn(ctx, "error closing cache", zap.Error(closeErr))
		}

		return nil, fmt.Errorf("error exporting cache: %w", err)
	}

	telemetry.ReportEvent(ctx, "cache exported")

	err = cache.Close()
	if err != nil {
		return nil, fmt.Errorf("error closing cache: %w", err)
	}

	return m, nil
}

// PrepareExportDiff ejects the writable cache, stops the sandbox and waits for
// the overlay device to be released, then returns the frozen ejected cache
// WITHOUT reflinking it. The caller reflinks it into a diff in the background and
// Closes it, so a pause returns without paying the reflink stall.
func (o *NBDProvider) PrepareExportDiff(
	ctx context.Context,
	closeSandbox func(ctx context.Context) error,
) (*block.Cache, error) {
	ctx, span := tracer.Start(ctx, "cow-export-prepare")
	defer span.End()

	return o.ejectAndStopSandbox(ctx, closeSandbox)
}

// ExportDiffInPlace exports the NBD cache into `out` without closing/destroying
// the underlying cache, so a sandbox that resumes in place keeps running on it.
func (o *NBDProvider) ExportDiffInPlace(
	ctx context.Context,
	out *os.File,
) (*header.DiffMetadata, error) {
	ctx, span := tracer.Start(
		ctx,
		"cow-export",
		trace.WithAttributes(attribute.Bool("in_place", true)),
	)
	defer span.End()

	if err := o.sync(ctx); err != nil {
		return nil, fmt.Errorf("flushing COW device failed: %w", err)
	}

	return o.overlay.ExportDiffInPlace(ctx, out)
}

func (o *NBDProvider) CanOpenFrozenDiff() bool {
	return o.overlay.CanOpenFrozenDiff()
}

// OpenFrozenDiff flushes pending NBD writes before capturing the overlay's dirty map.
func (o *NBDProvider) OpenFrozenDiff(ctx context.Context) (*block.FrozenRanges, *header.DiffMetadata, error) {
	if err := o.sync(ctx); err != nil {
		return nil, nil, fmt.Errorf("flushing paused disk: %w", err)
	}

	return o.overlay.OpenFrozenDiff()
}

// SwapForBackgroundSeal flushes the NBD device (so all in-flight writes land in
// the current cache), then swaps a fresh empty cache onto the overlay and returns
// the previous cache. The returned cache is frozen — new guest writes go to the
// fresh cache — so the caller can reflink/export it in the background while the
// VM resumes. Only the device flush stays on the critical path; the reflink is
// deferred.
func (o *NBDProvider) SwapForBackgroundSeal(ctx context.Context) (*block.Cache, error) {
	ctx, span := tracer.Start(ctx, "cow-swap-for-seal")
	defer span.End()

	if err := o.sync(ctx); err != nil {
		return nil, fmt.Errorf("flushing COW device failed: %w", err)
	}

	size, err := o.overlay.Size(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting overlay size: %w", err)
	}

	gen := o.sealGen.Add(1)
	// The fresh live cache must keep the ".cow" SUFFIX: storage's
	// SandboxFileGlobs — the single source of truth for startup reclaim —
	// matches "rootfs-*-*.cow", and after the first fold this file is the
	// ONLY rootfs COW on disk (the fold closes and unlinks the original).
	// A "….cow.sealN" name would survive every unclean orchestrator exit
	// as an invisible, sandbox-cache-sized leak.
	freshPath := fmt.Sprintf("%s-seal%d.cow", strings.TrimSuffix(o.cachePath, ".cow"), gen)
	fresh, err := block.NewCache(size, o.blockSize, freshPath, false)
	if err != nil {
		return nil, fmt.Errorf("creating fresh cache: %w", err)
	}

	old, err := o.overlay.SwapCache(fresh)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("swapping cache: %w", err), fresh.Close())
	}

	return old, nil
}

// FoldSealed folds the sealing cache into the live writable cache and detaches it
// for closing. See block.Overlay.FoldSealing.
func (o *NBDProvider) FoldSealed(ctx context.Context) (*block.Cache, error) {
	ctx, span := tracer.Start(ctx, "cow-fold-sealed")
	defer span.End()
	_ = ctx

	return o.overlay.FoldSealing()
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

func (o *NBDProvider) Close(ctx context.Context) error {
	ctx, span := tracer.Start(ctx, "cow-close")
	defer span.End()

	var errs []error

	err := o.sync(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("error flushing cow device: %w", err))
	}

	err = o.mnt.Close(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("error closing overlay mount: %w", err))
	}

	o.finishedOperations <- struct{}{}

	err = o.overlay.Close()
	if err != nil {
		errs = append(errs, fmt.Errorf("error closing overlay cache: %w", err))
	}

	o.logger.Info(ctx, "overlay device released")

	return errors.Join(errs...)
}

func (o *NBDProvider) Path() (string, error) {
	return o.ready.Wait()
}

func (o *NBDProvider) sync(ctx context.Context) error {
	ctx, span := tracer.Start(ctx, "sync")
	defer span.End()

	if _, err := o.Path(); err != nil {
		return fmt.Errorf("failed to get cow path: %w", err)
	}

	return o.mnt.Flush(ctx)
}
