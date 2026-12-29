//go:build linux

package rootfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// Disk owns the rootfs bytes and export state independently of any attachment.
// Its owner must stop, synchronize and join all users before exporting or closing it.
type Disk interface {
	Close() error
	ExportDiff(ctx context.Context, out *os.File) (*header.DiffMetadata, error)
}

// OverlayDisk owns writable and sealing caches, but not the template base.
type OverlayDisk struct {
	*block.Overlay

	cachePath string
	blockSize int64
	sealGen   atomic.Int64
}

func NewOverlayDisk(ctx context.Context, base block.ReadonlyDevice, cachePath string) (*OverlayDisk, error) {
	size, err := base.Size(ctx)
	if err != nil {
		return nil, fmt.Errorf("error getting device size: %w", err)
	}
	cache, err := block.NewCache(size, base.BlockSize(), cachePath, false)
	if err != nil {
		return nil, fmt.Errorf("error creating cache: %w", err)
	}

	return &OverlayDisk{Overlay: block.NewOverlay(base, cache), cachePath: cachePath, blockSize: base.BlockSize()}, nil
}

// growableDisk is a Disk whose writable layer can get a longer, zeroed tail.
type growableDisk interface {
	Size(ctx context.Context) (int64, error)
	Grow(ctx context.Context, size int64) error
	UndoGrow(size int64) error
}

var _ growableDisk = (*OverlayDisk)(nil)

func (o *OverlayDisk) ExportDiff(ctx context.Context, out *os.File) (*header.DiffMetadata, error) {
	return o.Overlay.ExportDiffInPlace(ctx, out)
}

// SwapForBackgroundSeal requires the attachment's writes to be joined first.
func (o *OverlayDisk) SwapForBackgroundSeal(ctx context.Context) (*block.Cache, error) {
	size, err := o.Size(ctx)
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

	old, err := o.Overlay.SwapCache(fresh)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("swapping cache: %w", err), fresh.Close())
	}

	return old, nil
}

func (o *OverlayDisk) FoldSealed(ctx context.Context) (*block.Cache, error) {
	return o.FoldSealing(ctx)
}
