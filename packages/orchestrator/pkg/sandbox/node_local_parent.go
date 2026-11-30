//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/sync/ctxmutex"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// ErrSourceDependent refuses a snapshot of a sandbox that still reads part
// of its node-local parent from the node it came from.
var ErrSourceDependent = errors.New("the sandbox still reads its checkpoint from its previous node")

// ErrFoldInProgress refuses a fold that waited for another fold of the same
// sandbox until its context ended.
var ErrFoldInProgress = errors.New("another snapshot is folding the node-local parent")

// ErrNodeLocalParentUnsupported fails the fold of a sandbox whose rootfs or
// memory backend cannot fold a node-local parent.
var ErrNodeLocalParentUnsupported = errors.New("the sandbox cannot fold a node-local parent")

// nodeLocalParentFoldTimer measures each part of a fold. Attributes: kind
// (memory|rootfs), result (success|failure, added by TimerFactory) and, on a
// failure, interrupted: the fold's deadline or cancellation cut it short.
var nodeLocalParentFoldTimer = utils.Must(telemetry.NewTimerFactory(meter,
	"orchestrator.sandbox.snapshot.node_local_parent_fold",
	"Time to fold a node-local parent into a running sandbox before its snapshot",
	"Bytes the fold copied into guest memory or the writable disk cache",
	"Folds of a node-local parent",
))

// nodeLocalParent is the layer a sandbox was restored from when only this
// node holds it. No snapshot of the sandbox may refer to it, so the first
// snapshot folds its bytes into the sandbox (FoldNodeLocalParent).
type nodeLocalParent struct {
	buildID uuid.UUID
	// independent is set once this node holds every byte of the parent.
	independent atomic.Bool

	// foldMu serializes folds; a fold waiting for another gives up with its
	// context. The flags are atomic because the disk estimate and the no-op
	// check read them without it.
	foldMu       *ctxmutex.Mutex
	diskFolded   atomic.Bool
	memoryFolded atomic.Bool

	// refusedSince and refusedLast bound the current episode of snapshot
	// refusals: retries in which the fold neither finished nor copied
	// anything. refusalMu guards them.
	refusalMu                 sync.Mutex
	refusedSince, refusedLast time.Time
}

// memoryInstaller installs the pages of ranges the guest does not have yet
// from its memory source (uffd.Uffd.InstallMissing).
type memoryInstaller interface {
	InstallMissing(ctx context.Context, ranges iter.Seq[block.Range]) (int64, error)
}

// rootfsBaseFiller copies base blocks into the writable cache where the
// guest has not written them (rootfs.NBDProvider).
type rootfsBaseFiller interface {
	FillMissingFromBase(ctx context.Context, blocks *roaring.Bitmap) (int64, error)
	UncachedBlocks(blocks *roaring.Bitmap) (uint64, error)
}

// SetNodeLocalParent records that the sandbox was restored from buildID, a
// layer only this node holds. Call it before the sandbox is published.
// Snapshots are refused with ErrSourceDependent until the returned function
// reports that every byte of the parent is on this node.
func (s *Sandbox) SetNodeLocalParent(buildID uuid.UUID) (complete func()) {
	parent := &nodeLocalParent{buildID: buildID, foldMu: ctxmutex.NewMutex()}
	s.localParent.Store(parent)

	return func() { parent.independent.Store(true) }
}

// NodeLocalParent returns the build ID of the sandbox's node-local parent,
// and whether it has one.
func (s *Sandbox) NodeLocalParent() (uuid.UUID, bool) {
	parent := s.localParent.Load()
	if parent == nil {
		return uuid.Nil, false
	}

	return parent.buildID, true
}

// foldRefusalEpisodeGap is how long after a fold refusal a retry may arrive
// and still belong to the same episode. The API's eviction sweep asks again
// 10 s after a refusal. A caller that comes back later than this gap is not
// that sweep, and starts a new episode.
const foldRefusalEpisodeGap = 30 * time.Second

// RecordFoldRefusal records the retryable refusal, at now, of a snapshot
// request that arrived at arrived and whose own fold of the node-local parent
// did not finish. It returns when the current episode of such refusals began. An
// episode goes on while each retry arrives within foldRefusalEpisodeGap of
// the previous refusal, however long the retry's own fold then runs, and ends
// when a fold copies anything: it measures how long the fold has made no
// progress.
func (s *Sandbox) RecordFoldRefusal(arrived, now time.Time) time.Time {
	parent := s.localParent.Load()
	if parent == nil {
		return now
	}
	parent.refusalMu.Lock()
	defer parent.refusalMu.Unlock()
	if parent.refusedSince.IsZero() || arrived.After(parent.refusedLast.Add(foldRefusalEpisodeGap)) {
		parent.refusedSince = now
	}
	parent.refusedLast = now

	return parent.refusedSince
}

// SourceDependent reports whether part of the sandbox's node-local parent
// is still only on its previous node.
func (s *Sandbox) SourceDependent() bool {
	parent := s.localParent.Load()

	return parent != nil && !parent.independent.Load()
}

// NodeLocalParentDiskBytes is an upper bound on the bytes a fold still adds
// to the writable rootfs cache: the parent's blocks the cache does not hold,
// so a fold cut short is not counted again.
func (s *Sandbox) NodeLocalParentDiskBytes(ctx context.Context) (int64, error) {
	parent := s.localParent.Load()
	if parent == nil || parent.diskFolded.Load() {
		return 0, nil
	}
	rootfs, err := s.Template.Rootfs(ctx)
	if err != nil {
		return 0, err
	}
	filler, ok := s.rootfs.(rootfsBaseFiller)
	if !ok {
		return 0, ErrNodeLocalParentUnsupported
	}
	h := rootfs.Header()
	uncached, err := filler.UncachedBlocks(buildBlocks(h, parent.buildID))
	if err != nil {
		return 0, err
	}

	return int64(uncached) * int64(h.Metadata.BlockSize), nil
}

// FoldNodeLocalParent copies into the sandbox every byte it still reads from
// its node-local parent, so the next snapshot refers only to itself, zeroes
// and the parent's durable ancestors. It runs while the guest runs, before
// anything freezes, so a failure leaves the sandbox as it was, and a retry
// continues where it stopped.
//
// Disk blocks of the parent are copied into the writable cache, memory pages
// are installed into guest memory and every later memory export carries
// them. Neither overwrites what the guest wrote, zeroed or freed. Without
// withMemory, for a capture that keeps no memory, only the disk folds. It
// reports whether it had anything left to fold.
//
// reserveDisk, when not nil, is asked before a disk fold for the bytes the
// fold still adds to the writable cache, and holds them until the fold
// returns. Its error refuses the fold before it copies anything. A sandbox
// that still depends on its previous node is refused before it is asked.
// A fold that waited for another one until ctx ended fails with
// ErrFoldInProgress.
func (s *Sandbox) FoldNodeLocalParent(ctx context.Context, withMemory bool, reserveDisk func(ctx context.Context, bytes int64) (release func(), err error)) (bool, error) {
	parent := s.localParent.Load()
	if parent == nil {
		return false, nil
	}
	if !parent.independent.Load() {
		return false, ErrSourceDependent
	}
	if parent.diskFolded.Load() && (!withMemory || parent.memoryFolded.Load()) {
		return false, nil
	}

	if reserveDisk != nil {
		need, err := s.NodeLocalParentDiskBytes(ctx)
		if err != nil {
			return true, fmt.Errorf("size the node-local parent rootfs fold: %w", err)
		}
		if need > 0 {
			release, err := reserveDisk(ctx, need)
			if err != nil {
				return true, fmt.Errorf("reserve disk for the node-local parent rootfs fold: %w", err)
			}
			defer release()
		}
	}

	return true, telemetry.Observe0(ctx, tracer, "fold-node-local-parent", func(ctx context.Context) error {
		if err := parent.foldMu.LockWithContext(ctx); err != nil {
			return fmt.Errorf("%w: %w", ErrFoldInProgress, err)
		}
		defer parent.foldMu.Unlock()

		if !parent.diskFolded.Load() {
			if err := s.foldNodeLocalParentRootfs(ctx, parent); err != nil {
				return fmt.Errorf("fold the node-local parent rootfs: %w", err)
			}
			parent.diskFolded.Store(true)
		}
		if !withMemory || parent.memoryFolded.Load() {
			return nil
		}
		pages, err := s.foldNodeLocalParentMemory(ctx, parent)
		if err != nil {
			return fmt.Errorf("fold the node-local parent memory: %w", err)
		}
		s.memSealMu.Lock()
		s.localParentPages = pages
		s.memSealMu.Unlock()
		parent.memoryFolded.Store(true)

		return nil
	}, trace.WithAttributes(attribute.Bool("with_memory", withMemory)))
}

func (s *Sandbox) foldNodeLocalParentRootfs(ctx context.Context, parent *nodeLocalParent) (e error) {
	sw := nodeLocalParentFoldTimer.Begin(attribute.String("kind", "rootfs"))
	var filled int64
	defer func() { parent.recordFold(ctx, sw, filled, e) }()

	if err := s.waitForRootfsSeal(ctx); err != nil {
		return fmt.Errorf("wait for the previous rootfs seal: %w", err)
	}
	rootfs, err := s.Template.Rootfs(ctx)
	if err != nil {
		return err
	}
	filler, ok := s.rootfs.(rootfsBaseFiller)
	if !ok {
		return ErrNodeLocalParentUnsupported
	}
	filled, err = filler.FillMissingFromBase(ctx, buildBlocks(rootfs.Header(), parent.buildID))

	return err
}

// foldNodeLocalParentMemory installs the parent's pages and returns them, in
// the memfile header's blocks.
func (s *Sandbox) foldNodeLocalParentMemory(ctx context.Context, parent *nodeLocalParent) (_ *roaring.Bitmap, e error) {
	sw := nodeLocalParentFoldTimer.Begin(attribute.String("kind", "memory"))
	var installed int64
	defer func() { parent.recordFold(ctx, sw, installed, e) }()

	if err := s.waitForMemorySeal(ctx); err != nil {
		return nil, fmt.Errorf("wait for the previous memory seal: %w", err)
	}
	memfile, err := s.Template.Memfile(ctx)
	if err != nil {
		return nil, err
	}
	// A cold-booted guest, after a reboot in place, exports all of its
	// memory, so its snapshot refers to no parent memory.
	if _, coldBooted := s.memory.(*uffd.NoopMemory); coldBooted {
		return nil, nil
	}
	installer, ok := s.memory.(memoryInstaller)
	if !ok {
		return nil, ErrNodeLocalParentUnsupported
	}
	// The pages the snapshot's header will still map to the parent: it is
	// built from the durable header, never a provisional one.
	h, err := DurableHeader(ctx, memfile)
	if err != nil {
		return nil, err
	}
	pages := buildBlocks(h, parent.buildID)
	installed, err = installer.InstallMissing(ctx, block.BitsetRanges(pages, int64(h.Metadata.BlockSize)))
	if err != nil {
		return nil, err
	}

	return pages, nil
}

// recordFold records one part of a fold in the fold timer. Bytes it copied
// end the current episode of refusals: a fold that still copies is not stuck.
func (p *nodeLocalParent) recordFold(ctx context.Context, sw *telemetry.Stopwatch, bytes int64, err error) {
	if bytes > 0 {
		p.refusalMu.Lock()
		p.refusedSince = time.Time{}
		p.refusalMu.Unlock()
	}
	if err != nil {
		sw.Failure(ctx, bytes, attribute.Bool("interrupted", ctx.Err() != nil))

		return
	}
	sw.Success(ctx, bytes)
}

// DurableHeader is the header a snapshot of device parents off: the durable
// one, waiting for it while a provisional header serves.
func DurableHeader(ctx context.Context, device block.ReadonlyDevice) (*header.Header, error) {
	if dh, ok := device.(interface {
		DurableHeader(ctx context.Context) (*header.Header, error)
	}); ok {
		return dh.DurableHeader(ctx)
	}

	return device.Header(), nil
}

// buildBlocks is the set of h's blocks that map to buildID, in whole or in
// part.
func buildBlocks(h *header.Header, buildID uuid.UUID) *roaring.Bitmap {
	blocks := roaring.New()
	blockSize := h.Metadata.BlockSize
	for _, m := range h.Mapping.All() {
		if m.BuildId != buildID || m.Length == 0 {
			continue
		}
		// A mapping can be finer than the block, as dedup leaves 4 KiB
		// mappings under 2 MiB blocks: take every block it touches.
		blocks.AddRange(m.Offset/blockSize, uint64(header.BlockCeilIdx(int64(m.Offset+m.Length), int64(blockSize))))
	}

	return blocks
}
