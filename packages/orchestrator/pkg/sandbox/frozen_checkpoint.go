//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/userfaultfd"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// frozenCheckpoint serves a paused guest's checkpoint from the guest's own
// memory and disk overlay, with no packed copy of either.
type frozenCheckpoint struct {
	memfd *block.Memfd
	root  *rootfs.NBDProvider
}

// FrozenCheckpointEligible reports whether a post-copy capture of the
// sandbox, taken now, can be served from the guest's own memory and disk
// overlay: it then writes neither payload to disk.
func (s *Sandbox) FrozenCheckpointEligible(ctx context.Context) bool {
	return s.frozenCheckpoint(ctx) != nil
}

// frozenCheckpoint is non-nil when both payloads can be served that way: the
// disk is an NBD overlay whose changes are all in its writable cache, the
// memory is a memfd, and the guest has no balloon. Any other guest gets
// packed files for both.
func (s *Sandbox) frozenCheckpoint(ctx context.Context) *frozenCheckpoint {
	root, ok := s.rootfs.(*rootfs.NBDProvider)
	if !ok || !root.CanOpenFrozenDiff() {
		return nil
	}
	memfd := s.memory.PeekMemfd(ctx)
	// Pausing vCPUs does not stop a balloon worker from discarding memory.
	if memfd == nil || s.ResolveBalloonMode(ctx) != userfaultfd.BalloonModeNone {
		return nil
	}

	return &frozenCheckpoint{memfd: memfd, root: root}
}

var errFrozenCheckpointIneligible = errors.New("the guest can no longer serve its checkpoint from its own memory and disk")

// choosePostCopyCapture decides, after the pause's waits, how a post-copy
// capture is served: from the guest when it is eligible now, otherwise from
// packed files. A capture admitted as frozen holds no disk for packed files,
// so it is refused instead. The choice goes on the snapshot span.
func (s *Sandbox) choosePostCopyCapture(ctx context.Context, span trace.Span, frozenAdmitted bool) (*frozenCheckpoint, error) {
	frozen := s.frozenCheckpoint(ctx)
	if frozen == nil && frozenAdmitted {
		return nil, errFrozenCheckpointIneligible
	}
	mode := "packed"
	if frozen != nil {
		mode = "frozen"
	}
	span.SetAttributes(attribute.String("snapshot.capture", mode))

	return frozen, nil
}

func (f *frozenCheckpoint) memorySnapshot(
	ctx context.Context,
	buildID uuid.UUID,
	parent *header.Header,
	meta *header.DiffMetadata,
	cleanup *Cleanup,
) (MemorySnapshot, error) {
	source, err := f.memfd.OpenFrozenRanges(meta)
	if err != nil {
		return MemorySnapshot{}, fmt.Errorf("open frozen memory: %w", err)
	}
	diff, h, err := frozenDiff(ctx, buildID, build.Memfile, parent, meta, source, cleanup)
	if err != nil {
		return MemorySnapshot{}, fmt.Errorf("prepare frozen memory diff: %w", err)
	}

	return MemorySnapshot{
		Diff:       diff,
		DiffHeader: NewResolvedDiffHeader(h),
		BlockSize:  parent.Metadata.BlockSize,
		header:     parent,
		newBytes:   meta.Dirty.GetCardinality() * uint64(meta.BlockSize),
	}, nil
}

func (f *frozenCheckpoint) rootfsSnapshot(
	ctx context.Context,
	buildID uuid.UUID,
	parent *header.Header,
	teamID string,
	cleanup *Cleanup,
) (build.Diff, *header.Header, error) {
	source, meta, err := f.root.OpenFrozenDiff(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("open frozen disk: %w", err)
	}
	recordSnapshotDiff(ctx, teamID, "rootfs", meta, parent)

	return frozenDiff(ctx, buildID, build.Rootfs, parent, meta, source, cleanup)
}

func frozenDiff(
	ctx context.Context,
	buildID uuid.UUID,
	kind build.DiffType,
	parent *header.Header,
	meta *header.DiffMetadata,
	source *block.FrozenRanges,
	cleanup *Cleanup,
) (build.Diff, *header.Header, error) {
	h, err := meta.ToDiffHeader(ctx, parent, buildID)
	if err != nil {
		if source != nil {
			err = errors.Join(err, source.Close())
		}

		return nil, nil, err
	}
	if source == nil {
		return &build.NoDiff{}, h, nil
	}
	diff, err := build.NewLocalDiffFromCache(build.GetDiffStoreKey(buildID.String(), kind), source)
	if err != nil {
		return nil, nil, errors.Join(err, source.Close())
	}
	cleanup.AddNoContext(ctx, diff.Close)

	return diff, h, nil
}

// recordPostCopyCapture puts on a post-copy capture's span how many bytes
// each payload offers. An empty payload has no size to read and offers none.
func recordPostCopyCapture(ctx context.Context, span trace.Span, memory, rootfs build.Diff) {
	memoryBytes, _ := memory.Size(ctx)
	rootfsBytes, _ := rootfs.Size(ctx)
	span.SetAttributes(
		attribute.Int64("snapshot.memory_offered_bytes", memoryBytes),
		attribute.Int64("snapshot.rootfs_offered_bytes", rootfsBytes),
	)
}
