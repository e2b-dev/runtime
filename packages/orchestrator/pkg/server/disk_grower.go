//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// SandboxDiskGrower is the DiskGrower of a node whose sandboxes grow their own
// disks.
type SandboxDiskGrower struct{}

// NewDiskGrower returns the DiskGrower over Sandbox.GrowDisk. With it the node
// also grows disks at a start.
func NewDiskGrower() SandboxDiskGrower { return SandboxDiskGrower{} }

func (SandboxDiskGrower) CurrentDiskSizeMB(sbx *sandbox.Sandbox) (int64, bool) {
	return sbx.DiskSizeMB()
}

func (SandboxDiskGrower) GrowLive(ctx context.Context, sbx *sandbox.Sandbox, sizeBytes int64) error {
	_, err := sbx.GrowDisk(ctx, sizeBytes)

	return liveGrowError(err)
}

// liveGrowError gives an error of Sandbox.GrowDisk the form mapDiskGrowError
// knows. Those of a closed or migrating sandbox and of a context have it.
func liveGrowError(err error) error {
	switch {
	case errors.Is(err, sandbox.ErrGrowNeedsRestart):
		return fmt.Errorf("%w: %w", ErrDiskGrowNeedsRestart, err)
	case errors.Is(err, sandbox.ErrDiskBeingCaptured):
		return fmt.Errorf("%w: %w", ErrDiskBusy, err)
	case errors.Is(err, sandbox.ErrNoDiskSpace):
		return fmt.Errorf("%w: %w", ErrDiskNoSpace, err)
	case errors.Is(err, sandbox.ErrDiskGrowthDisabled), errors.Is(err, rootfs.ErrGrowNotSupported):
		return status.Error(codes.Unimplemented, err.Error())
	case errors.Is(err, rootfs.ErrInvalidSize):
		return status.Error(codes.InvalidArgument, err.Error())
	}

	return err
}

// startDiskBytes is the size the root disk grows to before the start req asks
// for, 0 when it stays as it is.
func (s *Server) startDiskBytes(ctx context.Context, req *orchestrator.SandboxCreateRequest) (int64, error) {
	if req.GrowDiskToMb == nil { //nolint:protogetter // nil tells an absent size from an impossible one.
		return 0, nil
	}
	if s.diskGrower == nil {
		return 0, createRefused(ctx, codes.FailedPrecondition, "this node cannot grow a sandbox's disk when it starts")
	}
	sizeMB := req.GetGrowDiskToMb()
	if sizeMB <= 0 || sizeMB > maxDiskSizeMB {
		return 0, createRefused(ctx, codes.InvalidArgument, "disk size %d MiB is out of range", sizeMB)
	}

	return sizeMB << 20, nil
}

// startGrowRefusal is the answer to a start whose disk cannot grow, or nil when
// err is something else.
func startGrowRefusal(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, sandbox.ErrNoGrowTurn):
		// Only this node has to be drained.
		telemetry.ReportError(ctx, "create refused: no turn for the larger disk", err)

		return status.Error(codes.FailedPrecondition, "this node starts no sandbox with a larger disk: tools of earlier starts did not end")
	case errors.Is(err, sandbox.ErrNoDiskSpace):
		// Another node may have room. Not ResourceExhausted, which placement
		// tries again on this node for as long as the start may take.
		telemetry.ReportError(ctx, "create refused: no space for the larger disk", err)

		return status.Error(codes.FailedPrecondition, "this node cannot hold the larger disk of the sandbox")
	case errors.Is(err, rootfs.ErrShrink), errors.Is(err, rootfs.ErrInvalidSize):
		return createRefused(ctx, codes.InvalidArgument, "%s", err)
	case errors.Is(err, sandbox.ErrDiskGrowthDisabled):
		// The flag can be on for some nodes only.
		telemetry.ReportError(ctx, "create refused: no larger disks here", err)

		return status.Error(codes.FailedPrecondition, "growing root disks is switched off on this node")
	case errors.Is(err, sandbox.ErrGrowNeedsFilesystemSnapshot),
		errors.Is(err, rootfs.ErrGrowNotSupported):
		return createRefused(ctx, codes.FailedPrecondition, "%s", err)
	}

	return nil
}

// endedDiskSizeMB is the final size of the disk of an execution that ended, nil
// when it is not known. found is false when the node does not know the
// execution any more.
//
// The sandbox map's record is the better one, because a grow that outlived its
// sandbox still settles it. It has only the sandboxes that are listed as ended;
// for one that was stopped on request there is the size kept at its end.
func (s *Server) endedDiskSizeMB(executionID string) (sizeMB *int64, found bool) {
	now := time.Now()
	for _, e := range s.sandboxFactory.Sandboxes.EndedItems(now) {
		if e.ExecutionID == executionID {
			return knownDiskSizeMB(e), true
		}
	}
	sizeMB = s.endedDiskSizes.get(executionID, now)

	return sizeMB, sizeMB != nil
}

func knownDiskSizeMB(e sandbox.EndedSandbox) *int64 {
	if e.DiskSizeMB <= 0 {
		return nil
	}

	return &e.DiskSizeMB
}
