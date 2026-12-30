//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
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
		// Another node may have room. Not ResourceExhausted: placement keeps this
		// node a candidate then, and may try it for as long as the start may take.
		// The price is one of placement's few attempts for every full node.
		telemetry.ReportError(ctx, "create refused: no space for the larger disk", err)

		return status.Error(codes.FailedPrecondition, "this node cannot hold the larger disk of the sandbox")
	case errors.Is(err, rootfs.ErrToolNotStarted):
		// Another node may run another image, so this is no refusal for good.
		telemetry.ReportError(ctx, "create refused: no tools for the larger disk", err)

		return diskToolsUnavailable().Err()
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

// diskToolsUnavailable carries the reason that the API tells its caller.
func diskToolsUnavailable() *status.Status {
	st := status.New(codes.FailedPrecondition, "this node cannot grow a sandbox's disk when it starts")
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: sandboxtypes.DiskToolsUnavailableReason,
		Domain: sandboxtypes.CreateRefusalDomain,
	})
	if err != nil {
		return st
	}

	return detailed
}

// knownSizeMB is a disk's size as the replies carry it: nil when unknown.
func knownSizeMB(sizeMB int64) *int64 {
	if sizeMB <= 0 {
		return nil
	}

	return &sizeMB
}

// diskSizeMB is the size of the captured disk as the replies carry it, nil when
// unknown. Not the sandbox's: after a checkpoint that one runs, and grows, on.
func (r *snapshotResult) diskSizeMB() *int64 {
	return knownSizeMB(r.diskSizeBytes >> 20)
}
