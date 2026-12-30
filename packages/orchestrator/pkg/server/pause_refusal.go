package server

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// refuseUnsupportedFilesystemOnly answers a filesystem-only pause or
// checkpoint of a guest without a filesystem quiesce with FailedPrecondition.
// The capture Sandbox.Pause would refuse persists nothing; the refusal has to
// come before the RPC marks the sandbox stopping, or the deferred stop tears
// down a sandbox whose state was never saved.
func refuseUnsupportedFilesystemOnly(sbx *sandbox.Sandbox, filesystemOnly bool) error {
	g := sbx.Config.GuestProfile()
	if !filesystemOnly || !g.Capabilities().NoFilesystemOnlyPause {
		return nil
	}

	st := unsupportedFilesystemOnlyStatus(codes.FailedPrecondition, g, "sandbox '%s' runs a %s guest, which offers no filesystem quiesce: a filesystem-only pause is not supported", sbx.Runtime.SandboxID, g.Label())

	return st.Err()
}

// refuseLostDiskWrites refuses the capture of a disk that misses writes, as on
// a full cache volume, while the sandbox still runs: stopping it would lose
// what its disk does hold. The API keys on the detail to keep the sandbox.
func refuseLostDiskWrites(ctx context.Context, sbx *sandbox.Sandbox, checkErr error, operation string) error {
	if checkErr == nil {
		return nil
	}
	if !errors.Is(checkErr, sandbox.ErrDiskWritesLost) {
		return status.Errorf(status.FromContextError(checkErr).Code(), "sandbox '%s' cannot be persisted: %s", sbx.Runtime.SandboxID, checkErr)
	}
	sbxlogger.E(sbx).Warn(ctx, "Refusing capture: the disk could not store every write", zap.String("operation", operation), zap.Error(checkErr))

	st := status.Newf(codes.ResourceExhausted, "sandbox '%s' cannot be persisted: %s", sbx.Runtime.SandboxID, checkErr)
	if detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: sandboxtypes.PauseRefusedDiskWritesLostReason,
		Domain: sandboxtypes.PauseRefusalDomain,
	}); err == nil {
		st = detailed
	}

	return st.Err()
}

// runsOnAfterLostWrites reports whether a capture failed because the disk
// misses writes and left the guest running.
func runsOnAfterLostWrites(err error) bool {
	return errors.Is(err, sandbox.ErrDiskWritesLost) && !errors.Is(err, sandbox.ErrSandboxLost)
}

// pauseStopWait is longer than a stop needs to end a VM process that ignores SIGTERM.
const pauseStopWait = 12 * time.Second

// pauseStopped is the failure of a pause that took the sandbox and is stopping it. For a
// caller that gave time for it, it says that the sandbox ended once stopped tells that the
// VM process has exited: nothing brings back an execution whose live entry this pause took.
// A stop that fails or that takes too long proves nothing, and the API then keeps the record.
//
// Any other caller is answered at once. The deadline of its call says nothing about how
// long it can wait: the API lets a pause run on for longer than the request behind it.
func (s *Server) pauseStopped(ctx context.Context, in *orchestrator.SandboxPauseRequest, begun time.Time, stopped <-chan error, format string, args ...any) error {
	st := status.Newf(codes.Internal, format, args...)
	if in.GetConfirmEndWithinMs() <= 0 {
		return st.Err()
	}
	waitCtx, cancelReply := s.pauseWaitCtx(ctx)
	defer cancelReply()
	// The least is taken in milliseconds: the caller's number can be too large for a duration.
	left := min(in.GetConfirmEndWithinMs()-time.Since(begun).Milliseconds(), pauseStopWait.Milliseconds())
	waitCtx, cancel := context.WithTimeout(waitCtx, time.Duration(left)*time.Millisecond)
	defer cancel()

	select {
	case err := <-stopped:
		if err != nil {
			return st.Err()
		}
	case <-waitCtx.Done():
		return st.Err()
	}
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{Reason: sandboxtypes.PauseEndedReason, Domain: sandboxtypes.PauseRefusalDomain})
	if err != nil {
		return st.Err()
	}

	return detailed.Err()
}

// autoPauseRefusal refuses a sandbox whose timeout auto-pause is to persist
// only the filesystem when its guest offers no filesystem quiesce: the sweep
// could never take the capture the sandbox was created for, and a memory
// capture in its place would keep what the policy drops. A resume is refused
// the same way, since the policy travels with its snapshot; a resume that
// turns auto-pause off is not, since the snapshot kind then decides nothing.
// The refusal carries the pause refusal's detail and the create-refused
// detail: every node that claims the profile answers the same.
func autoPauseRefusal(ctx context.Context, profile guest.Profile, config *orchestrator.SandboxConfig) error {
	if !config.GetAutoPause() || !config.GetAutoPauseFilesystemOnly() || !profile.Capabilities().NoFilesystemOnlyPause {
		return nil
	}

	st := unsupportedFilesystemOnlyStatus(codes.InvalidArgument, profile, "sandbox '%s' runs a %s guest, which offers no filesystem quiesce: a timeout auto-pause that persists only the filesystem is not supported", config.GetSandboxId(), profile.Label())

	return withCreateRefusedDetail(ctx, st)
}

// unsupportedFilesystemOnlyStatus is a refusal of a filesystem-only capture
// by a guest without the capability, with the detail the API keys on to
// restore the record instead of removing it: a status without it is read as
// today's failure.
func unsupportedFilesystemOnlyStatus(code codes.Code, g guest.Profile, format string, args ...any) *status.Status {
	st := status.Newf(code, format, args...)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason:   sandboxtypes.PauseRefusedUnsupportedReason,
		Domain:   sandboxtypes.PauseRefusalDomain,
		Metadata: map[string]string{"guest_os": g.Label(), "snapshot_kind": "filesystem_only"},
	})
	if err != nil {
		return st
	}

	return detailed
}
