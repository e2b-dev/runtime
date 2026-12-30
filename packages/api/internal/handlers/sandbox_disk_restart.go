package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
)

const (
	// errCodeDiskResizeRestartFailed marks a disk that a restart did not grow, or
	// not for certain. The message says what became of the sandbox.
	errCodeDiskResizeRestartFailed = "disk_resize_restart_failed"

	// diskRestartBudget bounds a restart, from the wait for the sandbox to the end
	// of its last start. It is shorter than the drain's wait.
	diskRestartBudget = 90 * time.Second

	// diskRestartWaitTimeout bounds the wait for another operation on the sandbox,
	// a checkpoint say, or on its cached snapshot, before anything is changed.
	diskRestartWaitTimeout = 10 * time.Second

	diskRestartStartTimeout = 30 * time.Second

	// diskRestartMinStartTimeout is the least a start with the larger disk is
	// tried with.
	diskRestartMinStartTimeout = 5 * time.Second

	// diskRestartRetryInterval is the wait for a node that still holds the sandbox
	// ID of the start it just gave up.
	diskRestartRetryInterval = 500 * time.Millisecond

	diskRestartProbeTimeout = time.Second

	// diskRestartAnswerMargin is kept after the budget to read what became of the
	// sandbox and to write the answer.
	diskRestartAnswerMargin = 10 * time.Second

	// diskRestartMinRequestTime is what the request must have left for a restart
	// to begin. A sandbox restarted for a caller who gave up is a surprise.
	diskRestartMinRequestTime = 20 * time.Second
)

// grownStartTimeout bounds the start with the larger disk so that its end and a
// plain resume still fit in what is left. It is zero when they would not.
func grownStartTimeout(left time.Duration) time.Duration {
	timeout := min(diskRestartStartTimeout, left-orchestrator.DiskRestartStartEnd-orchestrator.DiskRestartStartReserve)
	if timeout < diskRestartMinStartTimeout {
		return 0
	}

	return timeout
}

// plainResumeTimeout bounds the resume after a start that did not grow the disk so
// that its end fits in what is left.
func plainResumeTimeout(left time.Duration) time.Duration {
	return min(diskRestartStartTimeout, left-orchestrator.DiskRestartStartEnd)
}

// diskRestartPause makes a pause the first step of a restart.
type diskRestartPause struct {
	pauseOrchestrator

	orchestrator *orchestrator.Orchestrator
	restart      *orchestrator.DiskRestart
}

func (p diskRestartPause) RemoveSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandbox.RemoveOpts) error {
	return p.orchestrator.PauseForDiskRestart(ctx, teamID, sandboxID, opts, p.restart)
}

// growDiskWithRestart grows the disk of the run executionID, whose guest cannot do
// it while it runs: a filesystem-only pause, then a resume that grows the disk
// before the guest boots.
//
// From the pause on it runs without its caller, who would otherwise leave the
// sandbox paused by disconnecting. A start that cannot grow the disk is followed
// by a plain resume. Both resume only the snapshot this restart took.
func (a *APIStore) growDiskWithRestart(ctx context.Context, team *authtypes.Team, sandboxID, executionID string, sizeMB int64) (api.SandboxDiskResize, *api.APIError) {
	releaseWork, ok := a.orchestrator.TrackWork()
	if !ok {
		return api.SandboxDiskResize{}, &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be restarted right now because the server is shutting down, please retry", sandboxID),
			Err:       orchestrator.ErrDraining,
		}
	}
	defer releaseWork()

	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < diskRestartMinRequestTime {
		return api.SandboxDiskResize{}, &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ClientMsg: fmt.Sprintf("Sandbox '%s' could not be restarted in the time the request has left, please retry", sandboxID),
			Err:       errors.New("too little request time left for a restart"),
		}
	}
	if err := ctx.Err(); err != nil {
		return api.SandboxDiskResize{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error resizing sandbox disk", Err: err}
	}

	restart := &orchestrator.DiskRestart{ExecutionID: executionID, SizeMB: sizeMB, Until: time.Now().Add(diskRestartBudget)}
	ctx = orchestrator.WithDiskRestartCompletion(ctx)
	waitCtx, stopWaiting := context.WithTimeout(ctx, diskRestartWaitTimeout)
	defer stopWaiting()
	ctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), restart.Until)
	defer cancel()

	end, err := a.orchestrator.BeginDiskRestart(waitCtx, team.ID, sandboxID, restart.Until)
	if err != nil {
		return api.SandboxDiskResize{}, a.diskRestartPauseError(ctx, team, sandboxID, restart, waitCtx.Err(), &api.APIError{Err: err})
	}
	defer end(ctx)

	if apiErr := a.pauseSandbox(waitCtx, team.ID, sandboxID, pauseOptions{filesystemOnly: true, restart: restart}); apiErr != nil {
		if sizeMB, ok := a.diskGrownByAnother(ctx, team, sandboxID, restart, apiErr); ok {
			return api.SandboxDiskResize{DiskSizeMB: sizeMB}, nil
		}

		return api.SandboxDiskResize{}, a.diskRestartPauseError(ctx, team, sandboxID, restart, waitCtx.Err(), apiErr)
	}

	sizeMB, apiErr := a.startAfterDiskPause(ctx, team, sandboxID, restart)
	if apiErr != nil {
		return api.SandboxDiskResize{}, apiErr
	}

	return api.SandboxDiskResize{DiskSizeMB: sizeMB, Restarted: true}, nil
}

// startAfterDiskPause resumes the snapshot of the restart's pause with the larger
// disk, or else as it was, and returns the size of the grown disk.
func (a *APIStore) startAfterDiskPause(ctx context.Context, team *authtypes.Team, sandboxID string, restart *orchestrator.DiskRestart) (int64, *api.APIError) {
	growErr := &api.APIError{Err: fmt.Errorf("the pause left no time to grow the disk: %w", errNoStartTried)}
	if timeout := grownStartTimeout(time.Until(restart.Until)); timeout > 0 {
		var sbx sandbox.Sandbox
		sbx, growErr = a.startFromDiskPause(ctx, timeout, team, sandboxID, restart, orchestrator.WithDiskSizeMB(restart.SizeMB))
		if growErr == nil {
			if orchestrator.DiskGrownTo(sbx, restart.SizeMB) {
				return sbx.TotalDiskSizeMB, nil
			}

			return 0, diskRestartFailed(
				fmt.Sprintf("Sandbox '%s' was restarted, but its node did not confirm the larger disk: its size could not be confirmed", sandboxID),
				fmt.Errorf("node '%s' did not confirm the disk size", sbx.NodeID))
		}
		if apiErr := diskRestartTakenOver(sandboxID, growErr); apiErr != nil {
			return 0, apiErr
		}
	}
	logger.L().Error(ctx, "Sandbox paused to grow its disk could not start with the larger one", zap.Error(growErr.Err), logger.WithSandboxID(sandboxID))

	resumeErr := a.resumeAfterDiskPause(ctx, team, sandboxID, restart)
	if resumeErr == nil {
		if orchestrator.DiskToolsUnavailable(growErr.Err) {
			return 0, diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' could not be grown during the restart, because the node selected for it could not run the required tools. The sandbox was restarted with the disk size it had", sandboxID), growErr.Err)
		}

		return 0, diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' did not grow: it was restarted with the disk size it had", sandboxID), growErr.Err)
	}
	if apiErr := diskRestartTakenOver(sandboxID, resumeErr); apiErr != nil {
		return 0, apiErr
	}
	err := errors.Join(growErr.Err, resumeErr.Err)
	logger.L().Error(ctx, "Sandbox not resumed after a failed disk grow", zap.Error(err), logger.WithSandboxID(sandboxID))
	if startLeftNothing(growErr) && startLeftNothing(resumeErr) && a.pausedByDiskRestart(ctx, team, sandboxID, restart) {
		return 0, diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' did not grow: it is paused with its files kept; resume it to use it again", sandboxID), err)
	}

	return 0, diskRestartFailed(fmt.Sprintf("Sandbox '%s' was paused to grow its disk, and whether it runs again could not be confirmed; its files are kept", sandboxID), err)
}

// resumeAfterDiskPause is the plain resume. The node of the start before it answers
// that the sandbox exists until it has cleaned up.
func (a *APIStore) resumeAfterDiskPause(ctx context.Context, team *authtypes.Team, sandboxID string, restart *orchestrator.DiskRestart) *api.APIError {
	for {
		timeout := plainResumeTimeout(time.Until(restart.Until))
		if timeout <= 0 {
			return &api.APIError{Err: fmt.Errorf("no time left to resume the sandbox: %w", errNoStartTried)}
		}
		_, apiErr := a.startFromDiskPause(ctx, timeout, team, sandboxID, restart)
		if apiErr == nil || timeout <= diskRestartRetryInterval || !heldByItsNode(apiErr.Err) {
			return apiErr
		}
		time.Sleep(diskRestartRetryInterval)
	}
}

func heldByItsNode(err error) bool {
	createErr, ok := errors.AsType[placement.SandboxCreateError](err)

	return ok && status.Code(createErr.LastErr) == codes.AlreadyExists
}

func (a *APIStore) startFromDiskPause(ctx context.Context, startTimeout time.Duration, team *authtypes.Team, sandboxID string, restart *orchestrator.DiskRestart, options ...orchestrator.CreateOption) (sandbox.Sandbox, *api.APIError) {
	ctx, cancel := context.WithTimeout(orchestrator.WithMemoryRoute(ctx, orchestrator.MemoryRouteResume), startTimeout)
	defer cancel()

	return a.startSandboxInternal(ctx, sandboxID, restart.Timeout, team, a.resumeSandboxDataFrom(a.snapshotCache.GetUncached, sandboxID, nil, nil), &http.Header{}, true, false, nil,
		append(options, orchestrator.FromBuild(restart.BuildID))...)
}

// diskRestartTakenOver answers for a start that failed because the sandbox is no
// longer the restart's: another request started, paused or deleted it. It is nil
// for any other failure.
func diskRestartTakenOver(sandboxID string, startErr *api.APIError) *api.APIError {
	switch {
	case startErr.ErrorCode == orchestrator.ErrCodeStartInFlight:
		return &api.APIError{
			Code:      http.StatusConflict,
			ErrorCode: orchestrator.ErrCodeStartInFlight,
			ClientMsg: fmt.Sprintf("A start of sandbox '%s' is still in progress, and its disk may not have grown; send the resize again once it runs", sandboxID),
			Err:       startErr.Err,
		}
	case startErr.ErrorCode == orchestrator.ErrCodeSandboxNotRunning:
		return startErr
	case pausedSandboxDeleted(startErr):
		return &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(sandboxID), Err: startErr.Err}
	}

	return nil
}

var errNoStartTried = errors.New("no start was tried")

// startLeftNothing reports whether a failed start is known to have left no VM: no
// node was asked, or the one that was asked refused. A start whose answer was lost
// may run on, and only its node knows.
func startLeftNothing(startErr *api.APIError) bool {
	if errors.Is(startErr.Err, errNoStartTried) || startErr.Code == http.StatusTooManyRequests {
		return true
	}
	if _, ok := errors.AsType[placement.NoNodesAvailableError](startErr.Err); ok {
		return true
	}
	createErr, ok := errors.AsType[placement.SandboxCreateError](startErr.Err)
	if !ok || createErr.Attempts > 1 {
		return false
	}
	switch status.Code(createErr.LastErr) {
	case codes.Unknown, codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.AlreadyExists:
		return false
	default:
		return true
	}
}

// pausedByDiskRestart reports whether the sandbox is seen to be paused with the
// snapshot of the restart. Pending starts are looked at first: one that ended by
// then left a running record, or a snapshot of its own when it was paused since.
func (a *APIStore) pausedByDiskRestart(ctx context.Context, team *authtypes.Team, sandboxID string, restart *orchestrator.DiskRestart) bool {
	probeCtx, cancel := context.WithTimeout(ctx, diskRestartProbeTimeout)
	defer cancel()
	if err := a.orchestrator.NoStartPending(probeCtx, team.ID, sandboxID); err != nil {
		return false
	}
	if _, err := a.pauseBackend().GetSandbox(ctx, team.ID, sandboxID); !errors.Is(err, sandbox.ErrNotFound) {
		return false
	}
	snapshot, err := a.snapshotCache.GetUncached(ctx, sandboxID)

	return err == nil && snapshot.EnvBuild.ID == restart.BuildID
}

// diskGrownByAnother returns the size of a disk that another request grew since
// the node asked for this restart, in the same run or by a restart of its own.
func (a *APIStore) diskGrownByAnother(ctx context.Context, team *authtypes.Team, sandboxID string, restart *orchestrator.DiskRestart, pauseErr *api.APIError) (int64, bool) {
	if errors.Is(pauseErr.Err, orchestrator.ErrDiskAlreadyGrown) {
		return restart.GrownMB, true
	}
	if !errors.Is(pauseErr.Err, orchestrator.ErrExecutionChanged) {
		return 0, false
	}
	sbx, err := a.pauseBackend().GetSandbox(ctx, team.ID, sandboxID)

	return sbx.TotalDiskSizeMB, err == nil && sbx.State == sandbox.StateRunning && orchestrator.DiskGrownTo(sbx, restart.SizeMB)
}

// pausedSandboxDeleted reports whether a start failed because the sandbox was
// deleted while it was paused.
func pausedSandboxDeleted(apiErr *api.APIError) bool {
	return apiErr.Code == http.StatusNotFound || errors.Is(apiErr.Err, sandbox.ErrSandboxKilled) || errors.Is(apiErr.Err, snapshotcache.ErrSnapshotNotFound)
}

func diskRestartResumedByAnother(sandboxID string, err error) *api.APIError {
	return &api.APIError{
		Code:      http.StatusConflict,
		ErrorCode: orchestrator.ErrCodeStartInFlight,
		ClientMsg: fmt.Sprintf("Another request resumed sandbox '%s' before its disk could grow; send the resize again once it runs", sandboxID),
		Err:       err,
	}
}

// pauseLeftItRunning says why a pause was refused that left the sandbox running, and
// whether the resize can pass when it is sent again.
func pauseLeftItRunning(err error) (reason string, passes, ok bool) {
	switch {
	case errors.Is(err, orchestrator.PauseUnsupportedError{}):
		return "it needs a restart, and the sandbox's guest cannot be restarted without its memory", false, true
	case errors.Is(err, orchestrator.PauseRefusedEnvdUnresponsiveError{}):
		return "it needs a restart, and the sandbox's guest agent is not responding", true, true
	case errors.Is(err, orchestrator.PauseRefusedCheckpointInProgressError{}):
		return "it needs a restart, and the sandbox is being snapshotted", true, true
	case errors.Is(err, orchestrator.PauseRefusedDiskWritesLostError{}):
		return "it needs a restart, and the sandbox's node could not store every write of its disk", false, true
	case errors.Is(err, orchestrator.PauseQueueExhaustedError{}):
		return "it needs a restart, and the sandbox's node is busy", true, true
	case errors.As(err, new(pauseRateLimitedError)):
		return "it needs a restart, and the sandbox was paused too often in a short time", true, true
	case errors.Is(err, orchestrator.ErrDiskRestartTooLate):
		return "too little time was left for the restart", true, true
	case errors.Is(err, orchestrator.ErrDiskRestartNotPaused) && dberrors.IsForeignKeyViolation(err):
		return "it needs a restart, and the sandbox's base template no longer exists", false, true
	case errors.Is(err, orchestrator.ErrDiskRestartNotPaused):
		return "it needs a restart, and pausing the sandbox for it failed", true, true
	}

	return "", false, false
}

func diskRestartFailed(message string, err error) *api.APIError {
	return &api.APIError{
		Code:      http.StatusServiceUnavailable,
		ErrorCode: errCodeDiskResizeRestartFailed,
		ClientMsg: message,
		Err:       err,
		Retryable: apierrors.NoRetry,
	}
}

// diskRestartPauseError answers for a pause that did not happen. waitErr is set
// when the wait for the sandbox ended. A pause's 409 is a sandbox that is no
// longer running. The record is gone after a failed pause only when the node said
// that the sandbox had ended.
func (a *APIStore) diskRestartPauseError(ctx context.Context, team *authtypes.Team, sandboxID string, restart *orchestrator.DiskRestart, waitErr error, pauseErr *api.APIError) *api.APIError {
	switch {
	case errors.Is(pauseErr.Err, orchestrator.ErrExecutionChanged):
		if _, err := a.pauseBackend().GetSandbox(ctx, team.ID, sandboxID); errors.Is(err, sandbox.ErrNotFound) {
			return &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(sandboxID), Err: err}
		}

		return diskRestartResumedByAnother(sandboxID, pauseErr.Err)
	case errors.Is(pauseErr.Err, orchestrator.ErrDiskRestartUnconfirmed):
		return diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' may not have grown: its restart was given up before a pause was confirmed, and whether it still runs could not be confirmed; ask for the sandbox before you send the resize again", sandboxID), pauseErr.Err)
	case !restart.Begun && waitErr != nil:
		return &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ClientMsg: fmt.Sprintf("Sandbox '%s' could not be restarted to grow its disk because it is busy with another operation, please retry", sandboxID),
			Err:       errors.Join(waitErr, pauseErr.Err),
		}
	case restart.Begun && pauseErr.Code == http.StatusInternalServerError && !errors.Is(pauseErr.Err, orchestrator.ErrDiskRestartNotPaused):
		if _, err := a.pauseBackend().GetSandbox(ctx, team.ID, sandboxID); errors.Is(err, sandbox.ErrNotFound) {
			// A failed pause leaves the snapshot of the pause before it.
			if _, err := a.snapshotCache.GetUncached(ctx, sandboxID); err == nil {
				return diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' did not grow: pausing it for the restart failed, and the sandbox no longer runs; resume it to go back to its last snapshot, without what changed since", sandboxID), pauseErr.Err)
			} else if !errors.Is(err, snapshotcache.ErrSnapshotNotFound) {
				return diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' did not grow: pausing it for the restart failed, and the sandbox no longer runs; whether an earlier snapshot of it can be resumed could not be confirmed", sandboxID), pauseErr.Err)
			}

			return diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' did not grow: pausing it for the restart failed, and the sandbox is no longer available", sandboxID), pauseErr.Err)
		}

		return diskRestartFailed(fmt.Sprintf("Pausing sandbox '%s' to grow its disk failed, and whether it still runs could not be confirmed", sandboxID), pauseErr.Err)
	case errors.Is(pauseErr.Err, orchestrator.PauseRefusedGuestPoweredOffError{}):
		apiErr := diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' did not grow: the sandbox's guest powered off before the restart; send the resize again", sandboxID), pauseErr.Err)
		apiErr.Retryable = apierrors.UndefinedRetry

		return apiErr
	}
	if reason, passes, ok := pauseLeftItRunning(pauseErr.Err); ok {
		apiErr := diskRestartFailed(fmt.Sprintf("The disk of sandbox '%s' did not grow: %s. The sandbox runs on unchanged", sandboxID, reason), pauseErr.Err)
		if passes {
			apiErr.ClientMsg += "; send the resize again"
			apiErr.Retryable = apierrors.UndefinedRetry
		}

		return apiErr
	}
	apiErr := *pauseErr
	apiErr.ClientMsg = fmt.Sprintf("Sandbox '%s' could not be restarted to grow its disk: %s", sandboxID, pauseErr.ClientMsg)
	if apiErr.Code == http.StatusConflict {
		apiErr.ErrorCode = orchestrator.ErrCodeSandboxNotRunning
	}

	return &apiErr
}
