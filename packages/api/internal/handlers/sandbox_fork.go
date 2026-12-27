package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	typesteam "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	sharedUtils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// maxForkCount caps how many sandboxes a single fork request can create,
// bounding the parallel boots (and the result allocation) per request.
const maxForkCount = 100

type forkOrchestrator interface {
	GetSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandbox.Sandbox, error)
	CreateForkCheckpoint(ctx context.Context, teamID uuid.UUID, sandboxID string) (orchestrator.ForkCheckpoint, error)
}

func (a *APIStore) forkBackend() forkOrchestrator {
	if a.forkBackendOverride != nil {
		return a.forkBackendOverride
	}

	return a.orchestrator
}

// PostSandboxesSandboxIDFork creates one private checkpoint. Each
// child starts independently from that build with the source's settings.
func (a *APIStore) PostSandboxesSandboxIDFork(c *gin.Context, sandboxID api.SandboxID, _ api.PostSandboxesSandboxIDForkParams) {
	ctx := c.Request.Context()

	sandboxID, err := utils.ShortID(sandboxID)
	if err != nil {
		apierrors.SendAPIError(c, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Retryable: apierrors.NoRetry})

		return
	}

	span := trace.SpanFromContext(ctx)
	span.SetAttributes(telemetry.WithSandboxID(sandboxID))

	traceID := span.SpanContext().TraceID().String()
	c.Set("traceID", traceID)

	body, err := ginutils.ParseOptionalBody[api.PostSandboxesSandboxIDForkJSONRequestBody](ctx, c)
	if err != nil {
		apierrors.SendAPIError(c, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Error when parsing request: %s", err), Retryable: apierrors.NoRetry})

		return
	}

	idempotency.Execute(c, body, func() *apierrors.APIError {
		forks, apiErr := a.forkSandbox(ctx, auth.MustGetTeamInfo(c), sandboxID, body, requestHooks{header: c.Request.Header})
		if apiErr != nil {
			return apiErr
		}

		results := make([]api.SandboxForkResult, len(forks))
		for i, fork := range forks {
			if fork.err != nil {
				results[i] = api.SandboxForkResult{Error: &api.Error{Code: int32(fork.err.Code), Message: fork.err.ClientMsg}}

				continue
			}
			results[i] = api.SandboxForkResult{Sandbox: toAPISandbox(*fork.sandbox)}
		}
		c.JSON(http.StatusCreated, results)

		return nil
	})
}

// forkedSandbox is one requested fork: the sandbox it started, or the error
// that kept it from starting.
type forkedSandbox struct {
	sandbox *sandbox.Sandbox
	err     *api.APIError
}

// forkSandbox checkpoints the team's running sandbox in place and starts the
// body's count of sandboxes from that checkpoint. It answers one entry per
// requested fork, in order, or the error that refused the request before any
// fork was attempted.
func (a *APIStore) forkSandbox(ctx context.Context, teamInfo *typesteam.Team, sandboxID string, body api.PostSandboxesSandboxIDForkJSONRequestBody, request requestHooks) ([]forkedSandbox, *api.APIError) {
	teamID := teamInfo.Team.ID

	_, apiErr := validateAndParseTimeout(body.Timeout, teamInfo.Limits.MaxLengthHours)
	if apiErr != nil {
		apiErr.Retryable = apierrors.NoRetry

		return nil, apiErr
	}

	forkCount := 1
	if body.Count != nil {
		forkCount = int(*body.Count)
	}

	if forkCount < 1 {
		return nil, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: "Count must be at least 1", Retryable: apierrors.NoRetry}
	}

	if forkCount > maxForkCount {
		return nil, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Count cannot be greater than %d", maxForkCount), Retryable: apierrors.NoRetry}
	}

	if teamInfo.Limits.SandboxConcurrency == 0 {
		return nil, &apierrors.APIError{
			Code:      http.StatusTooManyRequests,
			ClientMsg: orchestrator.ParkedProjectConcurrencyMessage,
			Retryable: apierrors.NoRetry,
		}
	}

	// The original sandbox keeps running and holds one slot, so more forks
	// than the concurrency limit can never succeed.
	if int64(forkCount) >= teamInfo.Limits.SandboxConcurrency {
		return nil, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Count must be lower than the maximum number of concurrent sandboxes (%d)", teamInfo.Limits.SandboxConcurrency), Retryable: apierrors.NoRetry}
	}

	backend := a.forkBackend()

	original, err := backend.GetSandbox(ctx, teamID, sandboxID)
	if err != nil {
		if errors.Is(err, sandbox.ErrNotFound) {
			return nil, forkHandleNotRunningSandbox(ctx, a, sandboxID, teamID)
		}

		telemetry.ReportError(ctx, "error getting sandbox for fork", err, telemetry.WithSandboxID(sandboxID))

		return nil, &apierrors.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error forking sandbox", Retryable: apierrors.CanRetry}
	}

	if err := sharedUtils.CheckEnvdVersionForSnapshot(original.EnvdVersion); err != nil {
		return nil, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: err.Error(), Retryable: apierrors.NoRetry}
	}

	// Checkpoint the sandbox in place: it is briefly paused on its node,
	// snapshotted, and resumed under the same execution ID, so the original
	// keeps its ID, expiration, and concurrency slot.
	// Node refusals follow a committed fork build, so only a new request
	// may run again: they leave retry undefined, which keeps a key replay-only.
	// Untyped checkpoint errors span both sides of that write, so their
	// outcome is unknown.
	checkpoint, err := backend.CreateForkCheckpoint(ctx, teamID, sandboxID)
	var transErr *sandbox.InvalidStateTransitionError

	switch {
	case err == nil:
		// Validate the checkpoint before granting its children access.
		if checkpoint.EnvID == "" || checkpoint.ClusterID != clusters.WithClusterFallback(teamInfo.Team.ClusterID) ||
			checkpoint.Build == nil || checkpoint.Build.ID != checkpoint.BuildID ||
			checkpoint.Build.EnvID == nil || *checkpoint.Build.EnvID != checkpoint.EnvID ||
			checkpoint.Build.TeamID == nil || *checkpoint.Build.TeamID != teamID {
			return nil, &apierrors.APIError{Code: http.StatusInternalServerError, ClientMsg: "Invalid fork checkpoint"}
		}
	// The sandbox was ended and nothing was written. Before the not-found
	// case, whose snapshot lookup may still answer that it is paused.
	case errors.Is(err, orchestrator.ErrSandboxDeleted):
		return nil, &apierrors.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxDeletedMsg(sandboxID), Retryable: apierrors.NoRetry}
	case errors.Is(err, sandbox.ErrNotFound):
		return nil, forkHandleNotRunningSandbox(ctx, a, sandboxID, teamID)
	case errors.As(err, &transErr):
		return nil, &apierrors.APIError{Code: http.StatusConflict, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked while in '%s' state", sandboxID, transErr.CurrentState), Retryable: apierrors.NoRetry}
	// The hold and the lost lock both precede any fork write.
	case errors.Is(err, sandbox.ErrLifecycleHeld), errors.Is(err, sandbox.ErrLockLost):
		return nil, &apierrors.APIError{Code: http.StatusConflict, ClientMsg: utils.SandboxLifecycleHeldMsg(sandboxID), Retryable: apierrors.CanRetry}
	// The sandbox is back in Running; the checkpoint that refused this one
	// ends on its own, so a new request can succeed.
	case errors.Is(err, orchestrator.PauseRefusedCheckpointInProgressError{}):
		return nil, &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now because it is being snapshotted, please retry", sandboxID), Retryable: apierrors.UndefinedRetry}
	// The node left the VM running, so a new request can succeed once the
	// guest agent answers again.
	case errors.Is(err, orchestrator.PauseRefusedEnvdUnresponsiveError{}):
		return nil, &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now because the sandbox guest agent is not responding, please retry", sandboxID), Retryable: apierrors.UndefinedRetry}
	// The sandbox is back to Running; the node refused the checkpoint for this guest.
	case errors.Is(err, orchestrator.PauseUnsupportedError{}):
		return nil, &apierrors.APIError{Code: http.StatusConflict, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked: its guest does not support the checkpoint", sandboxID), Retryable: apierrors.NoRetry}
	// The sandbox is back to Running. No "please retry": the refusal lasts
	// until the guest writes the lost data again.
	case errors.Is(err, orchestrator.PauseRefusedDiskWritesLostError{}):
		return nil, &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked: its node could not store every write of its disk; the sandbox keeps running", sandboxID), Retryable: apierrors.UndefinedRetry}
	case errors.Is(err, orchestrator.PauseQueueExhaustedError{}):
		return nil, &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now because its node is busy, please retry", sandboxID), Retryable: apierrors.UndefinedRetry}
	// The sandbox is untouched: another replica, or a retry here, can fork it.
	case errors.Is(err, orchestrator.ErrDraining):
		return nil, &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now, please retry", sandboxID), Retryable: apierrors.CanRetry}
	default:
		telemetry.ReportError(ctx, "error checkpointing sandbox for fork", err, telemetry.WithSandboxID(sandboxID))

		return nil, &apierrors.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error forking sandbox", Retryable: apierrors.UndefinedRetry}
	}

	sbxlogger.E(original.LoggerMetadata()).Debug(ctx, "Creating forked sandboxes from checkpoint", zap.Int("count", forkCount))

	source := sandboxSource{
		envID:      checkpoint.EnvID,
		build:      checkpoint.Build,
		forkConfig: &checkpoint.Config,
	}
	params := createSandboxParams{
		NewSandbox: api.NewSandbox{Timeout: body.Timeout},
		request:    request,
	}
	forks := make([]forkedSandbox, forkCount)

	wg := errgroup.Group{}
	for i := range forkCount {
		wg.Go(func() error {
			forkedSbx, createErr := a.startSandboxFromBuild(ctx, teamInfo, params, source)
			if createErr != nil {
				telemetry.ReportError(ctx, "error creating forked sandbox", createErr.Err, telemetry.WithSandboxID(sandboxID))
				forks[i] = forkedSandbox{err: createErr}

				//nolint:nilerr // per-fork errors are reported in the result entry, not propagated
				return nil
			}

			forks[i] = forkedSandbox{sandbox: forkedSbx}

			return nil
		})
	}
	_ = wg.Wait()

	started, nodes := forkOutcome(forks)
	telemetry.SetAttributes(ctx,
		attribute.Int("fork.count", forkCount),
		attribute.Int("fork.started", started),
		attribute.Int("fork.failed", forkCount-started),
		attribute.Int("fork.nodes", nodes),
	)
	logger.L().Info(ctx, "Forked sandbox",
		logger.WithSandboxID(sandboxID),
		logger.WithTeamID(teamID.String()),
		logger.WithTemplateID(original.TemplateID),
		zap.Int("fork_count", forkCount),
		zap.Int("fork_started", started),
		zap.Int("fork_failed", forkCount-started),
		zap.Int("fork_nodes", nodes),
	)

	return forks, nil
}

// forkOutcome counts the forks that started and the distinct nodes they
// started on.
func forkOutcome(forks []forkedSandbox) (started, nodes int) {
	seen := make(map[string]struct{}, len(forks))
	for _, fork := range forks {
		if fork.sandbox == nil {
			continue
		}

		started++
		seen[fork.sandbox.NodeID] = struct{}{}
	}

	return started, len(seen)
}

// forkHandleNotRunningSandbox classifies a fork request for a sandbox that is
// not running: 409 if it is paused (a snapshot exists), 404 otherwise. Both
// are final; a failed snapshot lookup wrote nothing, so it permits a retry.
func forkHandleNotRunningSandbox(ctx context.Context, a *APIStore, sandboxID string, teamID uuid.UUID) *apierrors.APIError {
	apiErr := pauseHandleNotRunningSandbox(ctx, a.snapshotCache, sandboxID, teamID)
	switch apiErr.Code {
	case http.StatusConflict:
		apiErr.ClientMsg = fmt.Sprintf("Sandbox '%s' is paused and cannot be forked; resume it first", sandboxID)
		apiErr.Retryable = apierrors.NoRetry
	case http.StatusInternalServerError:
		apiErr.ClientMsg = "Error forking sandbox"
		apiErr.Retryable = apierrors.CanRetry
	default:
		apiErr.Retryable = apierrors.NoRetry
	}

	return &apiErr
}
