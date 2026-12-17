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
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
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
	CheckpointSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string) error
}

func (a *APIStore) forkBackend() forkOrchestrator {
	if a.forkBackendOverride != nil {
		return a.forkBackendOverride
	}

	return a.orchestrator
}

// PostSandboxesSandboxIDFork forks a running sandbox: it checkpoints the
// sandbox in place (snapshot it and resume it on its node, so the original
// keeps running with its ID and expiration untouched) and creates count new
// sandboxes from that snapshot under fresh IDs. A fork starts as a new sandbox,
// not a resume, so placement spreads the forks across the cluster instead of
// pinning every one to the original's node. Each fork succeeds or fails
// independently: the response carries one result per requested fork, holding
// either the created sandbox or the error that prevented it from starting.
func (a *APIStore) PostSandboxesSandboxIDFork(c *gin.Context, sandboxID api.SandboxID, _ api.PostSandboxesSandboxIDForkParams) {
	ctx := orchestrator.WithMemoryRoute(c.Request.Context(), orchestrator.MemoryRouteFork)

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
		teamInfo := auth.MustGetTeamInfo(c)
		teamID := teamInfo.Team.ID

		forkTimeout, apiErr := validateAndParseTimeout(body.Timeout, teamInfo.Limits.MaxLengthHours)
		if apiErr != nil {
			apiErr.Retryable = apierrors.NoRetry

			return apiErr
		}

		forkCount := 1
		if body.Count != nil {
			forkCount = int(*body.Count)
		}

		if forkCount < 1 {
			return &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: "Count must be at least 1", Retryable: apierrors.NoRetry}
		}

		if forkCount > maxForkCount {
			return &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Count cannot be greater than %d", maxForkCount), Retryable: apierrors.NoRetry}
		}

		if teamInfo.Limits.SandboxConcurrency == 0 {
			return &apierrors.APIError{
				Code:      http.StatusTooManyRequests,
				ClientMsg: orchestrator.ParkedProjectConcurrencyMessage,
				Retryable: apierrors.NoRetry,
			}
		}

		// The original sandbox keeps running and holds one slot, so more forks
		// than the concurrency limit can never succeed.
		if int64(forkCount) >= teamInfo.Limits.SandboxConcurrency {
			return &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Count must be lower than the maximum number of concurrent sandboxes (%d)", teamInfo.Limits.SandboxConcurrency), Retryable: apierrors.NoRetry}
		}

		backend := a.forkBackend()

		original, err := backend.GetSandbox(ctx, teamID, sandboxID)
		if err != nil {
			if errors.Is(err, sandbox.ErrNotFound) {
				return forkHandleNotRunningSandbox(ctx, a, sandboxID, teamID)
			}

			telemetry.ReportError(ctx, "error getting sandbox for fork", err, telemetry.WithSandboxID(sandboxID))

			return &apierrors.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error forking sandbox", Retryable: apierrors.CanRetry}
		}

		if err := sharedUtils.CheckEnvdVersionForSnapshot(original.EnvdVersion); err != nil {
			return &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: err.Error(), Retryable: apierrors.NoRetry}
		}

		// Checkpoint the sandbox in place: it is briefly paused on its node,
		// snapshotted, and resumed under the same execution ID, so the original
		// keeps its ID, expiration, and concurrency slot.
		// Node refusals follow a committed snapshot build, so only a new request
		// may run again: they leave retry undefined, which keeps a key replay-only.
		// Untyped checkpoint errors span both sides of that write, so their
		// outcome is unknown.
		err = backend.CheckpointSandbox(ctx, teamID, sandboxID)
		var transErr *sandbox.InvalidStateTransitionError

		switch {
		case err == nil:
		case errors.Is(err, sandbox.ErrNotFound):
			return forkHandleNotRunningSandbox(ctx, a, sandboxID, teamID)
		case errors.As(err, &transErr):
			return &apierrors.APIError{Code: http.StatusConflict, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked while in '%s' state", sandboxID, transErr.CurrentState), Retryable: apierrors.NoRetry}
		// The hold and the lost lock both precede any snapshot write.
		case errors.Is(err, sandbox.ErrLifecycleHeld), errors.Is(err, sandbox.ErrLockLost):
			return &apierrors.APIError{Code: http.StatusConflict, ClientMsg: utils.SandboxLifecycleHeldMsg(sandboxID), Retryable: apierrors.CanRetry}
		// The sandbox is back in Running; the checkpoint that refused this one
		// ends on its own, so a new request can succeed.
		case errors.Is(err, orchestrator.PauseRefusedCheckpointInProgressError{}):
			return &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now because it is being snapshotted, please retry", sandboxID), Retryable: apierrors.UndefinedRetry}
		// The node left the VM running, so a new request can succeed once the
		// guest agent answers again.
		case errors.Is(err, orchestrator.PauseRefusedEnvdUnresponsiveError{}):
			return &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now because the sandbox guest agent is not responding, please retry", sandboxID), Retryable: apierrors.UndefinedRetry}
		// The sandbox is back to Running; the node refused the checkpoint for this guest.
		case errors.Is(err, orchestrator.PauseUnsupportedError{}):
			return &apierrors.APIError{Code: http.StatusConflict, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked: its guest does not support the checkpoint", sandboxID), Retryable: apierrors.NoRetry}
		case errors.Is(err, orchestrator.PauseQueueExhaustedError{}):
			return &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now because its node is busy, please retry", sandboxID), Retryable: apierrors.UndefinedRetry}
		// The sandbox is untouched: another replica, or a retry here, can fork it.
		case errors.Is(err, orchestrator.ErrDraining):
			return &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: fmt.Sprintf("Sandbox '%s' cannot be forked right now, please retry", sandboxID), Retryable: apierrors.CanRetry}
		default:
			telemetry.ReportError(ctx, "error checkpointing sandbox for fork", err, telemetry.WithSandboxID(sandboxID))

			return &apierrors.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error forking sandbox", Retryable: apierrors.UndefinedRetry}
		}

		sbxlogger.E(original.LoggerMetadata()).Debug(ctx, "Creating forked sandboxes from snapshot", zap.Int("count", forkCount))

		// All forks boot in parallel from the same immutable snapshot, each
		// succeeding or failing independently.
		results := make([]api.SandboxForkResult, forkCount)
		forkNodeIDs := make([]string, forkCount)

		wg := errgroup.Group{}
		for i := range forkCount {
			wg.Go(func() error {
				forkedSandboxID := InstanceIDPrefix + id.Generate()

				forkedSbx, createErr := a.startSandboxInternal(
					ctx,
					forkedSandboxID,
					forkTimeout,
					teamInfo,
					a.buildResumeSandboxDataFromSnapshot(sandboxID, forkedSandboxID, nil, nil),
					&c.Request.Header,
					false, // isResume
					false,
					nil, // mcp
				)
				if createErr != nil {
					telemetry.ReportError(ctx, "error creating forked sandbox", createErr.Err, telemetry.WithSandboxID(forkedSandboxID))
					results[i] = api.SandboxForkResult{Error: &api.Error{Code: int32(createErr.Code), Message: createErr.ClientMsg}}

					//nolint:nilerr // per-fork errors are reported in the result entry, not propagated
					return nil
				}

				results[i] = api.SandboxForkResult{Sandbox: toAPISandbox(forkedSbx)}
				forkNodeIDs[i] = forkedSbx.NodeID

				return nil
			})
		}
		_ = wg.Wait()

		started, nodes := forkOutcome(results, forkNodeIDs)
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

		c.JSON(http.StatusCreated, results)

		return nil
	})
}

// forkOutcome counts the forks that started and the distinct nodes they started
// on; nodeIDs is indexed like results.
func forkOutcome(results []api.SandboxForkResult, nodeIDs []string) (started, nodes int) {
	seen := make(map[string]struct{}, len(nodeIDs))
	for i, result := range results {
		if result.Sandbox == nil {
			continue
		}

		started++
		seen[nodeIDs[i]] = struct{}{}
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
