package handlers

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// timeoutOrchestrator is the slice of *orchestrator.Orchestrator the timeout
// handler consumes — an interface so the 404 branch (an already-expired
// sandbox is expected, not an error) is testable without a real orchestrator.
type timeoutOrchestrator interface {
	KeepAliveFor(ctx context.Context, teamID uuid.UUID, sandboxID string, duration time.Duration, allowShorter bool) (*sandbox.Sandbox, *api.APIError)
}

// timeoutBackend returns the timeout handler's orchestrator slice, overridable
// in tests via timeoutBackendOverride.
func (a *APIStore) timeoutBackend() timeoutOrchestrator {
	if a.timeoutBackendOverride != nil {
		return a.timeoutBackendOverride
	}

	return a.orchestrator
}

func (a *APIStore) PostSandboxesSandboxIDTimeout(
	c *gin.Context,
	sandboxID string,
) {
	ctx := c.Request.Context()

	teamID := auth.MustGetTeamID(c)

	var duration time.Duration

	body, err := ginutils.ParseBody[api.SandboxTimeoutRequest](ctx, c)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Error when parsing request: %s", err))

		telemetry.ReportCriticalError(ctx, "error when parsing request", err)

		return
	}

	if body.Timeout < 0 {
		duration = 0
	} else {
		duration = time.Duration(body.Timeout) * time.Second
	}

	if _, apiErr := a.setSandboxTimeout(ctx, teamID, sandboxID, duration); apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	c.Status(http.StatusNoContent)
}

// setSandboxTimeout sets the team's running sandbox to end timeout from now,
// capped at the sandbox's maximum lifetime, and returns the new end time,
// answering as POST /sandboxes/{sandboxID}/timeout does.
func (a *APIStore) setSandboxTimeout(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (time.Time, *api.APIError) {
	sandboxID, err := utils.ShortID(sandboxID)
	if err != nil {
		return time.Time{}, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err}
	}

	telemetry.SetAttributes(ctx, telemetry.WithSandboxID(sandboxID))

	sbx, apiErr := a.timeoutBackend().KeepAliveFor(ctx, teamID, sandboxID, timeout, true)
	if apiErr != nil {
		// A 404 is expected: SDK cleanup calls race the sandbox's own expiry,
		// so the client cannot always know it is already gone. Log it at INFO
		// without a stack trace instead of ReportError (WARN + span error),
		// which would bury real failures. Every other status still flows
		// through ReportError, so real 5xx failures stay visible.
		if apiErr.Code == http.StatusNotFound {
			logger.L().Info(ctx, "sandbox not found for timeout update", logger.WithSandboxID(sandboxID))
		} else {
			telemetry.ReportError(ctx, "error when setting timeout", apiErr.Err)
		}

		return time.Time{}, apiErr
	}

	return sbx.EndTime, nil
}
