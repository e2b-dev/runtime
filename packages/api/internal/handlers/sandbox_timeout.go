package handlers

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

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

	sbx, apiErr := a.orchestrator.KeepAliveFor(ctx, teamID, sandboxID, timeout, true)
	if apiErr != nil {
		telemetry.ReportError(ctx, "error when setting timeout", apiErr.Err)

		return time.Time{}, apiErr
	}

	return sbx.EndTime, nil
}
