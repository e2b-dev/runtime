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
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (a *APIStore) PostSandboxesSandboxIDRefreshes(
	c *gin.Context,
	sandboxID string,
) {
	ctx := c.Request.Context()

	var err error
	sandboxID, err = utils.ShortID(sandboxID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid sandbox ID")

		return
	}

	telemetry.SetAttributes(ctx, telemetry.WithSandboxID(sandboxID))

	teamID := auth.MustGetTeamID(c)

	body, err := ginutils.ParseBody[api.SandboxRefreshRequest](ctx, c)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Error when parsing request: %s", err))

		telemetry.ReportCriticalError(ctx, "error when parsing request", err)

		return
	}

	var duration *time.Duration
	if body.Duration != nil {
		duration = new(time.Duration(*body.Duration) * time.Second)
	}

	if _, apiErr := a.refreshSandbox(ctx, teamID, sandboxID, duration); apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	c.Status(http.StatusNoContent)
}

// refreshSandbox extends the team's running sandbox to end duration from now
// and returns its end time, answering as POST /sandboxes/{sandboxID}/refreshes
// does: nil or a duration under the default takes the default, and the end
// time never moves earlier.
func (a *APIStore) refreshSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string, duration *time.Duration) (time.Time, *api.APIError) {
	keepAlive := sandbox.SandboxTimeoutDefault
	if duration != nil && *duration > keepAlive {
		keepAlive = *duration
	}

	sbx, apiErr := a.orchestrator.KeepAliveFor(ctx, teamID, sandboxID, keepAlive, false)
	if apiErr != nil {
		telemetry.ReportError(ctx, "error when refreshing sandbox", apiErr.Err)

		return time.Time{}, apiErr
	}

	return sbx.EndTime, nil
}
