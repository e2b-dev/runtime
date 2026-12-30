package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (a *APIStore) PutSandboxesSandboxIDDisk(c *gin.Context, sandboxID api.SandboxID) {
	ctx := c.Request.Context()

	team := auth.MustGetTeamInfo(c)
	if !a.featureFlags.BoolFlag(ctx, featureflags.SandboxDiskResizeFlag, featureflags.TeamContext(team.ID.String())) {
		a.sendAPIStoreError(c, http.StatusNotFound, "validation error: no matching operation was found")

		return
	}

	sandboxID, err := utils.ShortID(sandboxID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid sandbox ID")

		return
	}
	telemetry.SetAttributes(ctx, telemetry.WithSandboxID(sandboxID))

	body, err := ginutils.ParseBody[api.SandboxDiskResizeRequest](ctx, c)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Error when parsing request: %s", err))
		telemetry.ReportCriticalError(ctx, "error when parsing request", err)

		return
	}

	// A restart begins within the request's time and then runs on past it.
	if err := http.NewResponseController(c.Writer).SetWriteDeadline(time.Now().Add(cfg.RequestTimeout + diskRestartBudget + diskRestartAnswerMargin)); err != nil {
		logger.L().Warn(ctx, "The answer to a disk resize keeps the server's write timeout", zap.Error(err), logger.WithSandboxID(sandboxID))
	}
	result, apiErr := a.resizeSandboxDisk(ctx, team, sandboxID, body)
	if apiErr != nil {
		orchestrator.ReportDiskResizeError(ctx, "error resizing sandbox disk", apiErr)
		setRetryAfter(c, apiErr.Err)
		apierrors.SendAPIError(c, apiErr)

		return
	}

	c.JSON(http.StatusOK, result)
}

func (a *APIStore) resizeSandboxDisk(ctx context.Context, team *authtypes.Team, sandboxID string, body api.SandboxDiskResizeRequest) (api.SandboxDiskResize, *api.APIError) {
	sizeMB, apiErr := a.orchestrator.ResizeSandboxDisk(ctx, team.ID, team.Limits, sandboxID, body.DiskSizeMB)
	resized := api.SandboxDiskResize{DiskSizeMB: sizeMB}
	if apiErr != nil && body.AllowRestart != nil && *body.AllowRestart {
		if required, ok := errors.AsType[*orchestrator.DiskResizeRestartRequiredError](apiErr.Err); ok {
			resized, apiErr = a.growDiskWithRestart(ctx, team, sandboxID, required.ExecutionID, body.DiskSizeMB)
		}
	}
	// ErrSandboxDeleted is an ErrNotFound too, but it is the answer: no snapshot changes it.
	if apiErr != nil && errors.Is(apiErr.Err, sandbox.ErrNotFound) && !errors.Is(apiErr.Err, orchestrator.ErrSandboxDeleted) {
		apiErr = a.diskResizeOfPaused(ctx, team, sandboxID, apiErr)
	}
	if apiErr != nil {
		return api.SandboxDiskResize{}, apiErr
	}

	return resized, nil
}

// diskResizeOfPaused answers for a sandbox with no running record: a paused one
// of the team is a conflict, any other keeps notFound.
func (a *APIStore) diskResizeOfPaused(ctx context.Context, team *authtypes.Team, sandboxID string, notFound *api.APIError) *api.APIError {
	snap, err := a.snapshotCache.Get(ctx, sandboxID)
	switch {
	case errors.Is(err, snapshotcache.ErrSnapshotNotFound):
		return notFound
	case err != nil:
		logger.L().Error(ctx, "Error getting snapshot", zap.Error(err), logger.WithSandboxID(sandboxID))

		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error resizing sandbox disk", Err: err}
	case snap.Snapshot.TeamID != team.ID:
		return notFound
	}

	return &api.APIError{
		Code:      http.StatusConflict,
		ErrorCode: orchestrator.ErrCodeSandboxNotRunning,
		ClientMsg: fmt.Sprintf("Sandbox '%s' is paused; resume it to resize its disk", sandboxID),
		Err:       notFound.Err,
	}
}
