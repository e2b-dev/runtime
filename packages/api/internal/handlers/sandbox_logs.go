package handlers

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/attribute"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	clustersshared "github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/logs"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (a *APIStore) GetSandboxesSandboxIDLogs(c *gin.Context, sandboxID string, params api.GetSandboxesSandboxIDLogsParams) {
	ctx := c.Request.Context()

	var err error
	sandboxID, err = utils.ShortID(sandboxID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid sandbox ID")

		return
	}

	team := auth.MustGetTeamInfo(c)

	telemetry.SetAttributes(ctx,
		attribute.String("instance.id", sandboxID),
		telemetry.WithTeamID(team.ID.String()),
	)

	logs, apiErr := a.getSandboxLogs(ctx, team, sandboxID, params.Start, nil, params.Limit, nil, nil, nil)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)
		telemetry.ReportErrorByCode(ctx, apiErr.Code, "error when returning logs for sandbox", apiErr.Err)

		return
	}

	c.JSON(http.StatusOK, logs)
}

func (a *APIStore) GetV2SandboxesSandboxIDLogs(c *gin.Context, sandboxID api.SandboxID, params api.GetV2SandboxesSandboxIDLogsParams) {
	ctx := c.Request.Context()

	var err error
	sandboxID, err = utils.ShortID(sandboxID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid sandbox ID")

		return
	}

	team := auth.MustGetTeamInfo(c)

	telemetry.SetAttributes(ctx,
		attribute.String("instance.id", sandboxID),
		telemetry.WithTeamID(team.ID.String()),
	)

	entries, apiErr := a.getSandboxLogsV2(ctx, team, sandboxID, params)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)
		telemetry.ReportErrorByCode(ctx, apiErr.Code, "error when returning logs for sandbox", apiErr.Err)

		return
	}

	c.JSON(http.StatusOK, api.SandboxLogsV2Response{Logs: entries})
}

// getSandboxLogsV2 reads the page of GET /v2/sandboxes/{sandboxID}/logs for
// the sandbox's short ID.
func (a *APIStore) getSandboxLogsV2(ctx context.Context, team *types.Team, sandboxID string, params api.GetV2SandboxesSandboxIDLogsParams) ([]api.SandboxLogEntry, *api.APIError) {
	direction := api.LogsDirectionBackward
	if params.Direction != nil {
		direction = *params.Direction
	}

	var cursor *time.Time
	if params.Cursor != nil {
		cursor = new(time.UnixMilli(*params.Cursor))
	}

	start, end := clusters.LogQueryWindow(cursor, direction)

	startMs := start.UnixMilli()
	endMs := end.UnixMilli()

	logs, apiErr := a.getSandboxLogs(ctx, team, sandboxID, &startMs, &endMs, params.Limit, &direction, apiToLogLevel(params.Level), params.Search)
	if apiErr != nil {
		return nil, apiErr
	}

	return logs.LogEntries, nil
}

func (a *APIStore) getSandboxLogs(
	ctx context.Context,
	team *types.Team,
	sandboxID string,
	start *int64,
	end *int64,
	limit *int32,
	direction *api.LogsDirection,
	level *logs.LogLevel,
	search *string,
) (api.SandboxLogs, *api.APIError) {
	clusterID := clustersshared.WithClusterFallback(team.ClusterID)
	cluster, ok := a.clusters.GetClusterById(clusterID)
	if !ok {
		return api.SandboxLogs{}, &api.APIError{
			Err:       fmt.Errorf("cluster with ID '%s' not found", clusterID),
			ClientMsg: "Failed to get cluster",
			Code:      http.StatusInternalServerError,
		}
	}

	logs, apiErr := cluster.GetResources().GetSandboxLogs(ctx, team.ID.String(), sandboxID, start, end, limit, direction, level, search)
	if apiErr != nil {
		return api.SandboxLogs{}, apiErr
	}

	return logs, nil
}
