package handlers

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (a *APIStore) GetSandboxesSandboxIDMetrics(c *gin.Context, sandboxID string, params api.GetSandboxesSandboxIDMetricsParams) {
	ctx := c.Request.Context()

	team := auth.MustGetTeamInfo(c)

	metrics, apiErr := a.getSandboxMetrics(ctx, team, sandboxID, params.Start, params.End)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	c.JSON(http.StatusOK, metrics)
}

// getSandboxMetrics answers the team's sandbox's metrics from start to end, in
// Unix seconds, as GET /sandboxes/{sandboxID}/metrics does. sandboxID may end
// in a client ID suffix.
func (a *APIStore) getSandboxMetrics(ctx context.Context, team *types.Team, sandboxID string, start, end *int64) ([]api.SandboxMetric, *api.APIError) {
	ctx, span := tracer.Start(ctx, "sandbox-metrics")
	defer span.End()

	sandboxID, err := utils.ShortID(sandboxID)
	if err != nil {
		return nil, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err}
	}

	clusterID := clusters.WithClusterFallback(team.ClusterID)
	cluster, found := a.clusters.GetClusterById(clusterID)
	if !found {
		logger.L().Error(ctx, "cluster not found for sandbox metrics", logger.WithClusterID(clusterID))

		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "cluster not found for sandbox metrics"}
	}

	metrics, apiErr := cluster.GetResources().GetSandboxMetrics(ctx, team.ID.String(), sandboxID, start, end)
	if apiErr != nil {
		telemetry.ReportErrorByCode(ctx, apiErr.Code, "error getting sandbox metrics", apiErr.Err)

		return nil, apiErr
	}

	return metrics, nil
}
