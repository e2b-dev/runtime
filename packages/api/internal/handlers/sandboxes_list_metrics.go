package handlers

import (
	"context"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const maxSandboxMetricsCount = 100

func (a *APIStore) getSandboxesMetrics(
	ctx context.Context,
	teamID uuid.UUID,
	clusterID uuid.UUID,
	sandboxIDs []string,
) (map[string]api.SandboxMetric, *api.APIError) {
	ctx, span := tracer.Start(ctx, "fetch-sandboxes-metrics")
	defer span.End()

	for i, id := range sandboxIDs {
		short, err := utils.ShortID(id)
		if err != nil {
			return nil, &api.APIError{
				Code:      http.StatusBadRequest,
				ClientMsg: "Invalid sandbox ID",
				Err:       err,
			}
		}

		sandboxIDs[i] = short
	}

	telemetry.SetAttributes(ctx,
		telemetry.WithTeamID(teamID.String()),
		attribute.Int("sandboxes.count", len(sandboxIDs)),
	)

	// Get metrics for all sandboxes
	cluster, found := a.clusters.GetClusterById(clusterID)
	if !found {
		return nil, &api.APIError{
			Code:      http.StatusInternalServerError,
			ClientMsg: "cluster not found for sandbox metrics",
			Err:       fmt.Errorf("cluster not found for sandbox metrics, cluster id: %s", clusterID.String()),
		}
	}

	metrics, apiErr := cluster.GetResources().GetSandboxesMetrics(ctx, teamID.String(), sandboxIDs)
	if apiErr != nil {
		return nil, apiErr
	}

	return metrics, nil
}

func (a *APIStore) GetSandboxesMetrics(c *gin.Context, params api.GetSandboxesMetricsParams) {
	ctx := c.Request.Context()

	team := auth.MustGetTeamInfo(c)

	sandboxesWithMetrics, apiErr := a.listSandboxesMetrics(ctx, team, params.SandboxIds, c.Request.Header)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	c.JSON(http.StatusOK, &api.SandboxesWithMetrics{Sandboxes: sandboxesWithMetrics})
}

// listSandboxesMetrics answers the latest metrics of the team's sandboxes, as
// GET /sandboxes/metrics does. It shortens sandboxIDs in place. header is the
// request's, for analytics; nil when there is none.
func (a *APIStore) listSandboxesMetrics(ctx context.Context, team *types.Team, sandboxIDs []string, header http.Header) (map[string]api.SandboxMetric, *api.APIError) {
	telemetry.ReportEvent(ctx, "list running instances with metrics")

	if len(sandboxIDs) > maxSandboxMetricsCount {
		logger.L().Error(ctx, "Too many sandboxes requested", zap.Int("requested_count", len(sandboxIDs)), zap.Int("max_count", maxSandboxMetricsCount), logger.WithTeamID(team.ID.String()))
		err := fmt.Errorf("requested %d, max %d", len(sandboxIDs), maxSandboxMetricsCount)
		telemetry.ReportError(ctx, "too many sandboxes requested", err, telemetry.WithTeamID(team.ID.String()))

		return nil, &api.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Too many sandboxes requested, maximum is %d", maxSandboxMetricsCount), Err: err}
	}

	a.posthog.IdentifyAnalyticsTeam(ctx, team.ID.String(), team.Name)
	properties := a.posthog.GetPackageToPosthogProperties(&header)
	a.posthog.CreateAnalyticsTeamEvent(ctx, team.ID.String(), "listed running instances with metrics", properties)

	sandboxesWithMetrics, apiErr := a.getSandboxesMetrics(ctx, team.ID, clusters.WithClusterFallback(team.ClusterID), sandboxIDs)
	if apiErr != nil {
		telemetry.ReportCriticalError(ctx, "error fetching sandboxes metrics", apiErr.Err)

		return nil, apiErr
	}

	return sandboxesWithMetrics, nil
}
