package handlers

import (
	"context"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
)

func (a *APIStore) GetTemplatesTemplateIDFilesHash(c *gin.Context, templateID api.TemplateID, hash string) {
	ctx := c.Request.Context()

	if err := templates.ValidateFilesHash(hash); err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid files hash")
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "invalid files hash", err, telemetry.WithTemplateID(templateID), attribute.String("hash", hash))

		return
	}

	// Resolve via the active-envs view so a soft-deleted template is not found.
	templateDB, err := a.sqlcDB.GetTemplateById(ctx, templateID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusNotFound, fmt.Sprintf("Error when getting template: %s", err))
		telemetry.ReportCriticalError(ctx, "error when getting env", err, telemetry.WithTemplateID(templateID))

		return
	}

	dbTeamID := templateDB.TeamID.String()
	team, apiErr := a.GetTeam(ctx, c, &dbTeamID)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)
		telemetry.ReportCriticalError(ctx, "error when getting team and tier", apiErr.Err)

		return
	}

	// Check if the user has access to the template
	if team.ID != templateDB.TeamID {
		telemetry.ReportCriticalError(ctx, "error when getting template", err, telemetry.WithTemplateID(templateID))
		a.sendAPIStoreError(c, http.StatusNotFound, fmt.Sprintf("Error when getting template: %s", err))

		return
	}

	resp, apiErr := a.initLayerFileUpload(ctx, clusters.WithClusterFallback(templateDB.ClusterID), team.ID, templateID, hash)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	upload := api.TemplateBuildFileUpload{
		Present: resp.GetPresent(),
		Url:     resp.Url,
	}
	if headers := resp.GetHeaders(); len(headers) > 0 {
		upload.Headers = &headers
	}

	c.JSON(http.StatusCreated, &upload)
}

// initLayerFileUpload asks a builder in the cluster where to upload the
// team's template layer files with the hash.
func (a *APIStore) initLayerFileUpload(ctx context.Context, clusterID, teamID uuid.UUID, templateID, hash string) (*templatemanagergrpc.InitLayerFileUploadResponse, *api.APIError) {
	node, err := a.templateManager.GetAvailableBuildClient(ctx, clusterID, nil, 0)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when getting available build client", err, telemetry.WithTemplateID(templateID))

		return nil, &api.APIError{Code: http.StatusServiceUnavailable, ClientMsg: "Error when getting available build client", Err: err}
	}

	resp, err := a.templateManager.InitLayerFileUpload(ctx, clusterID, node.NodeID, teamID, templateID, hash)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when requesting layer files upload", err, telemetry.WithTemplateID(templateID), attribute.String("hash", hash))

		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when requesting layer files upload", Err: err}
	}

	return resp, nil
}
