package handlers

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// ManagementProvisionProject creates or reconciles a project and applies its
// effective limits in a single transaction, answering 201 or 200 to say which
// happened.
func (a *APIStore) ManagementProvisionProject(c *gin.Context, projectID uuid.UUID) {
	ctx := c.Request.Context()
	attrs := []attribute.KeyValue{telemetry.WithTeamID(projectID.String())}
	telemetry.SetAttributes(ctx, attrs...)

	body, err := ginutils.ParseBody[api.ManagementProjectProvisionRequest](ctx, c)
	if err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "provision project failed",
			fmt.Errorf("parse project provision request: %w", err), attrs...)
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid request body")

		return
	}

	limits, err := projectLimitsProjection(projectID, body.Limits)
	if err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "provision project failed", err, attrs...)
		a.sendAPIStoreError(c, http.StatusBadRequest, err.Error())

		return
	}

	stored, created, err := a.managementService.ProvisionProject(ctx, management.ProjectProvision{
		Project: management.Project{
			ClusterID: body.Project.ClusterId,
			ID:        projectID,
			Name:      body.Project.Name,
			Slug:      body.Project.Slug,
			Email:     body.Project.Email,
		},
		Limits: limits,
	})
	if err != nil {
		switch {
		case errors.Is(err, management.ErrInvalidProjectLimits):
			telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "provision project failed", err, attrs...)
			a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid project limits")
		case errors.Is(err, management.ErrProjectLimitsRejected):
			telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "provision project failed", err, attrs...)
			a.sendAPIStoreError(c, http.StatusBadRequest, "Limits violate a constraint")
		default:
			a.sendProjectUpsertError(c, err, attrs...)
		}

		return
	}

	c.JSON(upsertStatus(created), api.ManagementProject{
		ClusterId: stored.ClusterID,
		Id:        stored.ID,
		Name:      stored.Name,
		Slug:      stored.Slug,
		Email:     stored.Email,
	})
}
