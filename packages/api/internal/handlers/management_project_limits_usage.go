package handlers

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

type projectConcurrentSandboxCounter interface {
	CountConcurrentSandboxes(ctx context.Context, projectID uuid.UUID) (int64, error)
}

type projectConcurrentSandboxCounterFunc func(ctx context.Context, projectID uuid.UUID) (int64, error)

func (f projectConcurrentSandboxCounterFunc) CountConcurrentSandboxes(ctx context.Context, projectID uuid.UUID) (int64, error) {
	return f(ctx, projectID)
}

func (a *APIStore) projectConcurrentSandboxCounter() projectConcurrentSandboxCounter {
	if a.projectConcurrentSandboxesOverride != nil {
		return a.projectConcurrentSandboxesOverride
	}

	return projectConcurrentSandboxCounterFunc(func(ctx context.Context, projectID uuid.UUID) (int64, error) {
		return redisreservations.CountActive(ctx, a.redisClient, projectID)
	})
}

func (a *APIStore) ManagementGetProjectLimitsUsage(c *gin.Context, projectID uuid.UUID) {
	ctx := c.Request.Context()
	attrs := []attribute.KeyValue{telemetry.WithTeamID(projectID.String())}
	telemetry.SetAttributes(ctx, attrs...)

	live, err := a.sqlcDB.IsLiveProject(ctx, projectID)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "check project existence failed", err, attrs...)
		a.sendAPIStoreError(c, http.StatusInternalServerError, "Failed to check project")

		return
	}
	if !live {
		a.sendAPIStoreError(c, http.StatusNotFound, "Project not found")

		return
	}

	count, err := a.projectConcurrentSandboxCounter().CountConcurrentSandboxes(ctx, projectID)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "count active sandboxes failed", err, attrs...)
		a.sendAPIStoreError(c, http.StatusInternalServerError, "Failed to count active sandboxes")

		return
	}

	c.JSON(http.StatusOK, api.ManagementProjectLimitsUsage{
		ConcurrentSandboxes: count,
	})
}
