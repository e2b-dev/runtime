package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	templatemanager "github.com/e2b-dev/infra/packages/api/internal/template-manager"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

func (a *APIStore) PostUnstableAdminTemplatesBuilds(c *gin.Context, _ api.PostUnstableAdminTemplatesBuildsParams) {
	ctx := c.Request.Context()

	var body api.AdminTemplateBuildRequest
	// ShouldBindJSON leaves the response uncommitted so Should-Retry can still be set.
	if err := c.ShouldBindJSON(&body); err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "invalid admin template build request body", err)
		apierrors.SendAPIError(c, &api.APIError{
			Code:      http.StatusBadRequest,
			ClientMsg: fmt.Sprintf("Invalid request body: %s", err),
			Err:       err,
			Retryable: apierrors.NoRetry,
		})

		return
	}

	sourceName, revision, ok := templates.ParseManagedImage(body.ManagedImage)
	if !ok {
		apierrors.SendAPIError(c, &api.APIError{
			Code:      http.StatusBadRequest,
			ClientMsg: "Expected e2b://<source>:<revision-uuid> with a canonical nonzero UUID",
			Err:       errors.New("invalid managed image reference"),
			Retryable: apierrors.NoRetry,
		})

		return
	}

	// Enforce the source allowlist before idempotency replay so disabling a source takes effect immediately.
	if !slices.Contains(a.ManagedImageSources, sourceName) {
		apierrors.SendAPIError(c, &api.APIError{
			Code:      http.StatusForbidden,
			ClientMsg: "Managed image unavailable for this project",
			Err:       fmt.Errorf("managed image source %q is not enabled", sourceName),
			Retryable: apierrors.NoRetry,
		})

		return
	}

	idempotency.Execute(c, body, func() *api.APIError {
		team := auth.MustGetTeamInfo(c)
		telemetry.SetAttributes(ctx,
			telemetry.WithTeamID(team.ID.String()),
			attribute.String("managed_image.source", sourceName),
			attribute.String("managed_image.revision", revision.String()),
		)

		registered, _, apiErr := a.registerTeamTemplate(ctx, team, teamTemplateRegistration{
			Name:         body.Name,
			Tags:         utils.DerefOrDefault(body.Tags, nil),
			CpuCount:     body.CpuCount,
			MemoryMB:     body.MemoryMB,
			FixedSize:    true,
			RequireLocal: true,
		})
		if apiErr != nil {
			return apiErr
		}

		buildUUID, err := uuid.Parse(registered.BuildID)
		if err != nil {
			return &api.APIError{
				Code:      http.StatusInternalServerError,
				ClientMsg: "Error when starting template build",
				Err:       err,
				Retryable: apierrors.NoRetry,
			}
		}

		source := templatemanager.ManagedImageSource{Name: sourceName, Revision: revision}
		if apiErr := a.startRegisteredManagedBuild(ctx, team, registered.TemplateID, buildUUID, source); apiErr != nil {
			return apiErr
		}

		c.JSON(http.StatusAccepted, templateRequestResponseV3(registered))

		return nil
	})
}

func (a *APIStore) startRegisteredManagedBuild(
	ctx context.Context,
	team *authtypes.Team,
	templateID string,
	buildUUID uuid.UUID,
	source templatemanager.ManagedImageSource,
) *api.APIError {
	// Reload the committed row so a build superseded between registration and start
	// cannot cancel a newer build or transition back from failed to in_progress.
	row, apiErr := a.getTeamTemplateBuild(ctx, team.ID, templateID, buildUUID)
	if apiErr != nil {
		a.failPendingManagedBuild(ctx, templateID, buildUUID, apiErr.ClientMsg)
		apiErr.Retryable = apierrors.NoRetry

		return apiErr
	}
	if row.EnvBuild.StatusGroup != types.BuildStatusGroupPending {
		return &api.APIError{
			Code:      http.StatusConflict,
			ClientMsg: "Build is no longer pending",
			Err:       fmt.Errorf("build %s status is %s", buildUUID, row.EnvBuild.StatusGroup),
			Retryable: apierrors.NoRetry,
		}
	}
	if clusters.WithClusterFallback(row.ActiveEnv.ClusterID) != consts.LocalClusterID {
		apiErr := &api.APIError{
			Code:      http.StatusForbidden,
			ClientMsg: "Managed image unavailable for this project",
			Err:       errors.New("template does not belong to the local cluster"),
			Retryable: apierrors.NoRetry,
		}
		a.failPendingManagedBuild(ctx, templateID, buildUUID, apiErr.ClientMsg)

		return apiErr
	}

	logger.L().Info(ctx, "starting managed image template build",
		logger.WithTeamID(team.ID.String()),
		logger.WithTemplateID(templateID),
		logger.WithBuildID(buildUUID.String()),
		zap.String("managed_image_source", source.Name),
		zap.String("managed_image_revision", source.Revision.String()),
	)

	dispatched, apiErr := a.startTemplateBuild(ctx, team, templateID, row.ActiveEnv.ClusterID, row.EnvBuild, source, templates.TemplateV2LatestVersion)
	if apiErr == nil {
		return nil
	}

	// Only mark the row failed when no builder RPC was attempted; after dispatch,
	// CreateTemplate owns status transitions so an ambiguous timeout cannot fail a running build.
	if !dispatched {
		a.failPendingManagedBuild(ctx, templateID, buildUUID, apiErr.ClientMsg)
	}
	// RegisterBuild already committed a row; retries must use a new Idempotency-Key.
	apiErr.Retryable = apierrors.NoRetry

	return apiErr
}

func (a *APIStore) failPendingManagedBuild(ctx context.Context, templateID string, buildUUID uuid.UUID, reason string) {
	failCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	row, err := a.sqlcDB.GetTemplateBuildWithTemplate(failCtx, queries.GetTemplateBuildWithTemplateParams{
		TemplateID: templateID,
		BuildID:    buildUUID,
	})
	if err != nil {
		logger.L().Warn(ctx, "failed to verify newly registered managed build before failing it",
			logger.WithTemplateID(templateID),
			logger.WithBuildID(buildUUID.String()),
			zap.Error(err),
		)

		return
	}
	if row.EnvBuild.StatusGroup != types.BuildStatusGroupPending {
		return
	}
	if err := a.templateManager.SetStatus(
		failCtx,
		buildUUID,
		types.BuildStatusGroupFailed,
		&templatemanagergrpc.TemplateBuildStatusReason{Message: reason},
	); err != nil {
		logger.L().Warn(ctx, "failed to mark newly registered managed build as failed",
			logger.WithTemplateID(templateID),
			logger.WithBuildID(buildUUID.String()),
			zap.Error(err),
		)
	}
}
