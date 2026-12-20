package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/posthog/posthog-go"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	apiclusters "github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	templatemanager "github.com/e2b-dev/infra/packages/api/internal/template-manager"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	jsSDKPrefix     = "e2b-js-sdk/"
	pythonSDKPrefix = "e2b-python-sdk/"
)

type dockerfileStore struct {
	FromImage    *string             `json:"from_image,omitempty"`
	FromTemplate *string             `json:"from_template,omitempty"`
	ManagedImage string              `json:"managed_image,omitempty"`
	Steps        *[]api.TemplateStep `json:"steps,omitempty"`
}

func dockerfileStoreFor(source templatemanager.BuildSource) (dockerfileStore, *string, *string) {
	switch src := source.(type) {
	case templatemanager.OCIImageSource:
		return dockerfileStore{FromImage: new(src.Image), Steps: src.Steps}, src.StartCmd, src.ReadyCmd
	case templatemanager.TemplateParentSource:
		return dockerfileStore{FromTemplate: new(src.Alias), Steps: src.Steps}, src.StartCmd, src.ReadyCmd
	case templatemanager.ManagedImageSource:
		return dockerfileStore{ManagedImage: src.Ref()}, nil, nil
	default:
		return dockerfileStore{}, nil, nil
	}
}

// CheckAndCancelConcurrentBuilds checks for concurrent builds and cancels them if found.
// It reports whether it requested a cancellation, which may have taken effect even when it returns an error.
func (a *APIStore) CheckAndCancelConcurrentBuilds(ctx context.Context, templateID api.TemplateID, buildID uuid.UUID, teamClusterID uuid.UUID) (bool, error) {
	concurrentBuilds, err := a.sqlcDB.GetConcurrentTemplateBuilds(ctx, queries.GetConcurrentTemplateBuildsParams{
		TemplateID:     templateID,
		CurrentBuildID: buildID,
	})
	if err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusInternalServerError, "Error when getting running builds", err, telemetry.WithTemplateID(templateID), telemetry.WithBuildID(buildID.String()))

		return false, fmt.Errorf("error when getting running builds: %w", err)
	}

	cancelRequested := false
	// make sure there is no other build in progress for the same template
	if len(concurrentBuilds) > 0 {
		concurrentRunningBuilds := utils.Filter(concurrentBuilds, func(b queries.EnvBuild) bool {
			return b.StatusGroup == types.BuildStatusGroupInProgress
		})
		buildIDs := make([]templatemanager.DeleteBuild, 0, len(concurrentRunningBuilds))
		for _, b := range concurrentRunningBuilds {
			clusterNodeID := b.ClusterNodeID
			if clusterNodeID == nil {
				continue
			}

			buildIDs = append(buildIDs, templatemanager.DeleteBuild{
				TemplateID: templateID,
				BuildID:    b.ID,
				ClusterID:  teamClusterID,
				NodeID:     *clusterNodeID,
			})
		}
		telemetry.ReportEvent(ctx, "canceling running builds", attribute.StringSlice("ids", utils.Map(buildIDs, func(b templatemanager.DeleteBuild) string {
			return fmt.Sprintf("%s/%s", b.TemplateID, b.BuildID)
		})))

		cancelRequested = len(buildIDs) > 0
		deleteJobErr := a.templateManager.DeleteBuilds(ctx, buildIDs)
		if deleteJobErr != nil {
			telemetry.ReportErrorByCode(ctx, http.StatusInternalServerError, "Error when canceling running build", deleteJobErr, telemetry.WithTemplateID(templateID), telemetry.WithBuildID(buildID.String()))

			return cancelRequested, fmt.Errorf("error when canceling running build: %w", deleteJobErr)
		}

		telemetry.ReportEvent(ctx, "canceled running builds")
	}

	return cancelRequested, nil
}

// PostV2TemplatesTemplateIDBuildsBuildID triggers a new build
func (a *APIStore) PostV2TemplatesTemplateIDBuildsBuildID(c *gin.Context, templateID api.TemplateID, buildID api.BuildID, _ api.PostV2TemplatesTemplateIDBuildsBuildIDParams) {
	ctx := c.Request.Context()

	body, err := ginutils.ParseBody[api.TemplateBuildStartV2](ctx, c)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Invalid request body: %s", err))
		telemetry.ReportCriticalError(ctx, "invalid request body", err)

		return
	}

	idempotency.Execute(c, body, func() *api.APIError {
		return a.startTemplateBuildV2(c, templateID, buildID, body)
	})
}

func (a *APIStore) startTemplateBuildV2(c *gin.Context, templateID api.TemplateID, buildID api.BuildID, body api.TemplateBuildStartV2) *api.APIError {
	ctx := c.Request.Context()

	buildUUID, err := uuid.Parse(buildID)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "invalid build ID", err)

		return &api.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Invalid build ID: %s", buildID), Err: err, Retryable: apierrors.NoRetry}
	}

	source, apiErr := parseTemplateBuildSourceV2(ctx, templateID, body)
	if apiErr != nil {
		return apiErr
	}

	version, err := userAgentToTemplateVersion(ctx, logger.L().With(logger.WithTemplateID(templateID), logger.WithBuildID(buildID)), c.Request.UserAgent())
	if err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "error when parsing user agent", err, telemetry.WithTemplateID(templateID))

		return &api.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Error when parsing user agent: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	telemetry.ReportEvent(ctx, "started environment build")

	// Check if the user has access to the template, load the template with build info
	templateBuildDB, err := a.sqlcDB.GetTemplateBuildWithTemplate(ctx, queries.GetTemplateBuildWithTemplateParams{
		TemplateID: templateID,
		BuildID:    buildUUID,
	})
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when getting env", err, telemetry.WithTemplateID(templateID))
		apiErr := &api.APIError{Code: http.StatusNotFound, ClientMsg: fmt.Sprintf("Error when getting template: %s", err), Err: err, Retryable: apierrors.NoRetry}
		if !dberrors.IsNotFoundError(err) {
			apiErr.Retryable = apierrors.CanRetry
		}

		return apiErr
	}

	dbTeamID := templateBuildDB.ActiveEnv.TeamID.String()
	team, apiErr := a.GetTeam(ctx, c, &dbTeamID)
	if apiErr != nil {
		telemetry.ReportCriticalError(ctx, "error when getting team and tier", apiErr.Err)
		apiErr.Retryable = apierrors.NoRetry
		if apiErr.Code == http.StatusInternalServerError {
			apiErr.Retryable = apierrors.CanRetry
		}

		return apiErr
	}

	if team.ID != templateBuildDB.ActiveEnv.TeamID {
		telemetry.ReportCriticalError(ctx, "user does not have access to the template", err, telemetry.WithTemplateID(templateID))

		return &api.APIError{Code: http.StatusForbidden, ClientMsg: "User does not have access to the template", Err: errors.New("team does not own the template"), Retryable: apierrors.NoRetry}
	}

	startTime := time.Now()
	_, apiErr = a.startTemplateBuild(ctx, team, templateID, templateBuildDB.ActiveEnv.ClusterID, templateBuildDB.EnvBuild, source, version)
	a.posthog.CreateAnalyticsTeamEvent(ctx, team.ID.String(), "built environment", posthog.NewProperties().
		Set("environment", templateID).
		Set("build_id", buildID).
		Set("duration", time.Since(startTime).String()).
		Set("success", apiErr == nil),
	)
	if apiErr != nil {
		return apiErr
	}

	c.Status(http.StatusAccepted)

	return nil
}

// parseTemplateBuildSourceV2 refuses a build start that names neither or both of
// an image and a template to build from.
func parseTemplateBuildSourceV2(ctx context.Context, templateID string, body api.TemplateBuildStartV2) (templatemanager.BuildSource, *api.APIError) {
	hasImage := body.FromImage != nil && *body.FromImage != ""
	hasTemplate := body.FromTemplate != nil && *body.FromTemplate != ""
	switch {
	case hasImage && !hasTemplate:
		return templatemanager.OCIImageSource{
			Image:         *body.FromImage,
			ImageRegistry: body.FromImageRegistry,
			Steps:         body.Steps,
			StartCmd:      body.StartCmd,
			ReadyCmd:      body.ReadyCmd,
			Force:         body.Force,
		}, nil
	case !hasImage && hasTemplate:
		return templatemanager.TemplateParentSource{
			Alias:         *body.FromTemplate,
			ImageRegistry: body.FromImageRegistry,
			Steps:         body.Steps,
			StartCmd:      body.StartCmd,
			ReadyCmd:      body.ReadyCmd,
			Force:         body.Force,
		}, nil
	}

	message := "must specify either fromImage or fromTemplate"
	if hasImage {
		message = "cannot specify both fromImage and fromTemplate"
	}

	telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "template build source rejected", errors.New(message), telemetry.WithTemplateID(templateID))

	return nil, &api.APIError{Code: http.StatusBadRequest, ClientMsg: message, Err: errors.New(message), Retryable: apierrors.NoRetry}
}

// startTemplateBuild cancels the template's other running builds and starts
// the team's waiting build of the template on a builder in its cluster.
// The boolean reports whether dispatch to the builder was attempted.
func (a *APIStore) startTemplateBuild(ctx context.Context, team *authtypes.Team, templateID string, templateClusterID *uuid.UUID, build queries.EnvBuild, source templatemanager.BuildSource, templateVersion string) (bool, *api.APIError) {
	buildUUID := build.ID
	buildID := buildUUID.String()

	currentCluster, err := a.sqlcDB.GetTeamClusterForTemplateBuild(ctx, team.ID)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when getting team cluster", err)

		return false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when checking the team's cluster", Err: err, Retryable: apierrors.CanRetry}
	}
	clusterID := clusters.WithClusterFallback(templateClusterID)
	if clusterID != clusters.WithClusterFallback(currentCluster) {
		apiErr := templatecache.ErrorToAPIError(templatecache.ErrClusterMismatch, templateID)
		telemetry.ReportErrorByCode(ctx, apiErr.Code, "template build start cluster mismatch", apiErr.Err, telemetry.WithTemplateID(templateID))
		apiErr.Retryable = apierrors.NoRetry

		return false, apiErr
	}

	telemetry.SetAttributes(ctx,
		telemetry.WithTeamID(team.ID.String()),
		telemetry.WithTemplateID(templateID),
	)

	// setup launch darkly context
	ctx = featureflags.AddToContext(ctx, featureflags.TemplateContext(templateID))

	// Check and cancel concurrent builds
	cancelRequested, err := a.CheckAndCancelConcurrentBuilds(ctx, templateID, buildUUID, clusterID)
	// Failures before dispatch are safe to retry only while no cancellation was requested.
	retryableBeforeDispatch := apierrors.CanRetry
	if cancelRequested {
		retryableBeforeDispatch = apierrors.NoRetry
	}
	if err != nil {
		return false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error during template build request", Err: err, Retryable: retryableBeforeDispatch}
	}

	// only waiting builds can be triggered
	if build.StatusGroup != types.BuildStatusGroupPending {
		err := fmt.Errorf("build is not in waiting state - current state: %s", build.StatusGroup)
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "build is not in waiting state", err, telemetry.WithTemplateID(templateID))

		return false, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "build is not in waiting state", Err: err, Retryable: apierrors.NoRetry}
	}

	storedDockerfile, startCmd, readyCmd := dockerfileStoreFor(source)
	stepsMarshalled, err := json.Marshal(storedDockerfile)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when processing steps", err, telemetry.WithTemplateID(templateID))

		return false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when processing steps: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	minVersion := builderMinVersion(build)
	builderNode, err := a.templateManager.GetAvailableBuildClient(
		logger.ContextWithFields(ctx, logger.WithTeamID(team.ID.String()), logger.WithTemplateID(templateID), logger.WithBuildID(buildID)),
		clusterID,
		minVersion,
		build.Vcpu,
	)
	if err != nil {
		if errors.Is(err, apiclusters.ErrTemplateBuilderVersionTooOld) {
			logger.L().Warn(ctx, "No template builder supports resizable templates yet",
				logger.WithTeamID(team.ID.String()),
				logger.WithTemplateID(templateID),
				logger.WithBuildID(buildID),
				zap.String("required_version", minVersion.String()),
				zap.String("cluster_id", clusterID.String()),
				zap.Error(err),
			)
			telemetry.ReportErrorByCode(ctx, http.StatusServiceUnavailable, "no template builder at the required version", err, telemetry.WithTemplateID(templateID), telemetry.WithBuildID(buildID))

			return false, &api.APIError{Code: http.StatusServiceUnavailable, ClientMsg: "No template builder supports resizable templates yet", Err: err, Retryable: retryableBeforeDispatch}
		}

		telemetry.ReportCriticalError(ctx, "error when getting available build client", err, telemetry.WithTemplateID(templateID))

		return false, &api.APIError{Code: http.StatusServiceUnavailable, ClientMsg: "Error when getting available build client", Err: err, Retryable: retryableBeforeDispatch}
	}

	machineInfo := builderNode.GetMachineInfo()
	err = a.sqlcDB.UpdateTemplateBuild(ctx, queries.UpdateTemplateBuildParams{
		StartCmd:        startCmd,
		ReadyCmd:        readyCmd,
		Dockerfile:      new(string(stepsMarshalled)),
		ClusterNodeID:   new(builderNode.NodeID),
		CpuArchitecture: new(machineInfo.CPUArchitecture),
		CpuFamily:       new(machineInfo.CPUFamily),
		CpuModel:        new(machineInfo.CPUModel),
		CpuModelName:    new(machineInfo.CPUModelName),
		CpuFlags:        machineInfo.CPUFlags,
		BuildUuid:       buildUUID,
	})
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when updating build", err)

		return false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when updating build: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	// Call the Template Manager to build the environment
	dispatched, err := a.templateManager.CreateTemplate(ctx, templatemanager.CreateTemplateInput{
		TeamID:             team.ID,
		TeamSlug:           team.Slug,
		TemplateID:         templateID,
		BuildID:            buildUUID,
		KernelVersion:      build.KernelVersion,
		FirecrackerVersion: build.FirecrackerVersion,
		VCpuCount:          build.Vcpu,
		DiskSizeMB:         team.Limits.DiskMb,   // Build-time working space available before customer steps run.
		FreeDiskSizeMB:     build.FreeDiskSizeMb, // Customer's free-space target after customer steps run.
		MemoryMB:           build.RamMb,
		MaxVCpuCount:       build.MaxVcpu,
		MaxMemoryMB:        build.MaxRamMb,
		Source:             source,
		ClusterID:          clusterID,
		NodeID:             builderNode.NodeID,
		Version:            templateVersion,
	})
	if err != nil {
		telemetry.ReportCriticalError(ctx, "build failed", err, telemetry.WithTemplateID(templateID))

		return dispatched, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when starting template build: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	return dispatched, nil
}

// builderMinVersion is the oldest builder allowed to run the build. A builder
// older than the gate drops maxVCpuCount or maxMemoryMB and builds a fixed-size
// template, so a resizable build must only go to one that honours them.
func builderMinVersion(build queries.EnvBuild) *semver.Version {
	return apiclusters.TemplateBuilderMinVersion(build.MaxVcpu, build.MaxRamMb)
}

// userAgentToTemplateVersion returns the template semver version based on the user agent string.
// If the user agent is not recognized, it defaults to the latest stable version.
func userAgentToTemplateVersion(ctx context.Context, logger logger.Logger, userAgent string) (string, error) {
	version := templates.TemplateV2LatestVersion

	for agent := range strings.FieldsSeq(userAgent) {
		switch {
		case strings.HasPrefix(agent, jsSDKPrefix):
			sdk := strings.TrimPrefix(agent, jsSDKPrefix)

			// Check if the SDK version supports the latest template version
			ok, err := utils.IsGTEVersion(sdk, templates.SDKTemplateReleaseVersion)
			if err != nil {
				return "", fmt.Errorf("parsing JS SDK version: %w", err)
			}
			if !ok {
				version = templates.TemplateV2BetaVersion
			}

			return version, nil
		case strings.HasPrefix(agent, pythonSDKPrefix):
			sdk := strings.TrimPrefix(agent, pythonSDKPrefix)

			// Check if the SDK version supports the latest template version
			ok, err := utils.IsGTEVersion(sdk, templates.SDKTemplateReleaseVersion)
			if err != nil {
				return "", fmt.Errorf("parsing Python SDK version: %w", err)
			}
			if !ok {
				version = templates.TemplateV2BetaVersion
			}

			return version, nil
		}
	}

	logger.Debug(ctx, "Unrecognized user agent, defaulting to the latest template version", zap.String("user_agent", userAgent), zap.String("version", version))

	return version, nil
}
