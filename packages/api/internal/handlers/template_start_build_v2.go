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
	"golang.org/x/sync/errgroup"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	apiclusters "github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	templatemanager "github.com/e2b-dev/infra/packages/api/internal/template-manager"
	"github.com/e2b-dev/infra/packages/api/pkg/templatebuilds"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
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

// claimAndLoadConcurrentBuilds atomically transitions a pending build to
// in_progress with its assigned builder node and lists overlapping peers in the
// same short transaction.
func (a *APIStore) claimAndLoadConcurrentBuilds(ctx context.Context, templateID api.TemplateID, params queries.ClaimPendingTemplateBuildParams) ([]queries.EnvBuild, *api.APIError) {
	db, tx, err := a.sqlcDB.WithTx(ctx)
	if err != nil {
		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error starting build transaction", Err: err, Retryable: apierrors.CanRetry}
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	claimed, err := db.ClaimPendingTemplateBuild(ctx, params)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when updating build", err)

		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when updating build: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}
	if claimed == 0 {
		// Release the transaction connection before buildStartConflict acquires one from the same pool.
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = tx.Rollback(rollbackCtx)
		cancel()

		return nil, a.buildStartConflict(ctx, templateID, params.BuildUuid)
	}

	concurrentBuilds, err := db.GetConcurrentTemplateBuilds(ctx, queries.GetConcurrentTemplateBuildsParams{
		TemplateID:     templateID,
		CurrentBuildID: params.BuildUuid,
	})
	if err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusInternalServerError, "Error when getting running builds", err, telemetry.WithTemplateID(templateID), telemetry.WithBuildID(params.BuildUuid.String()))

		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error during template build request", Err: err, Retryable: apierrors.CanRetry}
	}

	if err := tx.Commit(ctx); err != nil {
		telemetry.ReportCriticalError(ctx, "error committing template build claim", err)

		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when updating build: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	invalidateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	a.templateBuildsCache.Invalidate(invalidateCtx, params.BuildUuid)

	return concurrentBuilds, nil
}

// buildStartConflict classifies a lost claim: a build already in_progress or
// ready wraps ErrBuildAlreadyStarted so gRPC callers distinguish it from a
// superseded or cancelled build.
func (a *APIStore) buildStartConflict(ctx context.Context, templateID string, buildUUID uuid.UUID) *api.APIError {
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	row, err := a.sqlcDB.GetTemplateBuildWithTemplate(readCtx, queries.GetTemplateBuildWithTemplateParams{
		TemplateID: templateID,
		BuildID:    buildUUID,
	})
	if err != nil && !dberrors.IsNotFoundError(err) {
		telemetry.ReportCriticalError(readCtx, "error checking template build state", err, telemetry.WithBuildID(buildUUID.String()))

		return &api.APIError{
			Code:      http.StatusInternalServerError,
			ClientMsg: "Error checking template build state",
			Err:       err,
			Retryable: apierrors.CanRetry,
		}
	}
	if err == nil && (row.EnvBuild.StatusGroup == types.BuildStatusGroupInProgress || row.EnvBuild.StatusGroup == types.BuildStatusGroupReady) {
		return &api.APIError{
			Code:      http.StatusConflict,
			ClientMsg: "Build is no longer pending",
			Err:       fmt.Errorf("%w: build %s is %s", templatebuilds.ErrBuildAlreadyStarted, buildUUID, row.EnvBuild.StatusGroup),
			Retryable: apierrors.NoRetry,
		}
	}

	return &api.APIError{
		Code:      http.StatusConflict,
		ClientMsg: "Build is no longer pending",
		Err:       fmt.Errorf("build %s is no longer pending", buildUUID),
		Retryable: apierrors.NoRetry,
	}
}

// cancelConcurrentBuilds fails each running peer before deleting it on its node
// so a peer that finished ready keeps its artifacts, and bounds total cleanup
// below dispatchGracePeriod using detached timeouts once this build is claimed.
func (a *APIStore) cancelConcurrentBuilds(ctx context.Context, templateID api.TemplateID, buildID uuid.UUID, teamClusterID uuid.UUID, concurrentBuilds []queries.EnvBuild) error {
	fenceCtx, fenceCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer fenceCancel()

	type peerDelete struct {
		buildID uuid.UUID
		nodeID  string
	}
	var errs []error
	toDelete := make([]peerDelete, 0, len(concurrentBuilds))
	for _, b := range concurrentBuilds {
		if b.StatusGroup != types.BuildStatusGroupInProgress || b.ClusterNodeID == nil {
			continue
		}

		nodeID, recorded, err := a.templateManager.CancelDispatchedBuild(fenceCtx, b.ID, "The build was canceled because it was superseded by a newer one.")
		if err != nil {
			telemetry.ReportErrorByCode(ctx, http.StatusInternalServerError, "Error when canceling running build", err, telemetry.WithTemplateID(templateID), telemetry.WithBuildID(buildID.String()))
			errs = append(errs, fmt.Errorf("error when canceling running build %s: %w", b.ID, err))

			continue
		}
		if !recorded || nodeID == nil {
			continue
		}

		toDelete = append(toDelete, peerDelete{buildID: b.ID, nodeID: *nodeID})
	}

	if len(toDelete) > 0 {
		deleteCtx, deleteCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer deleteCancel()

		deleteErrs := make([]error, len(toDelete))
		var wg errgroup.Group
		wg.SetLimit(10)
		for i, peer := range toDelete {
			wg.Go(func() error {
				telemetry.ReportEvent(deleteCtx, "canceling running build", attribute.String("peer_build_id", peer.buildID.String()))
				if err := a.templateManager.DeleteBuild(deleteCtx, peer.buildID, templateID, teamClusterID, peer.nodeID); err != nil {
					telemetry.ReportErrorByCode(deleteCtx, http.StatusInternalServerError, "Error when canceling running build", err, telemetry.WithTemplateID(templateID), telemetry.WithBuildID(buildID.String()))
					deleteErrs[i] = fmt.Errorf("error when canceling running build %s: %w", peer.buildID, err)
				}

				return nil
			})
		}
		_ = wg.Wait()
		errs = append(errs, deleteErrs...)
	}

	return errors.Join(errs...)
}

func (a *APIStore) FailBlockedTemplateStart(c *gin.Context) {
	if c.Request.Method != http.MethodPost || c.FullPath() != "/v2/templates/:templateID/builds/:buildID" || c.GetHeader(templates.FailPendingOnBlockHeader) != "true" {
		return
	}
	if _, ok := auth.GetServiceIssuer(c); !ok {
		return
	}
	team, ok := auth.GetTeamInfo(c)
	if !ok || auth.CheckTeamBlocked(team) == nil {
		return
	}
	buildID, err := uuid.Parse(c.Param("buildID"))
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.Request.Context()), 5*time.Second)
	defer cancel()
	row, err := a.sqlcDB.GetTemplateBuildWithTemplate(ctx, queries.GetTemplateBuildWithTemplateParams{TemplateID: c.Param("templateID"), BuildID: buildID})
	if dberrors.IsNotFoundError(err) {
		return
	}
	if err == nil && row.ActiveEnv.TeamID == team.ID {
		_, err = a.templateManager.FailPendingBuild(ctx, buildID, types.BuildReason{Message: "Build could not start because the project is blocked."})
	}
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error recording blocked template start", err, telemetry.WithBuildID(buildID.String()))
		c.Header(apierrors.ShouldRetryHeader, "true")
	}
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

	if build.StatusGroup != types.BuildStatusGroupPending {
		err := fmt.Errorf("build is not in waiting state - current state: %s", build.StatusGroup)
		if build.StatusGroup == types.BuildStatusGroupInProgress || build.StatusGroup == types.BuildStatusGroupReady {
			err = fmt.Errorf("%w: %w", templatebuilds.ErrBuildAlreadyStarted, err)
		}
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "build is not in waiting state", err, telemetry.WithTemplateID(templateID))

		return false, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "build is not in waiting state", Err: err, Retryable: apierrors.NoRetry}
	}

	storedDockerfile, startCmd, readyCmd := dockerfileStoreFor(source)
	stepsMarshalled, err := json.Marshal(storedDockerfile)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when processing steps", err, telemetry.WithTemplateID(templateID))

		return false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when processing steps: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	request, prepareErr := a.templateManager.PrepareTemplate(ctx, templatemanager.CreateTemplateInput{
		TeamID:         team.ID,
		TeamSlug:       team.Slug,
		TemplateID:     templateID,
		BuildID:        buildUUID,
		VCpuCount:      build.Vcpu,
		DiskSizeMB:     team.Limits.DiskMb,
		FreeDiskSizeMB: build.FreeDiskSizeMb,
		MemoryMB:       build.RamMb,
		MaxVCpuCount:   build.MaxVcpu,
		MaxMemoryMB:    build.MaxRamMb,
		Source:         source,
		Version:        templateVersion,
	})
	if prepareErr != nil {
		return false, a.failPreparedTemplateBuild(ctx, templateID, buildUUID, prepareErr)
	}

	// The base that PrepareTemplate resolved for the builder, so that the
	// claim records that same build when it is a sandbox's.
	var fromBuildID *uuid.UUID
	if base := request.GetTemplate().GetFromTemplate().GetBuildID(); base != "" {
		parsed, err := uuid.Parse(base)
		if err != nil {
			return false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when starting template build", Err: fmt.Errorf("resolved base build %q: %w", base, err), Retryable: apierrors.NoRetry}
		}
		fromBuildID = &parsed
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

			return false, &api.APIError{Code: http.StatusServiceUnavailable, ClientMsg: "No template builder supports resizable templates yet", Err: err, Retryable: apierrors.CanRetry}
		}

		telemetry.ReportCriticalError(ctx, "error when getting available build client", err, telemetry.WithTemplateID(templateID))

		return false, &api.APIError{Code: http.StatusServiceUnavailable, ClientMsg: "Error when getting available build client", Err: err, Retryable: apierrors.CanRetry}
	}

	machineInfo := builderNode.GetMachineInfo()
	concurrentBuilds, apiErr := a.claimAndLoadConcurrentBuilds(ctx, templateID, queries.ClaimPendingTemplateBuildParams{
		StartCmd:        startCmd,
		ReadyCmd:        readyCmd,
		Dockerfile:      new(string(stepsMarshalled)),
		ClusterNodeID:   new(builderNode.NodeID),
		CpuArchitecture: new(machineInfo.CPUArchitecture),
		CpuFamily:       new(machineInfo.CPUFamily),
		CpuModel:        new(machineInfo.CPUModel),
		CpuModelName:    new(machineInfo.CPUModelName),
		CpuFlags:        machineInfo.CPUFlags,
		FromBuildID:     fromBuildID,
		BuildUuid:       buildUUID,
	})
	if apiErr != nil {
		return false, apiErr
	}

	if err := a.cancelConcurrentBuilds(ctx, templateID, buildUUID, clusterID, concurrentBuilds); err != nil {
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, failErr := a.templateManager.SetTerminalStatus(writeCtx, buildUUID, types.BuildStatusGroupFailed, &templatemanagergrpc.TemplateBuildStatusReason{
			Message: fmt.Sprintf("error when canceling concurrent builds: %s", err),
		}); failErr != nil {
			telemetry.ReportCriticalError(writeCtx, "error recording template build status", failErr, telemetry.WithBuildID(buildID))
		}

		return false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error during template build request", Err: err, Retryable: apierrors.NoRetry}
	}

	outcome, createErr := a.templateManager.CreateTemplate(ctx, clusterID, builderNode.NodeID, minVersion, request)
	if outcome == templatemanager.DispatchAccepted {
		return true, a.completeDispatchedBuild(ctx, templateID, buildUUID, clusterID, builderNode.NodeID)
	}

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	dispatched := outcome != templatemanager.DispatchNotAttempted
	if outcome == templatemanager.DispatchAmbiguous {
		row, err := a.sqlcDB.GetTemplateBuildWithTemplate(writeCtx, queries.GetTemplateBuildWithTemplateParams{
			TemplateID: templateID,
			BuildID:    buildUUID,
		})
		if (err == nil && row.EnvBuild.StatusGroup == types.BuildStatusGroupFailed) || dberrors.IsNotFoundError(err) {
			a.stopCancelledDispatch(ctx, buildUUID, templateID, clusterID, builderNode.NodeID)
		}
	} else {
		if _, err := a.templateManager.SetTerminalStatus(writeCtx, buildUUID, types.BuildStatusGroupFailed, &templatemanagergrpc.TemplateBuildStatusReason{
			Message: fmt.Sprintf("error when building template: %s", createErr),
		}); err != nil {
			telemetry.ReportCriticalError(writeCtx, "error recording template build status", err, telemetry.WithBuildID(buildID))

			return dispatched, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error recording template build status", Err: errors.Join(createErr, err), Retryable: apierrors.NoRetry}
		}
	}

	telemetry.ReportCriticalError(ctx, "build failed", createErr, telemetry.WithTemplateID(templateID))

	return dispatched, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when starting template build: %s", createErr), Err: createErr, Retryable: apierrors.NoRetry}
}

func (a *APIStore) failPreparedTemplateBuild(ctx context.Context, templateID string, buildUUID uuid.UUID, prepareErr error) *api.APIError {
	if ctx.Err() != nil {
		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when starting template build: %s", prepareErr), Err: prepareErr, Retryable: apierrors.CanRetry}
	}

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	reason := types.BuildReason{Message: fmt.Sprintf("error when building template: %s", prepareErr)}
	parentErr, isParentErr := errors.AsType[*templatemanager.FromTemplateError](prepareErr)
	if isParentErr {
		reason = types.BuildReason{Message: parentErr.Error(), Step: new("base")}
	}

	recorded, err := a.templateManager.FailPendingBuild(writeCtx, buildUUID, reason)
	if err != nil {
		telemetry.ReportCriticalError(writeCtx, "error recording template build status", err, telemetry.WithBuildID(buildUUID.String()))

		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error recording template build status", Err: errors.Join(prepareErr, err), Retryable: apierrors.NoRetry}
	}
	if !recorded {
		return a.buildStartConflict(ctx, templateID, buildUUID)
	}
	// Parent errors are reported through the build's base step.
	if isParentErr {
		return nil
	}

	telemetry.ReportCriticalError(ctx, "build failed", prepareErr, telemetry.WithTemplateID(templateID))

	return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error when starting template build: %s", prepareErr), Err: prepareErr, Retryable: apierrors.NoRetry}
}

func (a *APIStore) completeDispatchedBuild(ctx context.Context, templateID string, buildUUID uuid.UUID, clusterID uuid.UUID, nodeID string) *api.APIError {
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	current, err := a.sqlcDB.GetTemplateBuildWithTemplate(readCtx, queries.GetTemplateBuildWithTemplateParams{
		TemplateID: templateID,
		BuildID:    buildUUID,
	})
	switch {
	case err == nil && current.EnvBuild.StatusGroup == types.BuildStatusGroupInProgress:
		a.templateManager.StartBuildStatusSync(ctx, buildUUID, templateID, clusterID, nodeID)

		return nil
	case err == nil && current.EnvBuild.StatusGroup == types.BuildStatusGroupReady:
		return nil
	case err == nil || dberrors.IsNotFoundError(err):
		a.stopCancelledDispatch(ctx, buildUUID, templateID, clusterID, nodeID)

		return &api.APIError{Code: http.StatusConflict, ClientMsg: "Build is no longer pending", Err: fmt.Errorf("build %s ended during dispatch", buildUUID), Retryable: apierrors.NoRetry}
	default:
		// The build is already committed in_progress with its node, so periodic sync will adopt it.
		telemetry.ReportCriticalError(readCtx, "error verifying template build status", err, telemetry.WithBuildID(buildUUID.String()))
		a.templateManager.StartBuildStatusSync(ctx, buildUUID, templateID, clusterID, nodeID)

		return nil
	}
}

func (a *APIStore) stopCancelledDispatch(ctx context.Context, buildUUID uuid.UUID, templateID string, clusterID uuid.UUID, nodeID string) {
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := a.templateManager.DeleteBuild(deleteCtx, buildUUID, templateID, clusterID, nodeID); err != nil {
		logger.L().Warn(deleteCtx, "failed to stop build cancelled during dispatch",
			logger.WithBuildID(buildUUID.String()),
			logger.WithTemplateID(templateID),
			zap.Error(err),
		)
	}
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
