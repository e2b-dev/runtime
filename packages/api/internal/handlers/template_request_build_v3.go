package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/template"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type teamTemplateRegistration struct {
	Name          string
	Tags          []string
	CpuCount      *int32
	MaxCpuCount   *int32
	MemoryMB      *int32
	MaxMemoryMB   *int32
	MinFreeDiskMb *int32
	FixedSize     bool
	RequireLocal  bool
}

// PostV3Templates triggers a new template build
func (a *APIStore) PostV3Templates(c *gin.Context, _ api.PostV3TemplatesParams) {
	ctx := c.Request.Context()

	var body api.TemplateBuildRequestV3
	// ShouldBind, unlike Bind, leaves the response uncommitted so Should-Retry can still be set.
	if err := c.ShouldBind(&body); err != nil {
		apierrors.SendAPIError(c, &apierrors.APIError{
			Code:      http.StatusBadRequest,
			ClientMsg: fmt.Sprintf("Invalid request body: error when parsing request: %s", err),
			Retryable: apierrors.NoRetry,
		})
		telemetry.ReportCriticalError(ctx, "invalid request body", err)

		return
	}

	idempotency.Execute(c, body, func() *apierrors.APIError {
		t, apiErr := requestTemplateBuild(ctx, c, a, body)
		if apiErr != nil {
			return apiErr
		}
		c.JSON(http.StatusAccepted, t)

		return nil
	})
}

func requestTemplateBuild(ctx context.Context, c *gin.Context, a *APIStore, body api.TemplateBuildRequestV3) (*api.TemplateRequestResponseV3, *api.APIError) {
	telemetry.ReportEvent(ctx, "started environment build")

	// Prepare info for rebuilding env
	team, apiErr := a.GetTeam(ctx, c, body.TeamID)
	if apiErr != nil {
		telemetry.ReportCriticalError(ctx, "error when getting team, limits", apiErr.Err)

		return nil, apiErr
	}
	// Determine the input based on which field is provided
	var input string
	switch {
	case body.Name != nil:
		input = *body.Name
	case body.Alias != nil:
		// Deprecated: handle alias field for backward compatibility
		input = *body.Alias
	default:
		telemetry.ReportError(ctx, "name is required", nil)

		return nil, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Name is required", Retryable: apierrors.NoRetry}
	}

	registered, identifier, apiErr := a.registerTeamTemplate(ctx, team, teamTemplateRegistration{
		Name:          input,
		Tags:          utils.DerefOrDefault(body.Tags, nil),
		CpuCount:      body.CpuCount,
		MaxCpuCount:   body.MaxCpuCount,
		MemoryMB:      body.MemoryMB,
		MaxMemoryMB:   body.MaxMemoryMB,
		MinFreeDiskMb: body.MinFreeDiskMb,
	})
	if apiErr != nil {
		return nil, apiErr
	}

	posthogCtx, span := tracer.Start(ctx, "posthog-analytics")
	defer span.End()
	properties := a.posthog.GetPackageToPosthogProperties(&c.Request.Header)
	a.posthog.IdentifyAnalyticsTeam(posthogCtx, team.ID.String(), team.Name)
	a.posthog.CreateAnalyticsTeamEvent(posthogCtx, team.ID.String(), "submitted environment build request", properties.
		Set("environment", registered.TemplateID).
		Set("build_id", registered.BuildID).
		Set("alias", identifier).
		Set("tags", registered.Tags),
	)
	span.End()

	return templateRequestResponseV3(registered), nil
}

func (a *APIStore) registerTeamTemplate(ctx context.Context, team *authtypes.Team, req teamTemplateRegistration) (*template.RegisterBuildResponse, string, *api.APIError) {
	identifier, tag, err := id.ParseName(req.Name)
	if err != nil {
		telemetry.ReportError(ctx, "invalid name", err)

		return nil, "", &api.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Invalid name: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	if err := id.ValidateNamespaceMatchesTeam(identifier, team.Slug); err != nil {
		return nil, "", &api.APIError{Code: http.StatusBadRequest, ClientMsg: err.Error(), Err: err, Retryable: apierrors.NoRetry}
	}

	allTags := req.Tags
	if tag != nil {
		allTags = append([]string{*tag}, allTags...)
	}

	tags, err := id.ValidateAndDeduplicateTags(allTags)
	if err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "invalid tag", err)

		return nil, "", &api.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Invalid tag: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}

	currentCluster, err := a.sqlcDB.GetTeamClusterForTemplateBuild(ctx, team.ID)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when getting team cluster", err)

		return nil, "", &api.APIError{
			Code:      http.StatusInternalServerError,
			ClientMsg: "Error when checking the team's cluster",
			Err:       err,
			Retryable: apierrors.CanRetry,
		}
	}
	clusterID := clusters.WithClusterFallback(currentCluster)
	if req.RequireLocal && clusterID != consts.LocalClusterID {
		return nil, "", &api.APIError{
			Code:      http.StatusForbidden,
			ClientMsg: "Managed image unavailable for this project",
			Err:       errors.New("team does not use the local cluster"),
			Retryable: apierrors.NoRetry,
		}
	}

	findTemplateCtx, span := tracer.Start(ctx, "find-template-alias")
	defer span.End()
	templateID := id.Generate()
	// A template the team already owns keeps its visibility (below).
	public := a.config.TemplatesDefaultPublic
	replacesTemplateID := ""

	aliasInfo, metadata, err := a.templateCache.ResolveAliasWithMetadata(findTemplateCtx, identifier, team.Slug)
	switch {
	case err == nil && aliasInfo.TeamID == team.ID:
		public = metadata.Public
		if metadata.ClusterID != clusterID {
			if aliasInfo.MatchedIdentifier == id.WithNamespace(team.Slug, id.ExtractAlias(identifier)) {
				replacesTemplateID = aliasInfo.TemplateID
			}
		} else {
			templateID = aliasInfo.TemplateID
		}
	case err == nil || errors.Is(err, templatecache.ErrTemplateNotFound):
		// Either alias not found, or found but owned by different team (e.g. promoted template)
		// Team can create their own template with this alias in their namespace
	default:
		apiErr := templatecache.ErrorToAPIError(err, identifier)
		telemetry.ReportCriticalError(findTemplateCtx, "error when getting template alias", apiErr.Err)

		return nil, "", apiErr
	}
	span.End()

	// TODO(ENG-3852): Stop sending the firecracker/kernel versions from the API.
	// The orchestrator resolves them itself via the BuildFirecrackerVersion /
	// BuildKernelVersion feature flags (see packages/orchestrator/pkg/template/server/create_template.go).
	firecrackerVersion := a.featureFlags.StringFlag(ctx, featureflags.BuildFirecrackerVersion)
	kernelVersion := a.featureFlags.StringFlag(ctx, featureflags.BuildKernelVersion)
	buildReq := template.RegisterBuildData{
		ReplacesTemplateID: replacesTemplateID,
		Public:             public,
		ClusterID:          clusterID,
		TemplateID:         templateID,
		UserID:             nil,
		Team:               team,
		Alias:              &identifier,
		Tags:               tags,
		CpuCount:           req.CpuCount,
		MaxCpuCount:        req.MaxCpuCount,
		MaxMemoryMB:        req.MaxMemoryMB,
		MemoryMB:           req.MemoryMB,
		FixedSize:          req.FixedSize,
		MinFreeDiskMb:      req.MinFreeDiskMb,
		Version:            templates.TemplateV2LatestVersion,
		KernelVersion:      kernelVersion,
		FirecrackerVersion: firecrackerVersion,
	}

	registered, apiError := template.RegisterBuild(ctx, a.templateCache, a.sqlcDB, a.featureFlags, buildReq)
	if apiError != nil {
		if replacesTemplateID != "" {
			a.templateCache.InvalidateAlias(context.WithoutCancel(ctx), &team.Slug, id.ExtractAlias(identifier))
		}
		telemetry.ReportErrorByCode(ctx, apiError.Code, "error when requesting template build", apiError.Err, telemetry.WithTemplateID(templateID))

		return nil, "", apiError
	}

	// Invalidate aliases to prevent stale NotFound entries
	for _, alias := range registered.Aliases {
		a.templateCache.InvalidateAlias(context.WithoutCancel(ctx), &team.Slug, alias)
	}

	return registered, identifier, nil
}

func templateRequestResponseV3(registered *template.RegisterBuildResponse) *api.TemplateRequestResponseV3 {
	return &api.TemplateRequestResponseV3{
		TemplateID: registered.TemplateID,
		BuildID:    registered.BuildID,
		Aliases:    registered.Aliases,
		Names:      registered.Names,
		Tags:       registered.Tags,
		Public:     registered.Public,
	}
}
