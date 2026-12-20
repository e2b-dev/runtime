package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/template"
	"github.com/e2b-dev/infra/packages/api/pkg/templatebuilds"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
)

// TemplateBuildsService serves templatebuilds.Service with the REST template
// build handlers' cores.
type TemplateBuildsService struct {
	store *APIStore
}

var _ templatebuilds.Service = (*TemplateBuildsService)(nil)

func NewTemplateBuildsService(store *APIStore) *TemplateBuildsService {
	return &TemplateBuildsService{store: store}
}

func (s TemplateBuildsService) loadUnblockedTeam(ctx context.Context, teamID uuid.UUID) (context.Context, *types.Team, *api.APIError) {
	ctx, team, apiErr := s.store.loadServiceTeam(ctx, teamID)
	if apiErr != nil {
		return ctx, nil, apiErr
	}
	if apiErr = refuseBlockedTeamAs(team, templatebuilds.ErrTeamBlocked); apiErr != nil {
		return ctx, nil, apiErr
	}

	return ctx, team, nil
}

func (s TemplateBuildsService) RequestBuild(ctx context.Context, teamID uuid.UUID, req templatebuilds.RequestBuildRequest) (templatebuilds.Build, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadUnblockedTeam(ctx, teamID)
	if apiErr != nil {
		return templatebuilds.Build{}, asError(ctx, apiErr)
	}
	if req.Key == "" {
		build, apiErr := s.store.requestTemplateBuild(ctx, team, req)

		return build, asError(ctx, apiErr)
	}
	build, apiErr := idempotency.Run(ctx, s.store.redisClient, s.store.featureFlags, teamID.String(), templateBuildKeyPrefix+req.Key, req, func() (templatebuilds.Build, *api.APIError) {
		build, apiErr := s.store.requestTemplateBuild(ctx, team, req)

		return build, withCause(ctx, apiErr)
	}, templatebuilds.ErrTemplateNotFound, sharedmiddleware.ErrRequestTimeout)

	return build, asError(ctx, apiErr)
}

// templateBuildKeyPrefix keeps a build request's idempotency keys apart from
// the team's other keyed requests. Keys allow only lowercase letters, digits
// and hyphens.
const templateBuildKeyPrefix = "template-build-"

func (s TemplateBuildsService) InitFileUpload(ctx context.Context, teamID uuid.UUID, templateID, hash string) (templatebuilds.FileUpload, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	if err := templates.ValidateFilesHash(hash); err != nil {
		telemetry.ReportErrorByCode(ctx, http.StatusBadRequest, "invalid files hash", err, telemetry.WithTemplateID(templateID), attribute.String("hash", hash))

		return templatebuilds.FileUpload{}, asError(ctx, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid files hash", Err: err, Retryable: apierrors.NoRetry})
	}
	ctx, team, apiErr := s.loadUnblockedTeam(ctx, teamID)
	if apiErr != nil {
		return templatebuilds.FileUpload{}, asError(ctx, apiErr)
	}
	tmpl, apiErr := s.store.getTeamTemplate(ctx, team.ID, templateID)
	if apiErr != nil {
		return templatebuilds.FileUpload{}, asError(ctx, apiErr)
	}
	resp, apiErr := s.store.initLayerFileUpload(ctx, clusters.WithClusterFallback(tmpl.ClusterID), team.ID, templateID, hash)
	if apiErr != nil {
		return templatebuilds.FileUpload{}, asError(ctx, apiErr)
	}

	return templatebuilds.FileUpload{Present: resp.GetPresent(), URL: resp.GetUrl(), Headers: resp.GetHeaders()}, nil
}

func (s TemplateBuildsService) StartBuild(ctx context.Context, teamID uuid.UUID, templateID string, buildID uuid.UUID, req templatebuilds.StartBuildRequest) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	body := startBuildBody(req)
	source, apiErr := parseTemplateBuildSourceV2(ctx, templateID, body)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}
	ctx, team, apiErr := s.loadUnblockedTeam(ctx, teamID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}
	row, apiErr := s.store.getTeamTemplateBuild(ctx, team.ID, templateID, buildID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}

	_, apiErr = s.store.startTemplateBuild(ctx, team, templateID, row.ActiveEnv.ClusterID, row.EnvBuild, source, templates.TemplateV2LatestVersion)

	return asError(ctx, apiErr)
}

func (s TemplateBuildsService) GetBuildStatus(ctx context.Context, teamID uuid.UUID, templateID string, buildID uuid.UUID) (templatebuilds.BuildStatus, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.store.loadServiceTeam(ctx, teamID)
	if apiErr != nil {
		return templatebuilds.BuildStatus{}, asError(ctx, apiErr)
	}
	row, apiErr := s.store.getTeamTemplateBuild(ctx, team.ID, templateID, buildID)
	if apiErr != nil {
		return templatebuilds.BuildStatus{}, asError(ctx, apiErr)
	}

	status := templatebuilds.BuildStatus{
		TemplateID: templateID,
		BuildID:    buildID,
		Status:     templatebuilds.Status(getCorrespondingTemplateBuildStatus(ctx, row.EnvBuild.StatusGroup)),
	}
	if reason := getAPIReason(row.EnvBuild.Reason); reason != nil {
		status.Reason = &templatebuilds.Reason{Message: templateBuildFailureMessage}
		if reason.Step != nil && *reason.Step != "" {
			status.Reason = &templatebuilds.Reason{Message: reason.Message, Step: *reason.Step}
		}
	}

	return status, nil
}

func (s TemplateBuildsService) DeleteTemplate(ctx context.Context, teamID uuid.UUID, templateID string) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.store.loadServiceTeam(ctx, teamID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}
	if _, apiErr := s.store.getTeamTemplate(ctx, team.ID, templateID); apiErr != nil {
		if !errors.Is(apiErr.Err, templatebuilds.ErrTemplateNotFound) {
			return asError(ctx, apiErr)
		}
		deleted, err := s.store.sqlcDB.IsDeletedTeamTemplate(ctx, queries.IsDeletedTeamTemplateParams{TemplateID: templateID, TeamID: team.ID})
		if err != nil {
			return asError(ctx, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when getting template", Err: err, Retryable: apierrors.CanRetry})
		}
		if deleted {
			return nil
		}

		return asError(ctx, apiErr)
	}

	return asError(ctx, s.store.deleteTeamTemplate(ctx, team.ID, templateID, http.StatusConflict))
}

// templateBuildFailureMessage replaces the reason of a failure that names no
// build step: such a reason can carry builder and network detail.
const templateBuildFailureMessage = "template build failed"

// requestTemplateBuild registers a waiting build of the team's template, or
// of a new one when req names none, in the team's cluster.
func (a *APIStore) requestTemplateBuild(ctx context.Context, team *types.Team, req templatebuilds.RequestBuildRequest) (templatebuilds.Build, *api.APIError) {
	currentCluster, err := a.sqlcDB.GetTeamClusterForTemplateBuild(ctx, team.ID)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when getting team cluster", err)

		return templatebuilds.Build{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when checking the team's cluster", Err: err, Retryable: apierrors.CanRetry}
	}
	clusterID := clusters.WithClusterFallback(currentCluster)

	templateID := req.TemplateID
	if templateID == "" {
		templateID = id.Generate()
	} else {
		tmpl, apiErr := a.getTeamTemplate(ctx, team.ID, templateID)
		if apiErr != nil {
			return templatebuilds.Build{}, apiErr
		}
		if clusters.WithClusterFallback(tmpl.ClusterID) != clusterID {
			return templatebuilds.Build{}, templatecache.ErrorToAPIError(templatecache.ErrClusterMismatch, templateID)
		}
	}

	registered, apiErr := template.RegisterBuild(ctx, a.templateCache, a.sqlcDB, a.featureFlags, template.RegisterBuildData{
		Public:             false,
		ClusterID:          clusterID,
		TemplateID:         templateID,
		Team:               team,
		CpuCount:           req.CPUCount,
		MemoryMB:           req.MemoryMB,
		Version:            templates.TemplateV2LatestVersion,
		KernelVersion:      a.featureFlags.StringFlag(ctx, featureflags.BuildKernelVersion),
		FirecrackerVersion: a.featureFlags.StringFlag(ctx, featureflags.BuildFirecrackerVersion),
	})
	if apiErr != nil {
		telemetry.ReportErrorByCode(ctx, apiErr.Code, "error when requesting template build", apiErr.Err, telemetry.WithTemplateID(templateID))

		return templatebuilds.Build{}, apiErr
	}
	buildID, err := uuid.Parse(registered.BuildID)
	if err != nil {
		return templatebuilds.Build{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when requesting template build", Err: err}
	}

	return templatebuilds.Build{TemplateID: registered.TemplateID, BuildID: buildID, Status: templatebuilds.StatusWaiting}, nil
}

func (a *APIStore) getTeamTemplate(ctx context.Context, teamID uuid.UUID, templateID string) (queries.GetTemplateByIDWithAliasesRow, *api.APIError) {
	tmpl, err := a.sqlcDB.GetTemplateByIDWithAliases(ctx, templateID)
	if err != nil && !dberrors.IsNotFoundError(err) {
		return queries.GetTemplateByIDWithAliasesRow{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when getting template", Err: err, Retryable: apierrors.CanRetry}
	}
	if err == nil && (tmpl.TeamID != teamID || tmpl.Source != "template") {
		err = errNotTeamTemplate
	}
	if err != nil {
		return queries.GetTemplateByIDWithAliasesRow{}, templateNotFound(templateID, err)
	}

	return tmpl, nil
}

var errNotTeamTemplate = errors.New("the template is not a template of the team")

func templateNotFound(templateID string, err error) *api.APIError {
	return &api.APIError{Code: http.StatusNotFound, ClientMsg: fmt.Sprintf("template '%s' not found", templateID), Err: fmt.Errorf("%w: %w", templatebuilds.ErrTemplateNotFound, err), Retryable: apierrors.NoRetry}
}

func (a *APIStore) getTeamTemplateBuild(ctx context.Context, teamID uuid.UUID, templateID string, buildID uuid.UUID) (queries.GetTemplateBuildWithTemplateRow, *api.APIError) {
	if _, apiErr := a.getTeamTemplate(ctx, teamID, templateID); apiErr != nil {
		return queries.GetTemplateBuildWithTemplateRow{}, apiErr
	}
	row, err := a.sqlcDB.GetTemplateBuildWithTemplate(ctx, queries.GetTemplateBuildWithTemplateParams{TemplateID: templateID, BuildID: buildID})
	if err == nil && row.ActiveEnv.TeamID != teamID {
		return queries.GetTemplateBuildWithTemplateRow{}, templateNotFound(templateID, errNotTeamTemplate)
	}
	if err != nil {
		if dberrors.IsNotFoundError(err) {
			return queries.GetTemplateBuildWithTemplateRow{}, &api.APIError{Code: http.StatusNotFound, ClientMsg: fmt.Sprintf("Build '%s' not found", buildID), Err: fmt.Errorf("%w: %w", templatebuilds.ErrBuildNotFound, err), Retryable: apierrors.NoRetry}
		}

		return queries.GetTemplateBuildWithTemplateRow{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when getting template build", Err: err, Retryable: apierrors.CanRetry}
	}

	return row, nil
}

func startBuildBody(req templatebuilds.StartBuildRequest) api.TemplateBuildStartV2 {
	steps := make([]api.TemplateStep, 0, len(req.Steps))
	for _, step := range req.Steps {
		apiStep := api.TemplateStep{Type: step.Type, Force: step.Force, FilesHash: step.FilesHash}
		if step.Args != nil {
			apiStep.Args = new(step.Args)
		}
		steps = append(steps, apiStep)
	}
	body := api.TemplateBuildStartV2{Steps: &steps, Force: new(req.Force)}
	if req.FromImage != "" {
		body.FromImage = new(req.FromImage)
	}
	if req.FromTemplate != "" {
		body.FromTemplate = new(req.FromTemplate)
	}
	if req.StartCmd != "" {
		body.StartCmd = new(req.StartCmd)
	}
	if req.ReadyCmd != "" {
		body.ReadyCmd = new(req.ReadyCmd)
	}

	return body
}
