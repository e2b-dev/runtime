package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/middleware"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	sharedUtils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// SandboxesService serves sandboxes.Service with the REST handlers' cores.
type SandboxesService struct {
	store *APIStore
}

var _ sandboxes.Service = (*SandboxesService)(nil)

func NewSandboxesService(store *APIStore) *SandboxesService {
	return &SandboxesService{store: store}
}

// loadTeam returns the team and ctx with the team's feature-flag context, the
// context a REST request gives the core.
func (s SandboxesService) loadTeam(ctx context.Context, teamID uuid.UUID) (context.Context, *types.Team, *api.APIError) {
	team, err := s.store.authService.GetTeamByIDIncludingBanned(ctx, teamID)
	if err != nil {
		if dberrors.IsNotFoundError(err) {
			return ctx, nil, &api.APIError{Code: http.StatusNotFound, ClientMsg: "Team not found", Err: err}
		}

		return ctx, nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Backend authentication failed", Err: fmt.Errorf("failed getting team: %w", err)}
	}

	return featureflags.AddToContext(ctx, middleware.TeamFlagContext(team)), team, nil
}

// refuseBlockedTeam refuses a banned or blocked team with the status and
// message the REST API gives it.
func refuseBlockedTeam(team *types.Team) *api.APIError {
	err := auth.CheckTeamBanned(*team.Team)
	if err == nil {
		err = auth.CheckTeamBlocked(team)
	}
	if err == nil {
		return nil
	}

	return &api.APIError{Code: http.StatusForbidden, ClientMsg: err.Error(), Err: fmt.Errorf("%w: %w", sandboxes.ErrTeamBlocked, err)}
}

func (s SandboxesService) Create(ctx context.Context, teamID uuid.UUID, req sandboxes.CreateSandboxRequest) (sandboxes.Sandbox, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	if req.Key == "" {
		sbx, apiErr := s.create(ctx, team, req)

		return sbx, asError(ctx, apiErr)
	}
	sbx, apiErr := idempotency.Run(ctx, s.store.redisClient, s.store.featureFlags, teamID.String(), req.Key, createFingerprint(team, req, false), func() (sandboxes.Sandbox, *api.APIError) {
		sbx, apiErr := s.create(ctx, team, req)

		return sbx, withCause(ctx, apiErr)
	}, createReplayMarkers(teamID)...)

	return sbx, asError(ctx, apiErr)
}

func createReplayMarkers(teamID uuid.UUID) []error {
	return []error{sandboxes.ErrTemplateRefused, sandbox.ErrSandboxKilled, &sandbox.LimitExceededError{TeamID: teamID}, sharedmiddleware.ErrRequestTimeout}
}

func (s SandboxesService) create(ctx context.Context, team *types.Team, req sandboxes.CreateSandboxRequest) (sandboxes.Sandbox, *api.APIError) {
	params := createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: req.TemplateID, AllowInternetAccess: req.AllowInternetAccess}}
	if req.AllowPublicTraffic != nil {
		params.Network = &api.SandboxNetworkConfig{AllowPublicTraffic: req.AllowPublicTraffic}
	}
	if req.Timeout > 0 {
		params.Timeout = new(int32(req.Timeout / time.Second))
	}
	if len(req.Metadata) > 0 {
		params.Metadata = new(api.SandboxMetadata(req.Metadata))
	}
	if len(req.EnvVars) > 0 {
		params.EnvVars = new(api.EnvVars(req.EnvVars))
	}
	sbx, apiErr := s.store.startNewSandbox(ctx, team, params)
	if apiErr != nil {
		return sandboxes.Sandbox{}, apiErr
	}
	result := sandboxResult(toAPISandbox(*sbx))
	result.State, result.EndTime = sandboxes.StateRunning, sbx.EndTime

	return result, nil
}

func (s SandboxesService) Get(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandboxes.Sandbox, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	detail, apiErr := s.store.getSandbox(ctx, team, sandboxID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	var allowPublicAccess *bool
	if detail.Network != nil {
		allowPublicAccess = detail.Network.AllowPublicTraffic
	}
	trafficAccessToken, apiErr := s.store.accessTokenGenerator.TrafficAccessTokenFor(detail.SandboxID, allowPublicAccess)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}

	sbx := sandboxDetailResult(detail)
	sbx.TrafficAccessToken = trafficAccessToken

	return sbx, nil
}

func (s SandboxesService) Kill(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, _, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}

	return asError(ctx, s.store.killSandbox(ctx, teamID, sandboxID, "", ""))
}

func (s SandboxesService) Pause(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return asError(ctx, apiErr)
	}

	return asError(ctx, s.store.pauseSandbox(ctx, teamID, sandboxID, pauseOptions{}))
}

func (s SandboxesService) Resume(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (sandboxes.Sandbox, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	var params resumeSandboxParams
	if timeout > 0 {
		params.Timeout = new(int32(timeout / time.Second))
	}
	sbx, apiErr := s.store.resumeSandbox(ctx, team, sandboxID, params)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}

	return sandboxResult(sbx), nil
}

func (s SandboxesService) SetTimeout(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (time.Time, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}
	endTime, apiErr := s.store.setSandboxTimeout(ctx, teamID, sandboxID, timeout)
	if apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}

	return endTime, nil
}

func (s SandboxesService) CheckTemplate(ctx context.Context, teamID uuid.UUID, templateRef string) (sandboxes.Template, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Template{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return sandboxes.Template{}, asError(ctx, apiErr)
	}
	tmpl, build, apiErr := s.store.checkTemplate(ctx, team, templateRef)
	if apiErr != nil {
		return sandboxes.Template{}, asError(ctx, apiErr)
	}

	return sandboxes.Template{ID: tmpl.TemplateID, EnvdVersion: *build.EnvdVersion}, nil
}

func sandboxResult(sbx *api.Sandbox) sandboxes.Sandbox {
	return sandboxes.Sandbox{
		SandboxID:          sbx.SandboxID,
		TemplateID:         sbx.TemplateID,
		EnvdVersion:        sbx.EnvdVersion,
		EnvdAccessToken:    sharedUtils.FromPtr(sbx.EnvdAccessToken),
		TrafficAccessToken: sharedUtils.FromPtr(sbx.TrafficAccessToken),
		Domain:             sharedUtils.FromPtr(sbx.Domain),
		State:              sandboxes.StateRunning,
	}
}

func sandboxDetailResult(detail *api.SandboxDetail) sandboxes.Sandbox {
	sbx := sandboxes.Sandbox{
		SandboxID:   detail.SandboxID,
		TemplateID:  detail.TemplateID,
		EnvdVersion: detail.EnvdVersion,
		Domain:      sharedUtils.FromPtr(detail.Domain),
		State:       sandboxes.State(detail.State),
		Metadata:    sharedUtils.FromPtr(detail.Metadata),
	}
	if detail.State != api.Paused {
		sbx.EndTime = detail.EndAt
	}

	return sbx
}

// requestContext bounds a call as the REST API bounds a request.
func requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return requestContextWithin(ctx, cfg.RequestTimeout)
}

func requestContextWithin(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, timeout, sharedmiddleware.ErrRequestTimeout)
}

// asError returns withCause(ctx, apiErr) as an error, nil when apiErr is nil.
func asError(ctx context.Context, apiErr *api.APIError) error {
	if apiErr == nil {
		return nil
	}

	return withCause(ctx, apiErr)
}

// withCause returns a copy of apiErr, nil when apiErr is nil. An error without
// Err gets its client message as Err, since APIError.Error formats Err. A
// server error returned after ctx ended carries ctx's cause, which some cores
// drop.
func withCause(ctx context.Context, apiErr *api.APIError) *api.APIError {
	if apiErr == nil {
		return nil
	}
	withErr := *apiErr
	if withErr.Err == nil {
		withErr.Err = errors.New(apiErr.ClientMsg)
	}
	if ctx.Err() != nil && apiErr.Code >= http.StatusInternalServerError && !errors.Is(withErr.Err, context.Cause(ctx)) {
		withErr.Err = errors.Join(withErr.Err, context.Cause(ctx))
	}

	return &withErr
}
