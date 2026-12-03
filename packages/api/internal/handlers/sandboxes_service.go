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
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
)

// SandboxesService serves sandboxes.Service with the REST handlers' cores.
type SandboxesService struct {
	store *APIStore
}

var _ sandboxes.Service = (*SandboxesService)(nil)

func NewSandboxesService(store *APIStore) *SandboxesService {
	return &SandboxesService{store: store}
}

// loadTeam returns ctx with the team's feature-flag context, the context a
// REST request gives the core.
func (s SandboxesService) loadTeam(ctx context.Context, teamID uuid.UUID) (context.Context, *api.APIError) {
	team, err := s.store.authService.GetTeamByIDIncludingBanned(ctx, teamID)
	if err != nil {
		if dberrors.IsNotFoundError(err) {
			return ctx, &api.APIError{Code: http.StatusNotFound, ClientMsg: "Team not found", Err: err}
		}

		return ctx, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Backend authentication failed", Err: fmt.Errorf("failed getting team: %w", err)}
	}

	return featureflags.AddToContext(ctx, middleware.TeamFlagContext(team)), nil
}

func (s SandboxesService) Create(context.Context, uuid.UUID, sandboxes.CreateSandboxRequest) (sandboxes.Sandbox, error) {
	return sandboxes.Sandbox{}, notImplemented("create")
}

func (s SandboxesService) Kill(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return asError(apiErr)
	}

	return asError(s.store.killSandbox(ctx, teamID, sandboxID))
}

func (s SandboxesService) Pause(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return asError(apiErr)
	}

	return asError(s.store.pauseSandbox(ctx, teamID, sandboxID, pauseOptions{}))
}

func (s SandboxesService) Resume(context.Context, uuid.UUID, string, time.Duration) (sandboxes.Sandbox, error) {
	return sandboxes.Sandbox{}, notImplemented("resume")
}

// requestContext bounds a call as the REST API bounds a request.
func requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, cfg.RequestTimeout, sharedmiddleware.ErrRequestTimeout)
}

// asError returns apiErr as an error, nil when apiErr is nil. An error without
// Err gets its client message as Err, since APIError.Error formats Err.
func asError(apiErr *api.APIError) error {
	if apiErr == nil {
		return nil
	}
	if apiErr.Err == nil {
		withErr := *apiErr
		withErr.Err = errors.New(apiErr.ClientMsg)

		return &withErr
	}

	return apiErr
}

func notImplemented(method string) *api.APIError {
	return &api.APIError{Code: http.StatusNotImplemented, ClientMsg: "Not implemented", Err: errors.New(method + " is not implemented")}
}
