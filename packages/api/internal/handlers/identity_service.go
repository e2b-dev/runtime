package handlers

import (
	"context"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	"github.com/e2b-dev/infra/packages/api/pkg/identity"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
)

// IdentityService serves identity.Service with the REST security schemes'
// lookups.
type IdentityService struct {
	store *APIStore
}

var _ identity.Service = IdentityService{}

func NewIdentityService(store *APIStore) IdentityService {
	return IdentityService{store: store}
}

func (s IdentityService) ResolveAPIKey(ctx context.Context, key string) (identity.Team, error) {
	team, apiErr := s.store.authService.LookupAPIKey(ctx, key)
	if apiErr != nil {
		return identity.Team{}, apiErr
	}

	resolved := identityTeam(team)
	resolved.APIKeyID = team.APIKeyID

	return resolved, nil
}

func (s IdentityService) ResolveTeam(ctx context.Context, teamID uuid.UUID) (identity.Team, error) {
	team, apiErr := authservice.LookupTeamByID(ctx, s.store.authService, teamID)
	if apiErr != nil {
		return identity.Team{}, apiErr
	}

	return identityTeam(team), nil
}

func (s IdentityService) ResolveUser(ctx context.Context, token, teamID string) (identity.User, error) {
	userID, apiErr := s.store.authService.LookupAuthProviderUser(ctx, token)
	if apiErr != nil {
		return identity.User{}, apiErr
	}
	team, apiErr := s.store.authService.LookupAuthProviderTeam(ctx, userID, teamID)
	if apiErr != nil {
		return identity.User{}, apiErr
	}

	return identity.User{
		ID: userID, Team: identityTeam(team),
		ReadOnly: team.ReadOnly(), Owner: team.Role == types.TeamRoleOwner,
	}, nil
}

func identityTeam(team *types.Team) identity.Team {
	result := identity.Team{
		ID:            team.ID,
		Blocked:       team.IsBlocked,
		RemoteCluster: team.ClusterID != nil && *team.ClusterID != consts.LocalClusterID,
	}
	if team.IsBlocked && team.BlockedReason != nil {
		result.BlockedReason = *team.BlockedReason
	}

	return result
}
