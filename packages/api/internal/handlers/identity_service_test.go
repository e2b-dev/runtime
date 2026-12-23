package handlers

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	"github.com/e2b-dev/infra/packages/api/pkg/identity"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
)

type identityLookups struct {
	authservice.Service

	team    *types.Team
	userID  uuid.UUID
	userErr *authservice.APIError
	teamErr *authservice.APIError

	gotUserID uuid.UUID
	gotTeamID string
}

func (s *identityLookups) LookupAPIKey(context.Context, string) (*types.Team, *authservice.APIError) {
	return s.team, s.teamErr
}

func (s *identityLookups) ValidateAPIKey(context.Context, *gin.Context, string) (*types.Team, *authservice.APIError) {
	return s.team, s.teamErr
}

func (s *identityLookups) GetTeamByID(_ context.Context, teamID uuid.UUID) (*types.Team, error) {
	s.gotTeamID = teamID.String()

	return s.team, nil
}

func (s *identityLookups) LookupAuthProviderUser(context.Context, string) (uuid.UUID, *authservice.APIError) {
	return s.userID, s.userErr
}

func (s *identityLookups) LookupAuthProviderTeam(_ context.Context, userID uuid.UUID, teamID string) (*types.Team, *authservice.APIError) {
	s.gotUserID, s.gotTeamID = userID, teamID

	return s.team, s.teamErr
}

func TestIdentityServiceResolveAPIKeyReportsTheBlockedState(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	keyID := uuid.New()
	reason := "unpaid invoice"
	lookups := &identityLookups{team: &types.Team{APIKeyID: keyID, Team: &teamdata.Team{ID: teamID, IsBlocked: true, BlockedReason: &reason}}}

	team, err := NewIdentityService(&APIStore{authService: lookups}).ResolveAPIKey(t.Context(), "e2b_key")
	require.NoError(t, err)
	require.Equal(t, identity.Team{ID: teamID, APIKeyID: keyID, Blocked: true, BlockedReason: reason}, team)
}

func TestIdentityServiceResolveAPIKeyKeepsTheRESTError(t *testing.T) {
	t.Parallel()

	refused := &authservice.APIError{Code: http.StatusForbidden, ClientMsg: "team is banned", Err: errors.New("banned")}
	lookups := &identityLookups{teamErr: refused}

	_, err := NewIdentityService(&APIStore{authService: lookups}).ResolveAPIKey(t.Context(), "e2b_key")
	require.ErrorIs(t, err, refused)
}

func TestIdentityServiceResolveTeam(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	reason := "unpaid invoice"
	localCluster := consts.LocalClusterID
	remoteCluster := uuid.New()
	for name, tc := range map[string]struct {
		clusterID *uuid.UUID
		want      identity.Team
	}{
		"active":               {want: identity.Team{ID: teamID}},
		"blocked":              {want: identity.Team{ID: teamID, Blocked: true, BlockedReason: reason}},
		"in the local cluster": {clusterID: &localCluster, want: identity.Team{ID: teamID}},
		"in a remote cluster":  {clusterID: &remoteCluster, want: identity.Team{ID: teamID, RemoteCluster: true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lookups := &identityLookups{team: &types.Team{Team: &teamdata.Team{ID: teamID, IsBlocked: tc.want.Blocked, BlockedReason: &reason, ClusterID: tc.clusterID}}}
			team, err := NewIdentityService(&APIStore{authService: lookups}).ResolveTeam(t.Context(), teamID)
			require.NoError(t, err)
			assert.Equal(t, teamID.String(), lookups.gotTeamID)
			assert.Equal(t, tc.want, team)
		})
	}
}

func TestIdentityServiceResolveUserResolvesTheTokensUserInTheTeam(t *testing.T) {
	t.Parallel()

	userID, teamID := uuid.New(), uuid.New()
	lookups := &identityLookups{
		userID: userID,
		team:   &types.Team{Team: &teamdata.Team{ID: teamID}, Role: types.TeamRoleViewer},
	}

	user, err := NewIdentityService(&APIStore{authService: lookups}).ResolveUser(t.Context(), "token", teamID.String())
	require.NoError(t, err)
	require.Equal(t, identity.User{ID: userID, Team: identity.Team{ID: teamID}, ReadOnly: true}, user)
	require.Equal(t, userID, lookups.gotUserID)
	require.Equal(t, teamID.String(), lookups.gotTeamID)

	for role, owner := range map[string]bool{types.TeamRoleOwner: true, types.TeamRoleMember: false, "": false, "unknown": false} {
		lookups.team.Role = role
		resolved, err := NewIdentityService(&APIStore{authService: lookups}).ResolveUser(t.Context(), "token", teamID.String())
		require.NoError(t, err)
		assert.Equal(t, owner, resolved.Owner, "role %q", role)
	}
}

func TestIdentityServiceResolveUserStopsAtARejectedToken(t *testing.T) {
	t.Parallel()

	rejected := &authservice.APIError{Code: http.StatusUnauthorized, ClientMsg: "Backend authentication failed", Err: errors.New("bad token")}
	lookups := &identityLookups{userErr: rejected}

	_, err := NewIdentityService(&APIStore{authService: lookups}).ResolveUser(t.Context(), "token", uuid.NewString())
	require.ErrorIs(t, err, rejected)
	require.Empty(t, lookups.gotTeamID, "the team is not looked up for a rejected token")
}
