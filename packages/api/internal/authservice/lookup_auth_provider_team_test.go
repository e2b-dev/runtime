package authservice

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	authqueries "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth/queries"
	db "github.com/e2b-dev/infra/packages/api/internal/db/readmodel"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

type recordingMemberStore struct {
	staticAuthStore

	mu      sync.Mutex
	teamIDs []string
}

func (s *recordingMemberStore) GetTeamByIDAndUserID(_ context.Context, _ uuid.UUID, teamID string) (*types.Team, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.teamIDs = append(s.teamIDs, teamID)

	parsed, err := uuid.Parse(teamID)
	if err != nil {
		return nil, err
	}

	return db.NewTeam(authqueries.GetTeamByTeamIDRow{ID: parsed}), nil
}

func (s *recordingMemberStore) lookups() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.teamIDs...)
}

// The team header may carry the public project ID. Both spellings must share
// one cache entry, or evicting a removed member by UUID would leave the
// project-ID entry authorizing them until it expires.
func TestLookupAuthProviderTeamKeysBothSpellingsByUUID(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	teamID := uuid.MustParse("f47ac10b-58cc-4372-a567-0e02b2c3d479")
	projectID := id.ProjectID(teamID).String()

	store := &recordingMemberStore{}
	service := &AuthService{store: store, teamCache: newAuthCache(redis_utils.SetupInstance(t))}

	validate := func(header string) (*types.Team, *APIError) {
		return service.LookupAuthProviderTeam(t.Context(), userID, header)
	}

	team, apiErr := validate(projectID)
	require.Nil(t, apiErr)
	require.Equal(t, teamID, team.ID)
	require.Equal(t, []string{teamID.String()}, store.lookups(), "the store is queried by UUID")

	team, apiErr = validate(teamID.String())
	require.Nil(t, apiErr)
	require.Equal(t, teamID, team.ID)
	require.Len(t, store.lookups(), 1, "the UUID spelling hits the project-ID entry")

	service.InvalidateTeamMemberCache(t.Context(), userID, teamID.String())

	_, apiErr = validate(projectID)
	require.Nil(t, apiErr)
	require.Len(t, store.lookups(), 2, "evicting by UUID evicts the project-ID spelling")

	_, apiErr = validate(id.WorkspaceID(teamID).String())
	require.NotNil(t, apiErr)
	require.Equal(t, http.StatusUnauthorized, apiErr.Code)
	require.Len(t, store.lookups(), 2, "a malformed team ID never reaches the store")
}

type failingMemberStore struct {
	staticAuthStore

	err error
}

func (s failingMemberStore) GetTeamByIDAndUserID(context.Context, uuid.UUID, string) (*types.Team, error) {
	return nil, s.err
}

func TestLookupAuthProviderTeamTellsANonMemberFromAFailedLookup(t *testing.T) {
	t.Parallel()

	testCases := map[string]struct {
		storeErr error
		wantCode int
	}{
		"not a member": {
			storeErr: fmt.Errorf("failed to get team from teamID and userID key: %w", pgx.ErrNoRows),
			wantCode: http.StatusUnauthorized,
		},
		"failed lookup": {
			storeErr: errors.New("failed to get team from teamID and userID key: connection refused"),
			wantCode: http.StatusInternalServerError,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			service := &AuthService{
				store:     failingMemberStore{err: tc.storeErr},
				teamCache: newAuthCache(redis_utils.SetupInstance(t)),
			}

			team, apiErr := service.LookupAuthProviderTeam(t.Context(), uuid.New(), uuid.NewString())

			require.Nil(t, team)
			require.NotNil(t, apiErr)
			require.Equal(t, tc.wantCode, apiErr.Code)
		})
	}
}
