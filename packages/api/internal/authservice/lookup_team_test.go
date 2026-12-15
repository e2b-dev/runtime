package authservice

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

type teamLookupStore struct {
	staticAuthStore

	team *types.Team
	err  error
}

func (s teamLookupStore) GetTeamByID(context.Context, uuid.UUID) (*types.Team, error) {
	return s.team, s.err
}

func TestLookupTeamByID(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	for name, tc := range map[string]struct {
		store teamLookupStore
		code  int
	}{
		"banned":    {teamLookupStore{err: &auth.TeamForbiddenError{Message: "team is banned"}}, http.StatusForbidden},
		"deleted":   {teamLookupStore{team: &types.Team{Team: &teamdata.Team{ID: id, DeletedAt: new(time.Now())}}}, http.StatusForbidden},
		"not found": {teamLookupStore{err: pgx.ErrNoRows}, http.StatusUnauthorized},
		"backend":   {teamLookupStore{err: errors.New("connection refused")}, http.StatusInternalServerError},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s := &AuthService{store: tc.store, teamCache: newAuthCache(redis_utils.SetupInstance(t))}
			if tc.store.team != nil {
				_, err := s.GetTeamByID(t.Context(), id)
				require.NoError(t, err)
			}
			team, apiErr := LookupTeamByID(t.Context(), s, id)
			require.NotNil(t, apiErr)
			assert.Nil(t, team)
			assert.Equal(t, tc.code, apiErr.Code)
			if tc.code == http.StatusForbidden {
				var forbidden *auth.TeamForbiddenError
				assert.ErrorAs(t, apiErr.Err, &forbidden)
			}
		})
	}
}
