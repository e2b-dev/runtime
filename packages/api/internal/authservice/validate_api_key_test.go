package authservice

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	authqueries "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth/queries"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/keys"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func TestLookupAPIKeyRefreshesCachedTeamWithoutKeyID(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := testutils.SetupDatabase(t)
	teamID := testutils.CreateTestTeam(t, db)
	key := keys.ApiKeyPrefix + strings.Repeat("b", 40)
	hash, err := keys.VerifyKey(keys.ApiKeyPrefix, key)
	require.NoError(t, err)
	created, err := db.AuthDB.CreateTeamAPIKey(ctx, authqueries.CreateTeamAPIKeyParams{
		TeamID: teamID, ApiKeyHash: hash, ApiKeyPrefix: keys.ApiKeyPrefix, ApiKeyLength: 40,
		ApiKeyMaskPrefix: "bb", ApiKeyMaskSuffix: "bb", Name: "cached key",
	})
	require.NoError(t, err)
	service := &AuthService{store: newAuthStore(db.AuthDB), teamCache: newAuthCache(redis_utils.SetupInstance(t))}
	_, err = service.teamCache.GetOrSet(ctx, hash, func(context.Context, string) (*types.Team, error) {
		return &types.Team{Team: &teamdata.Team{ID: teamID}}, nil
	})
	require.NoError(t, err)

	team, apiErr := service.LookupAPIKey(ctx, key)
	require.Nil(t, apiErr)
	assert.Equal(t, created.ID, team.APIKeyID)

	service.store = failingAPIKeyStore{err: errors.New("unexpected cache miss")}
	cached, apiErr := service.LookupAPIKey(ctx, key)
	require.Nil(t, apiErr)
	assert.Equal(t, created.ID, cached.APIKeyID)
}

type failingAPIKeyStore struct {
	staticAuthStore

	err error
}

func (s failingAPIKeyStore) GetTeamByHashedAPIKey(context.Context, string) (*types.Team, error) {
	return nil, s.err
}

// Only a key no team owns is a 401. A lookup that failed has not shown the
// key is unknown, so it answers 5xx: a caller that treats the 401 as final
// must not do so for a database or cache outage.
func TestValidateAPIKeyTellsAnUnknownKeyFromAFailedLookup(t *testing.T) {
	t.Parallel()

	testCases := map[string]struct {
		storeErr error
		wantCode int
	}{
		"unknown key": {
			storeErr: fmt.Errorf("failed to get team from API key: %w", pgx.ErrNoRows),
			wantCode: http.StatusUnauthorized,
		},
		"failed lookup": {
			storeErr: errors.New("failed to get team from API key: connection refused"),
			wantCode: http.StatusInternalServerError,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			service := &AuthService{
				store:     failingAPIKeyStore{err: tc.storeErr},
				teamCache: newAuthCache(redis_utils.SetupInstance(t)),
			}
			ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())

			team, apiErr := service.ValidateAPIKey(t.Context(), ginCtx, keys.ApiKeyPrefix+strings.Repeat("a", 40))

			require.Nil(t, team)
			require.NotNil(t, apiErr)
			require.Equal(t, tc.wantCode, apiErr.Code)
		})
	}
}
