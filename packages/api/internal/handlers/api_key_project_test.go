package handlers

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func TestLookupAPIKeyProjectRejectsBlockedProjectWithValidKey(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	authService, err := authservice.NewAuthService(ctx, redisutils.SetupInstance(t), db.AuthDB, auth.ProviderConfig{}, http.DefaultClient)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, authService.Close(context.WithoutCancel(ctx))) })

	project := testutils.CreateTestTeam(t, db)
	require.NoError(t, db.AuthDB.TestsRawSQL(ctx, "UPDATE public.teams SET is_blocked = true WHERE id = $1", project))
	key := addProjectAPIKey(t, db, project)

	store := &APIStore{authService: authService}
	gotProject, gotStatus := store.LookupAPIKeyProject(ctx, key.PrefixedRawValue)
	require.Equal(t, http.StatusForbidden, gotStatus)
	require.Empty(t, gotProject)
}

func TestLookupAPIKeyProjectChecksProjectBlocking(t *testing.T) {
	t.Parallel()

	project := uuid.New()
	for _, tt := range []struct {
		name        string
		blocked     bool
		wantProject string
		wantStatus  int
	}{
		{name: "active", wantProject: project.String(), wantStatus: http.StatusOK},
		{name: "blocked", blocked: true, wantStatus: http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &APIStore{authService: projectKeyLookup{team: &types.Team{
				Team: &teamdata.Team{ID: project, IsBlocked: tt.blocked},
			}}}
			gotProject, gotStatus := store.LookupAPIKeyProject(t.Context(), "test-key")
			require.Equal(t, tt.wantStatus, gotStatus)
			require.Equal(t, tt.wantProject, gotProject)
		})
	}
}

type projectKeyLookup struct {
	authservice.Service

	team *types.Team
}

func (s projectKeyLookup) LookupAPIKey(context.Context, string) (*types.Team, *authservice.APIError) {
	return s.team, nil
}
