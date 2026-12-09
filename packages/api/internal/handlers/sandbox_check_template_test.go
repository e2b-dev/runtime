package handlers

import (
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func TestCheckTemplate_AllowedTemplate(t *testing.T) {
	t.Parallel()

	start := &coreCreateStart{}
	store, team, templateID, ref := newCoreCreateStore(t, start)

	refs := []string{ref, templateID, ref + ":" + id.DefaultTag}
	for _, r := range refs {
		tmpl, build, apiErr := store.checkTemplate(t.Context(), team, r)
		require.Nil(t, apiErr, r)
		assert.Equal(t, templateID, tmpl.TemplateID)
		assert.Equal(t, "0.5.0", *build.EnvdVersion)
	}
	assert.Zero(t, start.calls)

	for _, r := range refs {
		_, createErr := store.createSandbox(t.Context(), team, createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: r}})
		require.Nil(t, createErr, r)
		assert.Equal(t, templateID, start.data.TemplateID, r)
	}
	assert.Equal(t, len(refs), start.calls)
}

func TestCheckTemplate_AgreesWithCreate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		setup    func(t *testing.T, db *testutils.Database, templateID, ref string) string
		wantCode int
	}{
		{name: "another team's public template passes", setup: otherTeamTemplate(true, false, dbtypes.BuildStatusGroupReady)},
		{name: "another team's public template by its namespaced alias passes", setup: otherTeamTemplate(true, true, dbtypes.BuildStatusGroupReady)},
		{name: "another team's private template by its namespaced alias is not found", setup: otherTeamTemplate(false, true, dbtypes.BuildStatusGroupReady), wantCode: http.StatusNotFound},
		{name: "a template whose build is not ready", setup: notReadyBuild, wantCode: http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			start := &coreCreateStart{}
			store, team, db, templateID, ref := newCoreCreateStoreWithDB(t, start)
			ref = tt.setup(t, db, templateID, ref)

			_, _, checkErr := store.checkTemplate(t.Context(), team, ref)
			_, createErr := store.createSandbox(t.Context(), team, createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: ref}})
			if tt.wantCode == 0 {
				require.Nil(t, checkErr)
				require.Nil(t, createErr)
				assert.Equal(t, 1, start.calls)

				return
			}
			require.NotNil(t, checkErr)
			require.NotNil(t, createErr)
			assert.Equal(t, tt.wantCode, checkErr.Code, checkErr.ClientMsg)
			assert.Equal(t, createErr.Code, checkErr.Code)
			assert.Equal(t, createErr.ClientMsg, checkErr.ClientMsg)
			assert.Equal(t, createErr.ErrorCode, checkErr.ErrorCode)
			require.ErrorIs(t, checkErr.Err, sandboxes.ErrTemplateRefused)
			require.ErrorIs(t, createErr.Err, sandboxes.ErrTemplateRefused)
			assert.Zero(t, start.calls)
		})
	}
}

func otherTeamTemplate(public, byAlias bool, status dbtypes.BuildStatusGroup) func(*testing.T, *testutils.Database, string, string) string {
	return func(t *testing.T, db *testutils.Database, _, _ string) string {
		t.Helper()

		ctx := t.Context()
		otherTeamID := testutils.CreateTestTeam(t, db)
		templateID := createTestTemplate(ctx, t, db, otherTeamID)
		require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.envs SET public = $2 WHERE id = $1", templateID, public))
		buildID := testutils.CreateTestBuild(t, ctx, db, templateID, status)
		require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.env_builds SET envd_version = '0.5.0' WHERE id = $1", buildID))
		testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, id.DefaultTag)
		if !byAlias {
			return templateID
		}
		otherSlug := testutils.GetTeamSlug(t, ctx, db, otherTeamID)
		createTestTemplateAliasWithName(ctx, t, db, templateID, "shared", &otherSlug)

		return id.WithNamespace(otherSlug, "shared")
	}
}

func notReadyBuild(t *testing.T, db *testutils.Database, _, ref string) string {
	t.Helper()

	return otherTeamTemplate(true, false, dbtypes.BuildStatusGroupInProgress)(t, db, "", ref)
}

func TestCheckTemplate_RefusesAsCreate(t *testing.T) {
	t.Parallel()

	const rebuildMsg = "You need to re-build template to allow using secured access. Please visit https://e2b.dev/docs/sandbox/secured-access for more information."
	const incompatibleMsg = "Template is not compatible with secured access. Please visit https://e2b.dev/docs/sandbox/secured-access for more information."

	tests := []struct {
		name     string
		setup    func(t *testing.T, db *testutils.Database, templateID, ref string) string
		team     func(*authtypes.Team)
		wantCode int
		wantMsg  string
		refused  bool
	}{
		{
			name:     "invalid reference",
			setup:    func(*testing.T, *testutils.Database, string, string) string { return "/" },
			wantCode: http.StatusBadRequest,
			wantMsg:  "Invalid template reference: ",
		},
		{
			name:     "unknown template",
			setup:    func(*testing.T, *testutils.Database, string, string) string { return "missing-" + uuid.NewString() },
			wantCode: http.StatusNotFound,
			wantMsg:  "not found",
			refused:  true,
		},
		{
			name:     "unknown tag",
			setup:    func(_ *testing.T, _ *testutils.Database, _, ref string) string { return ref + ":missing" },
			wantCode: http.StatusNotFound,
			wantMsg:  "tag 'missing' does not exist",
			refused:  true,
		},
		{
			name:     "another team's private template",
			setup:    otherTeamPrivateTemplate,
			wantCode: http.StatusNotFound,
			wantMsg:  "not found",
			refused:  true,
		},
		{
			name:     "a template outside the team's cluster",
			setup:    func(_ *testing.T, _ *testutils.Database, _, ref string) string { return ref },
			team:     func(team *authtypes.Team) { team.Team.ClusterID = new(uuid.New()) },
			wantCode: http.StatusBadRequest,
			wantMsg:  "is not available in the requested cluster",
			refused:  true,
		},
		{
			name:     "envd without a version",
			setup:    envdVersion(nil),
			wantCode: http.StatusBadRequest,
			wantMsg:  rebuildMsg,
			refused:  true,
		},
		{
			name:     "envd before secured access",
			setup:    envdVersion(new("0.1.9")),
			wantCode: http.StatusBadRequest,
			wantMsg:  incompatibleMsg,
			refused:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			start := &coreCreateStart{}
			store, team, db, templateID, ref := newCoreCreateStoreWithDB(t, start)
			ref = tt.setup(t, db, templateID, ref)
			if tt.team != nil {
				tt.team(team)
			}

			_, _, checkErr := store.checkTemplate(t.Context(), team, ref)
			require.NotNil(t, checkErr)
			assert.Equal(t, tt.wantCode, checkErr.Code, checkErr.ClientMsg)
			assert.Contains(t, checkErr.ClientMsg, tt.wantMsg)
			assert.Equal(t, apierrors.NoRetry, checkErr.Retryable)
			assert.Equal(t, tt.refused, errors.Is(checkErr.Err, sandboxes.ErrTemplateRefused), checkErr.Err)

			_, createErr := store.createSandbox(t.Context(), team, createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: ref}})
			require.NotNil(t, createErr)
			assert.Equal(t, createErr.Code, checkErr.Code)
			assert.Equal(t, createErr.ClientMsg, checkErr.ClientMsg)
			assert.Equal(t, createErr.ErrorCode, checkErr.ErrorCode)
			assert.Equal(t, tt.refused, errors.Is(createErr.Err, sandboxes.ErrTemplateRefused), createErr.Err)
			assert.Zero(t, start.calls)
		})
	}
}

func otherTeamPrivateTemplate(t *testing.T, db *testutils.Database, _, _ string) string {
	t.Helper()

	ctx := t.Context()
	templateID := createTestTemplate(ctx, t, db, testutils.CreateTestTeam(t, db))
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.envs SET public = false WHERE id = $1", templateID))
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, dbtypes.BuildStatusGroupReady)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.env_builds SET envd_version = '0.5.0' WHERE id = $1", buildID))
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, id.DefaultTag)

	return templateID
}

func envdVersion(version *string) func(*testing.T, *testutils.Database, string, string) string {
	return func(t *testing.T, db *testutils.Database, templateID, ref string) string {
		t.Helper()

		require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(), "UPDATE public.env_builds SET envd_version = $2 WHERE id IN (SELECT build_id FROM public.env_build_assignments WHERE env_id = $1)", templateID, version))

		return ref
	}
}

func TestGetEnvdAccessTokenIsNoTemplateRefusal(t *testing.T) {
	t.Parallel()

	for _, version := range []*string{nil, new("0.1.9")} {
		_, apiErr := (&APIStore{}).getEnvdAccessToken(version, "isandbox")
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Code)
		assert.NotErrorIs(t, apiErr.Err, sandboxes.ErrTemplateRefused)
	}
}
