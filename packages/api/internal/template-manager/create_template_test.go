package template_manager

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func TestApplyBuildSource_FromTemplateUsesResolvedBuild(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "base-template", &teamSlug)

	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "v1")

	cache := templatecache.NewTemplateCache(db.SqlcClient, redis)
	defer func() {
		require.NoError(t, cache.Close(ctx))
	}()

	tm := &TemplateManager{
		sqlcDB:        db.SqlcClient,
		templateCache: cache,
	}

	fromTemplate := id.WithTag(id.WithNamespace(teamSlug, "base-template"), "v1")
	template := &templatemanagergrpc.TemplateConfig{}

	err := applyBuildSource(ctx, tm, teamID, teamSlug, template, TemplateParentSource{Alias: fromTemplate})
	require.NoError(t, err)

	require.NotNil(t, template.GetFromTemplate())
	assert.Equal(t, fromTemplate, template.GetFromTemplate().GetAlias())
	assert.Equal(t, buildID.String(), template.GetFromTemplate().GetBuildID())
}

func TestApplyBuildSource_FromTemplateMissingBuildReturnsNotFound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		requesterTeam string
		public        bool
		wantMessage   func(ownerSlug, alias string) string
	}{
		{
			name:          "owner gets tag-specific not found",
			requesterTeam: "owner",
			public:        false,
			wantMessage: func(ownerSlug, alias string) string {
				return fmt.Sprintf(
					"tag 'v2' does not exist for template '%s'",
					id.WithNamespace(ownerSlug, alias),
				)
			},
		},
		{
			name:          "foreign team gets tag-specific not found for public template",
			requesterTeam: "foreign",
			public:        true,
			wantMessage: func(ownerSlug, alias string) string {
				return fmt.Sprintf(
					"tag 'v2' does not exist for template '%s'",
					id.WithNamespace(ownerSlug, alias),
				)
			},
		},
		{
			name:          "foreign team gets generic not found for private template",
			requesterTeam: "foreign",
			public:        false,
			wantMessage: func(ownerSlug, alias string) string {
				return fmt.Sprintf("template '%s' not found", id.WithNamespace(ownerSlug, alias))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			redis := redis_utils.SetupInstance(t)
			ctx := t.Context()

			ownerTeamID := testutils.CreateTestTeam(t, db)
			ownerTeamSlug := testutils.GetTeamSlug(t, ctx, db, ownerTeamID)
			requesterTeamID := ownerTeamID
			requesterTeamSlug := ownerTeamSlug

			if tt.requesterTeam == "foreign" {
				requesterTeamID = testutils.CreateTestTeam(t, db)
				requesterTeamSlug = testutils.GetTeamSlug(t, ctx, db, requesterTeamID)
			}

			templateID := testutils.CreateTestTemplate(t, db, ownerTeamID)
			setTemplatePublic(t, db, templateID, tt.public)
			testutils.CreateTestTemplateAliasWithName(t, db, templateID, "base-template-missing", &ownerTeamSlug)

			buildID := testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupReady)
			testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, id.DefaultTag)

			cache := templatecache.NewTemplateCache(db.SqlcClient, redis)
			defer func() {
				require.NoError(t, cache.Close(ctx))
			}()

			tm := &TemplateManager{
				sqlcDB:        db.SqlcClient,
				templateCache: cache,
			}

			fromTemplate := id.WithTag(id.WithNamespace(ownerTeamSlug, "base-template-missing"), "v2")
			template := &templatemanagergrpc.TemplateConfig{}

			err := applyBuildSource(ctx, tm, requesterTeamID, requesterTeamSlug, template, TemplateParentSource{Alias: fromTemplate})
			require.Error(t, err)

			var fromTemplateErr *FromTemplateError
			require.ErrorAs(t, err, &fromTemplateErr)

			assert.Equal(t, tt.wantMessage(ownerTeamSlug, "base-template-missing"), err.Error())
			assert.Nil(t, template.GetFromTemplate())
		})
	}
}

func setTemplatePublic(t *testing.T, db *testutils.Database, templateID string, public bool) {
	t.Helper()

	err := db.SqlcClient.TestsRawSQL(
		t.Context(),
		"UPDATE public.envs SET public = $2 WHERE id = $1",
		templateID,
		public,
	)
	require.NoError(t, err)
}

func TestApplyBuildSource_OCICannotSelectManagedImages(t *testing.T) {
	t.Parallel()

	tagged := "test-disk:" + uuid.NewString()
	for _, image := range []string{tagged, "e2b://" + tagged} {
		template := &templatemanagergrpc.TemplateConfig{}
		require.NoError(t, applyBuildSource(t.Context(), nil, uuid.Nil, "team", template, OCIImageSource{Image: image}))
		require.Equal(t, image, template.GetFromImage())
		require.Empty(t, template.GetManagedImage())
	}
}

func TestApplyBuildSource_ManagedImageConstraints(t *testing.T) {
	t.Parallel()

	revision := uuid.New()
	outputID := uuid.New()

	t.Run("sets managed image without recipe fields", func(t *testing.T) {
		t.Parallel()
		template := &templatemanagergrpc.TemplateConfig{BuildID: outputID.String()}
		require.NoError(t, applyBuildSource(t.Context(), nil, uuid.Nil, "team", template, ManagedImageSource{Name: "test-disk", Revision: revision}))
		assert.Equal(t, "e2b://test-disk:"+revision.String(), template.GetManagedImage())
		assert.Empty(t, template.GetFromImage())
		assert.Nil(t, template.GetFromTemplate())
		assert.Empty(t, template.GetSteps())
		assert.Empty(t, template.GetStartCommand())
		assert.Empty(t, template.GetReadyCommand())
		assert.Nil(t, template.GetFromImageRegistry())
	})

	t.Run("rejects invalid and resizable inputs", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name     string
			template *templatemanagergrpc.TemplateConfig
			source   ManagedImageSource
		}{
			{
				name:     "empty source name",
				template: &templatemanagergrpc.TemplateConfig{BuildID: outputID.String()},
				source:   ManagedImageSource{Revision: revision},
			},
			{
				name:     "nil revision",
				template: &templatemanagergrpc.TemplateConfig{BuildID: outputID.String()},
				source:   ManagedImageSource{Name: "test-disk"},
			},
			{
				name:     "revision matches output build ID",
				template: &templatemanagergrpc.TemplateConfig{BuildID: revision.String()},
				source:   ManagedImageSource{Name: "test-disk", Revision: revision},
			},
			{
				name:     "max vcpu set",
				template: &templatemanagergrpc.TemplateConfig{BuildID: outputID.String(), MaxVCpuCount: new(int32(4))},
				source:   ManagedImageSource{Name: "test-disk", Revision: revision},
			},
			{
				name:     "max memory set",
				template: &templatemanagergrpc.TemplateConfig{BuildID: outputID.String(), MaxMemoryMB: new(int32(4096))},
				source:   ManagedImageSource{Name: "test-disk", Revision: revision},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				require.Error(t, applyBuildSource(t.Context(), nil, uuid.Nil, "team", tc.template, tc.source))
				assert.Nil(t, tc.template.GetSource())
			})
		}
	})
}

func TestApplyBuildSource_WithoutSourceIsRejected(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		source BuildSource
	}{
		{name: "nil source", source: nil},
		{name: "empty OCI image", source: OCIImageSource{}},
		{name: "empty parent template", source: TemplateParentSource{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			template := &templatemanagergrpc.TemplateConfig{}
			err := applyBuildSource(t.Context(), nil, uuid.Nil, "team", template, tt.source)

			require.EqualError(t, err, "must specify either fromImage or fromTemplate")
			assert.Nil(t, template.GetSource())
		})
	}
}
