package aliases

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

func TestGetTemplateByAlias_MatchesNamespace(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)

	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "my-template", &teamSlug)

	result, err := db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{
		Alias:     "my-template",
		Namespace: &teamSlug,
	})
	require.NoError(t, err)
	assert.Equal(t, templateID, result.ID)
}

func TestGetTemplateByAlias_MatchesNullNamespace(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)

	otherTeamID := testutils.CreateTestTeam(t, db)
	otherSlug := testutils.GetTeamSlug(t, ctx, db, otherTeamID)
	otherTemplateID := testutils.CreateTestTemplate(t, db, otherTeamID)
	testutils.CreateTestTemplateAliasWithName(t, db, otherTemplateID, "base-template", &otherSlug)
	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "base-template", nil)

	result, err := db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{
		Alias:     "base-template",
		Namespace: nil,
	})
	require.NoError(t, err)
	assert.Equal(t, templateID, result.ID)
	assert.Equal(t, teamID, result.TeamID)

	_, err = db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{Alias: "unrelated"})
	require.ErrorIs(t, err, pgx.ErrNoRows)
}

func TestGetTemplateByAlias_NotFound(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)

	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "team-scoped", &teamSlug)

	// Different namespace should not find it
	otherNamespace := "other-team"
	_, err := db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{
		Alias:     "team-scoped",
		Namespace: &otherNamespace,
	})
	require.Error(t, err)

	// Non-existent alias should not find it
	_, err = db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{
		Alias:     "non-existent",
		Namespace: &teamSlug,
	})
	require.Error(t, err)
}

func TestGetTemplateById(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)

	result, err := db.SqlcClient.GetTemplateById(ctx, templateID)
	require.NoError(t, err)
	assert.Equal(t, templateID, result.ID)
}

func TestTwoTeamsCanHaveSameAliasName(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	// Create two teams
	teamAID := testutils.CreateTestTeam(t, db)
	teamBID := testutils.CreateTestTeam(t, db)
	teamASlug := testutils.GetTeamSlug(t, ctx, db, teamAID)
	teamBSlug := testutils.GetTeamSlug(t, ctx, db, teamBID)

	// Create templates for each team
	templateAID := testutils.CreateTestTemplate(t, db, teamAID)
	templateBID := testutils.CreateTestTemplate(t, db, teamBID)

	// Both teams create an alias with the same name "my-template"
	testutils.CreateTestTemplateAliasWithName(t, db, templateAID, "my-template", &teamASlug)
	testutils.CreateTestTemplateAliasWithName(t, db, templateBID, "my-template", &teamBSlug)

	// Verify team A's alias resolves to team A's template
	resultA, err := db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{
		Alias:     "my-template",
		Namespace: &teamASlug,
	})
	require.NoError(t, err)
	assert.Equal(t, templateAID, resultA.ID)

	// Verify team B's alias resolves to team B's template
	resultB, err := db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{
		Alias:     "my-template",
		Namespace: &teamBSlug,
	})
	require.NoError(t, err)
	assert.Equal(t, templateBID, resultB.ID)
}

func TestCheckAliasExistsInNamespace_FindsInSameNamespace(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)

	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "my-alias", &teamSlug)

	// Should find alias in team's namespace
	result, err := db.SqlcClient.CheckAliasExistsInNamespace(ctx, queries.CheckAliasExistsInNamespaceParams{
		Alias:     "my-alias",
		Namespace: &teamSlug,
	})
	require.NoError(t, err)
	assert.Equal(t, templateID, result)
}

func TestCheckAliasExistsInNamespace_NotFoundInDifferentNamespace(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)

	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "team-only-alias", &teamSlug)

	// Should NOT find alias in a different namespace
	otherNamespace := "other-team-slug"
	_, err := db.SqlcClient.CheckAliasExistsInNamespace(ctx, queries.CheckAliasExistsInNamespaceParams{
		Alias:     "team-only-alias",
		Namespace: &otherNamespace,
	})
	require.ErrorIs(t, err, pgx.ErrNoRows)
}

func TestCheckAliasExistsInNamespace_NullNamespaceForPromotedTemplates(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)

	// Create alias with NULL namespace (promoted/public template)
	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "base", nil)

	// Should find alias with NULL namespace
	result, err := db.SqlcClient.CheckAliasExistsInNamespace(ctx, queries.CheckAliasExistsInNamespaceParams{
		Alias:     "base",
		Namespace: nil,
	})
	require.NoError(t, err)
	assert.Equal(t, templateID, result)
}

func TestUpsertTemplateAliasIfNotExists_KeepsOwnersByNamespace(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	slug := testutils.GetTeamSlug(t, ctx, db, teamID)
	localID := testutils.CreateTestTemplate(t, db, teamID)
	promotedID := testutils.CreateTestTemplate(t, db, testutils.CreateTestTeam(t, db))

	for _, claim := range []struct {
		namespace  *string
		templateID string
		owner      string
	}{
		{namespace: &slug, templateID: localID, owner: localID},
		{namespace: nil, templateID: promotedID, owner: promotedID},
		{namespace: nil, templateID: localID, owner: promotedID},
		{namespace: &slug, templateID: promotedID, owner: localID},
	} {
		owner, err := db.SqlcClient.UpsertTemplateAliasIfNotExists(ctx, queries.UpsertTemplateAliasIfNotExistsParams{
			Alias:      "base",
			TemplateID: claim.templateID,
			Namespace:  claim.namespace,
		})
		require.NoError(t, err)
		require.Equal(t, claim.owner, owner)
	}
}

// A lookup of a name that many namespaces share must find its row through both
// columns of the unique (alias, namespace) index, with and without a namespace.
func TestTemplateAliasLookups_UseNamespaceInIndex(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	namespacedID := testutils.CreateTestTemplate(t, db, teamID)
	promotedID := testutils.CreateTestTemplate(t, db, teamID)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		INSERT INTO public.env_aliases (alias, env_id, is_renamable, namespace)
		SELECT CASE WHEN i <= 2000 THEN 'base' ELSE 'name-' || i END, $1::text, true, 'ns-' || i
		FROM generate_series(1, 20000) AS i`, namespacedID))
	testutils.CreateTestTemplateAliasWithName(t, db, promotedID, "base", nil)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `ANALYZE public.envs, public.env_aliases`))

	for _, tc := range []struct {
		name       string
		namespace  *string
		templateID string
	}{
		{name: "namespace", namespace: new("ns-7"), templateID: namespacedID},
		{name: "no namespace", templateID: promotedID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			q := queries.New(&namespaceIndexPlan{DBTX: db.SqlcClient.Pool(), t: t})

			template, err := q.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{Alias: "base", Namespace: tc.namespace})
			require.NoError(t, err)
			assert.Equal(t, tc.templateID, template.ID)

			templateID, err := q.CheckAliasExistsInNamespace(ctx, queries.CheckAliasExistsInNamespaceParams{Alias: "base", Namespace: tc.namespace})
			require.NoError(t, err)
			assert.Equal(t, tc.templateID, templateID)

			templateID, err = q.UpsertTemplateAliasIfNotExists(ctx, queries.UpsertTemplateAliasIfNotExistsParams{Alias: "base", TemplateID: tc.templateID, Namespace: tc.namespace})
			require.NoError(t, err)
			assert.Equal(t, tc.templateID, templateID)
		})
	}
}

// namespaceIndexPlan requires every statement to read env_aliases with the
// namespace in the condition of the unique (alias, namespace) index.
type namespaceIndexPlan struct {
	queries.DBTX

	t *testing.T
}

func (p *namespaceIndexPlan) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	p.t.Helper()

	var raw []byte
	require.NoError(p.t, p.DBTX.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+sql, args...).Scan(&raw))
	var plans []struct {
		Plan planNode `json:"Plan"`
	}
	require.NoError(p.t, json.Unmarshal(raw, &plans))
	require.Len(p.t, plans, 1)

	var conditions []string
	var walk func(node planNode)
	walk = func(node planNode) {
		if node.IndexName == "idx_env_aliases_alias_namespace_unique" {
			conditions = append(conditions, node.IndexCond)
		}
		for _, child := range node.Plans {
			walk(child)
		}
	}
	walk(plans[0].Plan)

	require.Len(p.t, conditions, 1, "plan:\n%s", raw)
	assert.Contains(p.t, conditions[0], "namespace", "plan:\n%s", raw)

	return p.DBTX.QueryRow(ctx, sql, args...)
}
