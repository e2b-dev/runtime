package handlers

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
)

func TestPatchTemplateUpdatesOnlyResolvedID(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	env := newV3TemplatesIdempotency(t, v3TemplatesIdempotencyOptions{})
	teamID, header := env.apiKeyTeam(t, "")
	slug := testutils.GetTeamSlug(t, ctx, env.db, teamID)
	target := testutils.CreateTestTemplate(t, env.db, teamID)
	testutils.CreateTestTemplateAliasWithName(t, env.db, target, "base", &slug)
	other := testutils.CreateTestTemplate(t, env.db, teamID)
	testutils.CreateTestTemplateAliasWithName(t, env.db, other, target, &slug)

	req := httptest.NewRequestWithContext(ctx, http.MethodPatch, "/v2/templates/base", strings.NewReader(`{"public":false}`))
	req.Header = header
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	env.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	updated, err := env.db.SqlcClient.GetTemplateByIDWithAliases(ctx, target)
	require.NoError(t, err)
	require.False(t, updated.Public)
	unchanged, err := env.db.SqlcClient.GetTemplateByIDWithAliases(ctx, other)
	require.NoError(t, err)
	require.True(t, unchanged.Public)
}
