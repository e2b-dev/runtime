package handlers

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
)

func requestTemplateBuildLogs(t *testing.T, store *APIStore, team *authtypes.Team, templateID, buildID string) *httptest.ResponseRecorder {
	t.Helper()

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/templates/%s/builds/%s/logs", templateID, buildID), nil)
	auth.SetTeamInfoForTest(t, c, team)
	store.GetTemplatesTemplateIDBuildsBuildIDLogs(c, templateID, buildID, api.GetTemplatesTemplateIDBuildsBuildIDLogsParams{})

	return w
}

func TestTemplateBuildLogs_WarmCacheRejectsMismatchedTemplate(t *testing.T) {
	t.Parallel()

	t.Run("same team different template", func(t *testing.T) {
		t.Parallel()

		store, db := templateClusterStore(t)
		reader := &recordingClusterLogs{}
		store.clusters = clusters.NewTestPool(clusters.NewCluster(consts.LocalClusterID, nil, "", nil, reader))

		team := templateClusterTeam(t, db, nil)
		templateA, buildID := createTemplateBuildForTest(t, db, team.ID, dbtypes.BuildStatusGroupReady)
		templateB := testutils.CreateTestTemplate(t, db, team.ID)

		warm := requestTemplateBuildLogs(t, store, team, templateA, buildID.String())
		require.Equal(t, http.StatusOK, warm.Code, warm.Body.String())
		require.Len(t, reader.requests, 1)

		mismatch := requestTemplateBuildLogs(t, store, team, templateB, buildID.String())
		assert.Equal(t, http.StatusBadRequest, mismatch.Code, mismatch.Body.String())
		assert.Contains(t, mismatch.Body.String(), fmt.Sprintf("Build '%s' not found", buildID))
		assert.Len(t, reader.requests, 1)
	})

	t.Run("other team template with cached build", func(t *testing.T) {
		t.Parallel()

		store, db := templateClusterStore(t)
		reader := &recordingClusterLogs{}
		store.clusters = clusters.NewTestPool(clusters.NewCluster(consts.LocalClusterID, nil, "", nil, reader))

		ownerTeam := templateClusterTeam(t, db, nil)
		otherTeam := templateClusterTeam(t, db, nil)
		ownerTemplate, buildID := createTemplateBuildForTest(t, db, ownerTeam.ID, dbtypes.BuildStatusGroupReady)
		otherTemplate := testutils.CreateTestTemplate(t, db, otherTeam.ID)

		warm := requestTemplateBuildLogs(t, store, ownerTeam, ownerTemplate, buildID.String())
		require.Equal(t, http.StatusOK, warm.Code, warm.Body.String())
		require.Len(t, reader.requests, 1)

		mismatch := requestTemplateBuildLogs(t, store, otherTeam, otherTemplate, buildID.String())
		assert.Equal(t, http.StatusBadRequest, mismatch.Code, mismatch.Body.String())
		assert.Contains(t, mismatch.Body.String(), fmt.Sprintf("Build '%s' not found", buildID))
		assert.Len(t, reader.requests, 1)

		forbidden := requestTemplateBuildLogs(t, store, otherTeam, ownerTemplate, buildID.String())
		assert.Equal(t, http.StatusForbidden, forbidden.Code, forbidden.Body.String())
		assert.Len(t, reader.requests, 1)
	})
}

func TestTemplateBuildLogs_CanonicalizesBuildID(t *testing.T) {
	t.Parallel()

	store, db := templateClusterStore(t)
	reader := &recordingClusterLogs{}
	store.clusters = clusters.NewTestPool(clusters.NewCluster(consts.LocalClusterID, nil, "", nil, reader))

	team := templateClusterTeam(t, db, nil)
	templateID, buildID := createTemplateBuildForTest(t, db, team.ID, dbtypes.BuildStatusGroupReady)

	rawBuildID := strings.ReplaceAll(strings.ToUpper(buildID.String()), "-", "")
	w := requestTemplateBuildLogs(t, store, team, templateID, rawBuildID)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	resp, err := api.ParseGetTemplatesTemplateIDBuildsBuildIDLogsResponse(w.Result())
	require.NoError(t, err)
	require.NotNil(t, resp.JSON200)
	assert.NotEmpty(t, resp.JSON200.Logs)

	require.Len(t, reader.requests, 1)
	assert.Equal(t, buildLogRequest{
		teamID:     team.ID,
		templateID: templateID,
		buildID:    buildID.String(),
	}, reader.requests[0])
}
