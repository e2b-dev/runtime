package handlers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/logs"
)

type buildLogRequest struct {
	teamID     uuid.UUID
	templateID string
	buildID    string
}

type recordingClusterLogs struct {
	clusters.ClusterResource

	requests []buildLogRequest
}

func (r *recordingClusterLogs) GetBuildLogs(_ context.Context, _ *string, teamID uuid.UUID, templateID string, buildID string, _ int32, _ int32, _ *logs.LogLevel, _ *time.Time, _ api.LogsDirection, _ *api.LogsSource) ([]logs.LogEntry, *api.APIError) {
	r.requests = append(r.requests, buildLogRequest{
		teamID:     teamID,
		templateID: templateID,
		buildID:    buildID,
	})

	return []logs.LogEntry{{Message: "build log", Timestamp: time.Now()}}, nil
}

func createTemplateBuildForTest(t *testing.T, db *testutils.Database, teamID uuid.UUID, statusGroup dbtypes.BuildStatusGroup) (string, uuid.UUID) {
	t.Helper()

	ctx := t.Context()
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, statusGroup)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "default")

	return templateID, buildID
}

func requestTemplateBuildStatus(t *testing.T, store *APIStore, team *authtypes.Team, templateID, buildID string) *httptest.ResponseRecorder {
	t.Helper()

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/templates/%s/builds/%s/status", templateID, buildID), nil)
	auth.SetTeamInfoForTest(t, c, team)
	store.GetTemplatesTemplateIDBuildsBuildIDStatus(c, templateID, buildID, api.GetTemplatesTemplateIDBuildsBuildIDStatusParams{})

	return w
}

// Builds predating the version column carry no version at all, which used to
// select the string log format the retired V1 CLI read.
func TestTemplateBuildStatusLogsStayEmptyWithoutABuildVersion(t *testing.T) {
	t.Parallel()
	store, db := templateClusterStore(t)
	team := templateClusterTeam(t, db, nil)
	created := requestClusterTemplate(t, store, team)
	require.Equal(t, http.StatusAccepted, created.StatusCode(), string(created.Body))
	require.NotNil(t, created.JSON202)
	buildID := uuid.MustParse(created.JSON202.BuildID)
	require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(), `UPDATE public.env_builds SET version = NULL WHERE id = $1`, buildID))
	require.NoError(t, db.SqlcClient.FinishTemplateBuild(t.Context(), queries.FinishTemplateBuildParams{
		BuildID: buildID, StatusGroup: dbtypes.BuildStatusGroupReady,
	}))
	store.clusters = clusters.NewTestPool(clusters.NewCluster(consts.LocalClusterID, nil, "", nil, &originalClusterLogs{}))

	w := requestTemplateBuildStatus(t, store, team, created.JSON202.TemplateID, created.JSON202.BuildID)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	status, err := api.ParseGetTemplatesTemplateIDBuildsBuildIDStatusResponse(w.Result())
	require.NoError(t, err)
	require.NotNil(t, status.JSON200)
	require.Empty(t, status.JSON200.Logs)
	require.NotEmpty(t, status.JSON200.LogEntries)
}

func TestTemplateBuildStatus_WarmCacheRejectsMismatchedTemplate(t *testing.T) {
	t.Parallel()

	t.Run("same team different template", func(t *testing.T) {
		t.Parallel()

		store, db := templateClusterStore(t)
		reader := &recordingClusterLogs{}
		store.clusters = clusters.NewTestPool(clusters.NewCluster(consts.LocalClusterID, nil, "", nil, reader))

		team := templateClusterTeam(t, db, nil)
		templateA, buildID := createTemplateBuildForTest(t, db, team.ID, dbtypes.BuildStatusGroupReady)
		templateB := testutils.CreateTestTemplate(t, db, team.ID)

		warm := requestTemplateBuildStatus(t, store, team, templateA, buildID.String())
		require.Equal(t, http.StatusOK, warm.Code, warm.Body.String())
		require.Len(t, reader.requests, 1)

		mismatch := requestTemplateBuildStatus(t, store, team, templateB, buildID.String())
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

		warm := requestTemplateBuildStatus(t, store, ownerTeam, ownerTemplate, buildID.String())
		require.Equal(t, http.StatusOK, warm.Code, warm.Body.String())
		require.Len(t, reader.requests, 1)

		mismatch := requestTemplateBuildStatus(t, store, otherTeam, otherTemplate, buildID.String())
		assert.Equal(t, http.StatusBadRequest, mismatch.Code, mismatch.Body.String())
		assert.Contains(t, mismatch.Body.String(), fmt.Sprintf("Build '%s' not found", buildID))
		assert.Len(t, reader.requests, 1)

		forbidden := requestTemplateBuildStatus(t, store, otherTeam, ownerTemplate, buildID.String())
		assert.Equal(t, http.StatusForbidden, forbidden.Code, forbidden.Body.String())
		assert.Len(t, reader.requests, 1)
	})
}

func TestTemplateBuildStatus_CanonicalizesBuildID(t *testing.T) {
	t.Parallel()

	t.Run("ready build", func(t *testing.T) {
		t.Parallel()

		store, db := templateClusterStore(t)
		reader := &recordingClusterLogs{}
		store.clusters = clusters.NewTestPool(clusters.NewCluster(consts.LocalClusterID, nil, "", nil, reader))

		team := templateClusterTeam(t, db, nil)
		templateID, buildID := createTemplateBuildForTest(t, db, team.ID, dbtypes.BuildStatusGroupReady)

		rawBuildID := strings.ReplaceAll(strings.ToUpper(buildID.String()), "-", "")
		w := requestTemplateBuildStatus(t, store, team, templateID, rawBuildID)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		status, err := api.ParseGetTemplatesTemplateIDBuildsBuildIDStatusResponse(w.Result())
		require.NoError(t, err)
		require.NotNil(t, status.JSON200)
		assert.Equal(t, buildID.String(), status.JSON200.BuildID)
		assert.Equal(t, templateID, status.JSON200.TemplateID)

		require.Len(t, reader.requests, 1)
		assert.Equal(t, buildLogRequest{
			teamID:     team.ID,
			templateID: templateID,
			buildID:    buildID.String(),
		}, reader.requests[0])
	})

	t.Run("pending build", func(t *testing.T) {
		t.Parallel()

		store, db := templateClusterStore(t)
		reader := &recordingClusterLogs{}
		store.clusters = clusters.NewTestPool(clusters.NewCluster(consts.LocalClusterID, nil, "", nil, reader))

		team := templateClusterTeam(t, db, nil)
		templateID, buildID := createTemplateBuildForTest(t, db, team.ID, dbtypes.BuildStatusGroupPending)

		rawBuildID := strings.ReplaceAll(strings.ToUpper(buildID.String()), "-", "")
		w := requestTemplateBuildStatus(t, store, team, templateID, rawBuildID)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		status, err := api.ParseGetTemplatesTemplateIDBuildsBuildIDStatusResponse(w.Result())
		require.NoError(t, err)
		require.NotNil(t, status.JSON200)
		assert.Equal(t, buildID.String(), status.JSON200.BuildID)
		assert.Equal(t, templateID, status.JSON200.TemplateID)
		assert.Equal(t, api.TemplateBuildStatusWaiting, status.JSON200.Status)
		assert.Empty(t, reader.requests)
	})
}
