package sandboxes

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/integration/internal/api"
	"github.com/e2b-dev/infra/packages/api/integration/internal/setup"
	"github.com/e2b-dev/infra/packages/api/integration/internal/utils"
)

func assertNoForkSnapshot(t *testing.T, c *api.ClientWithResponses, sandboxID string) {
	t.Helper()

	list, err := c.GetSnapshotsWithResponse(t.Context(), &api.GetSnapshotsParams{SandboxID: &sandboxID}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, list.StatusCode())
	require.NotNil(t, list.JSON200)
	require.Empty(t, *list.JSON200)
}

func TestSandboxFork(t *testing.T) {
	t.Parallel()
	c := setup.GetAPIClient()

	// The checkpoint plus fork boots can outlast the default 30s sandbox
	// timeout on a loaded runner, which would expire the original mid-test.
	sbx := utils.SetupSandboxWithCleanup(t, c, utils.WithTimeout(300),
		utils.WithAutoPause(true), utils.WithAutoResume(true),
		utils.WithAllowInternetAccess(false),
		utils.WithNetwork(&api.SandboxNetworkConfig{AllowPublicTraffic: new(false)}),
		utils.WithMetadata(api.SandboxMetadata{"task": "fork-test"}),
	)
	sbxID := sbx.SandboxID

	// Forks default to a 15s timeout; give them room so the state
	// assertions below don't race their expiration on a loaded runner.
	forkTimeout := int32(300)
	forkResp, err := c.PostSandboxesSandboxIDForkWithResponse(t.Context(), sbxID, nil, api.PostSandboxesSandboxIDForkJSONRequestBody{Timeout: &forkTimeout}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, forkResp.StatusCode())
	require.NotNil(t, forkResp.JSON201)
	require.Len(t, *forkResp.JSON201, 1)

	result := (*forkResp.JSON201)[0]
	require.Nil(t, result.Error)
	require.NotNil(t, result.Sandbox)

	assertNoForkSnapshot(t, c, sbxID)
	forked := result.Sandbox
	t.Cleanup(func() {
		utils.TeardownSandbox(t, c, forked.SandboxID)
	})

	assert.NotEqual(t, sbxID, forked.SandboxID)
	require.NotEmpty(t, forked.TemplateID)
	assert.NotEqual(t, sbx.TemplateID, forked.TemplateID)

	create, err := c.PostSandboxesWithResponse(t.Context(), api.NewSandbox{TemplateID: forked.TemplateID}, setup.WithAPIKey())
	require.NoError(t, err)
	if create.JSON201 != nil {
		utils.TeardownSandbox(t, c, create.JSON201.SandboxID)
	}
	require.Equal(t, http.StatusNotFound, create.StatusCode())
	createV2, err := c.PostV2SandboxesWithResponse(t.Context(), nil, api.NewSandboxV2{TemplateID: forked.TemplateID}, setup.WithAPIKey())
	require.NoError(t, err)
	if createV2.JSON201 != nil {
		utils.TeardownSandbox(t, c, createV2.JSON201.SandboxID)
	}
	require.Equal(t, http.StatusNotFound, createV2.StatusCode())

	// The original sandbox should keep running under its original ID.
	origRes, err := c.GetSandboxesSandboxIDWithResponse(t.Context(), sbxID, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, origRes.StatusCode())
	require.NotNil(t, origRes.JSON200)
	assert.Equal(t, api.Running, origRes.JSON200.State)
	assert.Equal(t, sbx.TemplateID, origRes.JSON200.TemplateID)

	// The forked sandbox should also be running.
	forkedRes, err := c.GetSandboxesSandboxIDWithResponse(t.Context(), forked.SandboxID, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, forkedRes.StatusCode())
	require.NotNil(t, forkedRes.JSON200)
	assert.Equal(t, api.Running, forkedRes.JSON200.State)
	assert.Equal(t, forked.TemplateID, forkedRes.JSON200.TemplateID)
	assert.Equal(t, origRes.JSON200.Metadata, forkedRes.JSON200.Metadata)
	assert.Equal(t, origRes.JSON200.Lifecycle, forkedRes.JSON200.Lifecycle)
	assert.Equal(t, new(false), forkedRes.JSON200.AllowInternetAccess)
	require.NotNil(t, forkedRes.JSON200.Network)
	assert.Equal(t, new(false), forkedRes.JSON200.Network.AllowPublicTraffic)
	require.NotNil(t, forked.TrafficAccessToken)
	require.NotNil(t, sbx.TrafficAccessToken)
	// Keep tokens out of assertion failures.
	reusedToken := *forked.TrafficAccessToken == *sbx.TrafficAccessToken
	assert.False(t, reusedToken, "the fork must have its own traffic access token")

	// The child keeps its fork identity across a pause.
	pause, err := c.PostSandboxesSandboxIDPauseWithResponse(t.Context(), forked.SandboxID, api.PostSandboxesSandboxIDPauseJSONRequestBody{}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, pause.StatusCode())
	paused, err := c.GetSandboxesSandboxIDWithResponse(t.Context(), forked.SandboxID, setup.WithAPIKey())
	require.NoError(t, err)
	require.NotNil(t, paused.JSON200)
	assert.Equal(t, api.Paused, paused.JSON200.State)
	assert.Equal(t, forked.TemplateID, paused.JSON200.TemplateID)

	resumed, err := c.PostSandboxesSandboxIDResumeWithResponse(t.Context(), forked.SandboxID, api.PostSandboxesSandboxIDResumeJSONRequestBody{}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, resumed.StatusCode())
	require.NotNil(t, resumed.JSON201)
	assert.Equal(t, forked.TemplateID, resumed.JSON201.TemplateID)

	parentPause, err := c.PostSandboxesSandboxIDPauseWithResponse(t.Context(), sbxID, api.PostSandboxesSandboxIDPauseJSONRequestBody{}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, parentPause.StatusCode())
	parentResume, err := c.PostSandboxesSandboxIDResumeWithResponse(t.Context(), sbxID, api.PostSandboxesSandboxIDResumeJSONRequestBody{}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, parentResume.StatusCode())
	require.NotNil(t, parentResume.JSON201)
	assert.Equal(t, sbx.TemplateID, parentResume.JSON201.TemplateID)
}

func TestSandboxFork_Multiple(t *testing.T) {
	t.Parallel()
	c := setup.GetAPIClient()

	// The checkpoint plus fork boots can outlast the default 30s sandbox
	// timeout on a loaded runner, which would expire the original mid-test.
	sbx := utils.SetupSandboxWithCleanup(t, c, utils.WithAutoPause(false), utils.WithTimeout(300))

	count := int32(2)
	// Forks default to a 15s timeout; give them room so the state
	// assertions below don't race their expiration on a loaded runner.
	forkTimeout := int32(300)
	forkResp, err := c.PostSandboxesSandboxIDForkWithResponse(t.Context(), sbx.SandboxID, nil, api.PostSandboxesSandboxIDForkJSONRequestBody{Count: &count, Timeout: &forkTimeout}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, forkResp.StatusCode())
	require.NotNil(t, forkResp.JSON201)

	forks := *forkResp.JSON201
	require.Len(t, forks, 2)

	assertNoForkSnapshot(t, c, sbx.SandboxID)
	require.NotNil(t, forks[0].Sandbox)
	forkEnvID := forks[0].Sandbox.TemplateID
	require.NotEmpty(t, forkEnvID)
	assert.NotEqual(t, sbx.TemplateID, forkEnvID)
	seen := map[string]bool{sbx.SandboxID: true}
	for _, result := range forks {
		require.Nil(t, result.Error)
		require.NotNil(t, result.Sandbox)

		forked := result.Sandbox
		t.Cleanup(func() {
			utils.TeardownSandbox(t, c, forked.SandboxID)
		})

		assert.False(t, seen[forked.SandboxID], "fork IDs should be unique")
		seen[forked.SandboxID] = true
		assert.Equal(t, forkEnvID, forked.TemplateID)

		res, err := c.GetSandboxesSandboxIDWithResponse(t.Context(), forked.SandboxID, setup.WithAPIKey())
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, res.StatusCode())
		require.NotNil(t, res.JSON200)
		assert.Equal(t, api.Running, res.JSON200.State)
		assert.Equal(t, forkEnvID, res.JSON200.TemplateID)
	}

	list, err := c.GetV2SandboxesWithResponse(t.Context(), &api.GetV2SandboxesParams{Template: &forkEnvID}, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, list.StatusCode())
	require.NotNil(t, list.JSON200)
	require.Len(t, *list.JSON200, len(forks))
	assert.ElementsMatch(t, []string{forks[0].Sandbox.SandboxID, forks[1].Sandbox.SandboxID},
		[]string{(*list.JSON200)[0].SandboxID, (*list.JSON200)[1].SandboxID})

	// The original sandbox should keep running under its original ID.
	origRes, err := c.GetSandboxesSandboxIDWithResponse(t.Context(), sbx.SandboxID, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, origRes.StatusCode())
	require.NotNil(t, origRes.JSON200)
	assert.Equal(t, api.Running, origRes.JSON200.State)
}

func TestSandboxFork_InvalidCount(t *testing.T) {
	t.Parallel()
	c := setup.GetAPIClient()

	sbx := utils.SetupSandboxWithCleanup(t, c, utils.WithAutoPause(false))

	count := int32(0)
	forkResp, err := c.PostSandboxesSandboxIDForkWithResponse(t.Context(), sbx.SandboxID, nil, api.PostSandboxesSandboxIDForkJSONRequestBody{Count: &count}, setup.WithAPIKey())
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, forkResp.StatusCode())
}

func TestSandboxFork_AlreadyPaused(t *testing.T) {
	t.Parallel()
	c := setup.GetAPIClient()

	sbx := utils.SetupSandboxWithCleanup(t, c, utils.WithAutoPause(false))
	pauseSandbox(t, c, sbx.SandboxID)

	forkResp, err := c.PostSandboxesSandboxIDForkWithResponse(t.Context(), sbx.SandboxID, nil, api.PostSandboxesSandboxIDForkJSONRequestBody{}, setup.WithAPIKey())
	require.NoError(t, err)
	assert.Equal(t, http.StatusConflict, forkResp.StatusCode())
}

func TestSandboxFork_NotFound(t *testing.T) {
	t.Parallel()
	c := setup.GetAPIClient()

	sbx := utils.SetupSandboxWithCleanup(t, c, utils.WithAutoPause(false))

	killResp, err := c.DeleteSandboxesSandboxIDWithResponse(t.Context(), sbx.SandboxID, setup.WithAPIKey())
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, killResp.StatusCode())

	forkResp, err := c.PostSandboxesSandboxIDForkWithResponse(t.Context(), sbx.SandboxID, nil, api.PostSandboxesSandboxIDForkJSONRequestBody{}, setup.WithAPIKey())
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, forkResp.StatusCode())
}

func TestSandboxFork_CrossTeamAccess(t *testing.T) {
	t.Parallel()
	c := setup.GetAPIClient()
	db := setup.GetTestDBClient(t)

	sbx := utils.SetupSandboxWithCleanup(t, c, utils.WithAutoPause(false))

	foreignUserID := utils.CreateUser(t, db)
	foreignTeamID := utils.CreateTeamWithUser(t, db, "foreign-team-fork", foreignUserID.String())
	foreignAPIKey := utils.CreateAPIKey(t, t.Context(), c, foreignUserID.String(), foreignTeamID)

	forkResp, err := c.PostSandboxesSandboxIDForkWithResponse(t.Context(), sbx.SandboxID, nil, api.PostSandboxesSandboxIDForkJSONRequestBody{}, setup.WithAPIKey(foreignAPIKey))
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, forkResp.StatusCode(), "Should return 404 Not Found when trying to fork a sandbox owned by a different team")
}
