package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// listFixture is a killFixture whose store can serve GET /v2/sandboxes.
func newListFixture(t *testing.T) killFixture {
	t.Helper()

	f := newKillFixture(t)
	sem, err := sharedutils.NewAdjustableSemaphore(10)
	require.NoError(t, err)
	posthogClient, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)
	source := ldtestdata.DataSource()
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(t.Context())) })
	f.api.orchestrator = orchestrator.NewTestOrchestratorForLists(f.store, flags)
	f.api.featureFlags = flags
	f.api.sqlcReadDB = f.db.SqlcClient
	f.api.sandboxListSem = sem
	f.api.posthog = posthogClient

	return f
}

func listSandboxesREST(t *testing.T, f killFixture, params api.GetV2SandboxesParams) *httptest.ResponseRecorder {
	t.Helper()

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/sandboxes", nil)
	auth.SetTeamInfoForTest(t, ginCtx, f.team)
	f.api.GetV2Sandboxes(ginCtx, params)

	return recorder
}

// requireListAnswersAsREST checks that the service's page is what the REST
// route answers for the same query: the body, the next token and the running
// total.
func requireListAnswersAsREST(t *testing.T, f killFixture, req sandboxes.ListRequest) sandboxes.ListPage {
	t.Helper()

	page, err := NewSandboxesService(f.api).List(t.Context(), f.teamID, req)
	require.NoError(t, err)

	recorder := listSandboxesREST(t, f, mapListParams(req))
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	got, err := json.Marshal(sharedutils.Map(page.Sandboxes, mapSandboxToListedSandbox))
	require.NoError(t, err)
	assert.JSONEq(t, recorder.Body.String(), string(got))
	assert.Equal(t, recorder.Header().Get("X-Next-Token"), page.NextPageToken)
	assert.Len(t, page.PageTokens, len(page.Sandboxes))
	if page.TotalRunning == nil {
		assert.Empty(t, recorder.Header().Values(headerTotalRunning))
	} else {
		assert.Equal(t, recorder.Header().Get(headerTotalRunning), strconv.Itoa(*page.TotalRunning))
	}

	return page
}

func listedIDs(page sandboxes.ListPage) []string {
	return sharedutils.Map(page.Sandboxes, func(s sandboxes.Sandbox) string { return s.SandboxID })
}

func TestSandboxesList(t *testing.T) {
	t.Parallel()

	t.Run("running, pausing and paused sandboxes list as the REST route answers them", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		running, endTime := f.runWith(t, map[string]string{"owner": "seam"}, nil)
		pausing, _ := f.runIn(t, sandbox.StatePausing, nil, nil)
		paused := f.pausedWithMetadata(t)

		page := requireListAnswersAsREST(t, f, sandboxes.ListRequest{})
		require.ElementsMatch(t, []string{running, pausing, paused}, listedIDs(page))
		assert.Equal(t, new(1), page.TotalRunning)
		assert.Empty(t, page.NextPageToken)

		for _, sbx := range page.Sandboxes {
			assert.Empty(t, sbx.EnvdAccessToken, sbx.SandboxID)
			assert.Nil(t, sbx.Network, sbx.SandboxID)
			switch sbx.SandboxID {
			case running:
				assert.Equal(t, sandboxes.StateRunning, sbx.State)
				assert.True(t, endTime.Equal(sbx.EndTime), sbx.EndTime)
				assert.Nil(t, sbx.Pause)
				assert.Equal(t, map[string]string{"owner": "seam"}, sbx.Metadata)
			case pausing:
				assert.Equal(t, sandboxes.StatePaused, sbx.State)
				require.NotNil(t, sbx.Pause)
				assert.True(t, endTime.Equal(sbx.Pause.EndTime), sbx.Pause.EndTime)
				assert.Nil(t, sbx.Pause.ExpireTime)
			case paused:
				assert.Equal(t, sandboxes.StatePaused, sbx.State)
				require.NotNil(t, sbx.Pause)
				assert.NotNil(t, sbx.Pause.ExpireTime)
				assert.Equal(t, map[string]string{"owner": "core"}, sbx.Metadata)
			}
		}
	})

	t.Run("filters by state and metadata", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		f.runWith(t, map[string]string{"owner": "core"}, nil)
		paused := f.pausedWithMetadata(t)
		f.pausedWithExpiry(t, time.Hour)

		page := requireListAnswersAsREST(t, f, sandboxes.ListRequest{
			States:   []sandboxes.State{sandboxes.StatePaused},
			Metadata: map[string]string{"owner": "core"},
		})
		assert.Equal(t, []string{paused}, listedIDs(page))
		assert.Nil(t, page.TotalRunning)
	})

	t.Run("pages through every sandbox in both orders", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		want := []string{f.pausedWithMetadata(t)}
		for range 2 {
			sandboxID, _ := f.runWith(t, nil, nil)
			want = append(want, sandboxID)
		}

		for _, ascending := range []bool{false, true} {
			var listed []string
			req := sandboxes.ListRequest{Ascending: ascending, Limit: 1}
			for range len(want) + 1 {
				page := requireListAnswersAsREST(t, f, req)
				listed = append(listed, listedIDs(page)...)
				if page.NextPageToken == "" {
					break
				}
				req.PageToken = page.NextPageToken
			}
			assert.ElementsMatch(t, want, listed, "ascending %t", ascending)
			assert.Len(t, listed, len(want), "ascending %t", ascending)
		}
	})

	t.Run("a page token continues after each sandbox of a page", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		f.pausedWithMetadata(t)
		for range 3 {
			f.runWith(t, nil, nil)
		}

		for _, ascending := range []bool{false, true} {
			page := requireListAnswersAsREST(t, f, sandboxes.ListRequest{Ascending: ascending, Limit: 3})
			require.Len(t, page.Sandboxes, 3)
			assert.Equal(t, page.NextPageToken, page.PageTokens[2], "the last sandbox's token is the next page's")
			for i := range 2 {
				rest := requireListAnswersAsREST(t, f, sandboxes.ListRequest{Ascending: ascending, Limit: 3, PageToken: page.PageTokens[i]})
				assert.Equal(t, listedIDs(page)[i+1:], listedIDs(rest)[:2-i], "ascending %t, after %d", ascending, i)
			}
		}
	})

	t.Run("a private fork ID selects its running and paused children", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		parent, _ := f.runWith(t, nil, nil)
		forkID, _ := testutils.CreateTestForkCheckpoint(t, f.db, f.teamID, f.base, parent)
		f.base = forkID
		running, _ := f.runWith(t, nil, nil)
		paused := f.pausedWithExpiry(t, time.Hour)

		req := sandboxes.ListRequest{Template: &forkID}
		page := requireListAnswersAsREST(t, f, req)
		require.ElementsMatch(t, []string{running, paused}, listedIDs(page))
		assert.Equal(t, new(1), page.TotalRunning)
		for _, child := range page.Sandboxes {
			assert.Equal(t, forkID, child.TemplateID)
		}

		_, _, checkErr := f.api.checkTemplate(t.Context(), f.team, forkID)
		require.NotNil(t, checkErr)
		assert.Equal(t, http.StatusNotFound, checkErr.Code)

		other, err := NewSandboxesService(f.api).List(t.Context(), testutils.CreateTestTeam(t, f.db), req)
		require.NoError(t, err)
		assert.Empty(t, other.Sandboxes)

		qualified := f.team.Slug + "/" + forkID
		page = requireListAnswersAsREST(t, f, sandboxes.ListRequest{Template: &qualified})
		assert.Empty(t, page.Sandboxes)
	})

	t.Run("a template that matches nothing lists nothing", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		f.runWith(t, nil, nil)

		page := requireListAnswersAsREST(t, f, sandboxes.ListRequest{Template: new("no-such-template")})
		assert.Empty(t, page.Sandboxes)
		assert.Equal(t, new(0), page.TotalRunning)

		page = requireListAnswersAsREST(t, f, sandboxes.ListRequest{Template: new("no-such-template"), States: []sandboxes.State{sandboxes.StatePaused}})
		assert.Empty(t, page.Sandboxes)
		assert.Nil(t, page.TotalRunning)
	})

	t.Run("a refused query answers as the REST route", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		for _, tc := range []struct {
			name string
			req  sandboxes.ListRequest
			msg  string
		}{
			{name: "invalid page token", req: sandboxes.ListRequest{PageToken: "not-a-token"}, msg: "Invalid next token"},
			{name: "page token of the other order", req: sandboxes.ListRequest{PageToken: ascendingListToken(t), Ascending: false}, msg: "Invalid next token"},
			{name: "tagged template", req: sandboxes.ListRequest{Template: new("base:v1")}, msg: "Invalid template: tags are not supported here because sandboxes are not tag-scoped"},
		} {
			_, err := NewSandboxesService(f.api).List(t.Context(), f.teamID, tc.req)
			requireAPIError(t, err, http.StatusBadRequest, tc.msg)

			recorder := listSandboxesREST(t, f, mapListParams(tc.req))
			require.Equal(t, http.StatusBadRequest, recorder.Code, tc.name)
			assert.Equal(t, tc.msg, errorMessage(t, recorder), tc.name)
		}
	})

	t.Run("another team's sandboxes are not listed", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)
		f.runWith(t, nil, nil)
		f.pausedWithExpiry(t, time.Hour)
		page, err := NewSandboxesService(f.api).List(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxes.ListRequest{})
		require.NoError(t, err)
		assert.Empty(t, page.Sandboxes)
	})

	t.Run("an unknown team is not found", func(t *testing.T) {
		t.Parallel()

		f := newListFixture(t)

		_, err := NewSandboxesService(f.api).List(t.Context(), uuid.New(), sandboxes.ListRequest{})
		requireAPIError(t, err, http.StatusNotFound, "Team not found")
	})
}

// ascendingListToken is a valid next token of an ascending list.
func ascendingListToken(t *testing.T) string {
	t.Helper()

	f := newListFixture(t)
	f.runWith(t, nil, nil)
	f.runWith(t, nil, nil)
	page, err := NewSandboxesService(f.api).List(t.Context(), f.teamID, sandboxes.ListRequest{Ascending: true, Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, page.NextPageToken)

	return page.NextPageToken
}

func TestMapListParams(t *testing.T) {
	t.Parallel()

	startedAfter := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	assert.Equal(t, api.GetV2SandboxesParams{}, mapListParams(sandboxes.ListRequest{}))
	assert.Equal(t, api.GetV2SandboxesParams{
		State:        &[]api.SandboxState{api.Paused},
		Metadata:     new("owner=core"),
		Order:        new(api.Asc),
		StartedAfter: &startedAfter,
		Template:     new("base"),
		Limit:        new(int32(10)),
		NextToken:    new("token"),
	}, mapListParams(sandboxes.ListRequest{
		States:       []sandboxes.State{sandboxes.StatePaused},
		Metadata:     map[string]string{"owner": "core"},
		Ascending:    true,
		StartedAfter: startedAfter,
		Template:     new("base"),
		Limit:        10,
		PageToken:    "token",
	}))
}

// Any filter reaches the core as the REST parameter that decodes to it.
func TestEncodeMetadataFilter(t *testing.T) {
	t.Parallel()

	assert.Nil(t, encodeMetadataFilter(nil))
	assert.Nil(t, encodeMetadataFilter(map[string]string{}))
	for _, filter := range []map[string]string{
		{"owner": "core"},
		{"a&b=c": "d=e&f", "100%": "%25 +x", "": "", "ключ": "значение"},
	} {
		encoded := encodeMetadataFilter(filter)
		require.NotNil(t, encoded)
		decoded, err := utils.ParseMetadata(t.Context(), encoded)
		require.NoError(t, err, *encoded)
		assert.Equal(t, filter, *decoded, *encoded)
	}
}

// A field the REST list item gains must be carried by sandboxes.Sandbox, or
// the private list cannot answer it.
func TestMapSandboxToListedSandboxCoversEveryField(t *testing.T) {
	t.Parallel()

	value := reflect.ValueOf(mapSandboxToListedSandbox(everySandboxField(time.Now(), time.Now())))
	for i := range value.NumField() {
		assert.False(t, value.Field(i).IsZero(), "carry %s in sandboxes.Sandbox and set it in everySandboxField", value.Type().Field(i).Name)
	}
}

// The REST items of running, pausing and paused sandboxes, pinned so a change
// to the mapping both routes share cannot change the body unnoticed.
func TestListedSandboxesBody(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 12, 3, 9, 0, 0, 123456789, time.UTC)
	end := start.Add(time.Hour)
	expires := end.Add(time.Hour)
	ttl := 2 * time.Hour
	envdVersion := "0.5.0"
	disk := int64(1024)
	live := instanceInfoToPaginatedSandboxes([]sandbox.Sandbox{
		{
			SandboxID: "irunning", ClientID: "client", BaseTemplateID: "base", Alias: new("alias"), StartTime: start, EndTime: end,
			VCpu: 2, RamMB: 512, TotalDiskSizeMB: 1024, State: sandbox.StateRunning, EnvdVersion: envdVersion,
			Metadata: map[string]string{"owner": "test"}, PausedTTL: &ttl, VolumeMounts: []*dbtypes.SandboxVolumeMountConfig{{Name: "data", Path: "/data"}},
		},
		{SandboxID: "ipausing", BaseTemplateID: "base", StartTime: start, EndTime: end, State: sandbox.StatePausing, Metadata: map[string]string{}},
	})
	paused := snapshotsToPaginatedSandboxes(t.Context(), []queries.GetSnapshotsWithCursorRow{
		{
			Snapshot: queries.Snapshot{
				SandboxID: "ipaused", BaseEnvID: "base", SandboxStartedAt: pgtype.Timestamptz{Time: start, Valid: true}, ExpiresAt: &expires,
				Metadata: dbtypes.JSONBStringMap{"owner": "test"}, Config: &dbtypes.PausedSandboxConfig{PausedTTL: new(int64(3600))},
			},
			Aliases: []string{"alias", "other"}, BuildEnvdVersion: &envdVersion, BuildTotalDiskSizeMb: &disk, BuildVcpu: 2, BuildRamMb: 512,
			BuildCreatedAt: end, BuildEnvdUnresponsive: new(true),
		},
		{Snapshot: queries.Snapshot{SandboxID: "ilegacy", BaseEnvID: "base"}, BuildEnvdVersion: &envdVersion, BuildTotalDiskSizeMb: &disk},
	})

	body, err := json.Marshal(mapPaginatedSandboxesToListedSandboxes(append(live, paused...)))
	require.NoError(t, err)
	assert.JSONEq(t, `[
		{
			"sandboxID": "irunning", "templateID": "base", "alias": "alias", "clientID": "client",
			"startedAt": "2026-12-03T09:00:00.123456789Z", "endAt": "2026-12-03T10:00:00.123456789Z",
			"cpuCount": 2, "memoryMB": 512, "diskSizeMB": 1024, "envdVersion": "0.5.0", "state": "running",
			"metadata": {"owner": "test"}, "pausedRetentionSeconds": 7200, "expiresAt": null,
			"volumeMounts": [{"name": "data", "path": "/data"}]
		},
		{
			"sandboxID": "ipausing", "templateID": "base", "clientID": "",
			"startedAt": "2026-12-03T09:00:00.123456789Z", "endAt": "2026-12-03T10:00:00.123456789Z",
			"cpuCount": 0, "memoryMB": 0, "diskSizeMB": 0, "envdVersion": "", "state": "paused",
			"metadata": {}, "pausedRetentionSeconds": null, "expiresAt": null, "volumeMounts": []
		},
		{
			"sandboxID": "ipaused", "templateID": "base", "alias": "alias", "clientID": "6532622b",
			"startedAt": "2026-12-03T09:00:00.123456789Z", "endAt": "2026-12-03T10:00:00.123456789Z",
			"cpuCount": 2, "memoryMB": 512, "diskSizeMB": 1024, "envdVersion": "0.5.0", "state": "paused",
			"envdUnresponsiveAtPause": true, "metadata": {"owner": "test"}, "pausedRetentionSeconds": 3600,
			"expiresAt": "2026-12-03T11:00:00.123456789Z", "volumeMounts": []
		},
		{
			"sandboxID": "ilegacy", "templateID": "base", "clientID": "6532622b",
			"startedAt": "0001-01-01T00:00:00Z", "endAt": "0001-01-01T00:00:00Z",
			"cpuCount": 0, "memoryMB": 0, "diskSizeMB": 1024, "envdVersion": "0.5.0", "state": "paused",
			"pausedRetentionSeconds": null, "expiresAt": null
		}
	]`, string(body))
}
