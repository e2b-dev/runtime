package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	sharedUtils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

func TestListBuilds_PaginatesNewestFirstWithinTheTeam(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	now := time.Now().UTC().Truncate(time.Second)

	// The two older builds share a second, so the cursor must keep the
	// fraction for the second page to start between them.
	templateID := testutils.CreateTestTemplate(t, testDB, teamID)
	oldest := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now.Add(-2*time.Hour+200*time.Millisecond))
	middle := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now.Add(-2*time.Hour+600*time.Millisecond))
	newest := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now.Add(-time.Hour))

	otherTemplateID := testutils.CreateTestTemplate(t, testDB, testutils.CreateTestTeam(t, testDB))
	insertAssignedTestBuild(t, ctx, testDB, otherTemplateID, dbtypes.BuildStatusGroupReady, now)

	first, cursor := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{Limit: new(int32(2))})
	require.Equal(t, []uuid.UUID{newest, middle}, buildIDs(first))
	require.NotEmpty(t, cursor)

	second, cursor := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{Limit: new(int32(2)), Cursor: &cursor})
	assert.Equal(t, []uuid.UUID{oldest}, buildIDs(second))
	assert.Empty(t, cursor, "the last page has no next cursor")
}

// The first page starts from a fixed far-future position, so a build whose
// creation time is ahead of the app's clock is still listed.
func TestListBuilds_FirstPageListsBuildsAheadOfTheAppClock(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)

	templateID := testutils.CreateTestTemplate(t, testDB, teamID)
	ahead := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupInProgress, time.Now().UTC().Add(time.Hour))

	builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{})

	assert.Equal(t, []uuid.UUID{ahead}, buildIDs(builds))
}

func TestListBuilds_FiltersByBuildIDTemplateIDOrAlias(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	now := time.Now().UTC().Truncate(time.Second)

	plainTemplate := testutils.CreateTestTemplate(t, testDB, teamID)
	plainOld := insertAssignedTestBuild(t, ctx, testDB, plainTemplate, dbtypes.BuildStatusGroupReady, now.Add(-2*time.Hour))
	plainNew := insertAssignedTestBuild(t, ctx, testDB, plainTemplate, dbtypes.BuildStatusGroupReady, now.Add(-time.Hour))

	aliasedTemplate, alias := testutils.CreateTestTemplateWithAlias(t, testDB, teamID)
	aliased := insertAssignedTestBuild(t, ctx, testDB, aliasedTemplate, dbtypes.BuildStatusGroupReady, now)

	for name, tc := range map[string]struct {
		filter       string
		wantIDs      []uuid.UUID
		wantTemplate string
	}{
		"a build ID lists that build":               {filter: plainOld.String(), wantIDs: []uuid.UUID{plainOld}, wantTemplate: plainTemplate},
		"a template ID lists the template's builds": {filter: plainTemplate, wantIDs: []uuid.UUID{plainNew, plainOld}, wantTemplate: plainTemplate},
		"an alias lists its template's builds":      {filter: alias, wantIDs: []uuid.UUID{aliased}, wantTemplate: alias},
		"surrounding whitespace is ignored":         {filter: "  " + alias + " ", wantIDs: []uuid.UUID{aliased}, wantTemplate: alias},
		"a build ID of no team build lists nothing": {filter: uuid.NewString()},
		"a name matching no template lists nothing": {filter: "no-such-template"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{BuildIdOrTemplate: &tc.filter})

			assert.Equal(t, tc.wantIDs, buildIDs(builds))
			for _, build := range builds {
				assert.Equal(t, tc.wantTemplate, build.Template)
			}
		})
	}
}

func TestBuilds_ForkCheckpointVisibleOnlyToOwningTeam(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	team := testutils.CreateTestTeam(t, db)
	other := testutils.CreateTestTeam(t, db)
	base := testutils.CreateTestTemplate(t, db, team)
	forkID, buildID := testutils.BeginTestForkCheckpoint(t, db, team, base, "parent")

	building := api.GetUnstableBuildsParams{Statuses: &api.BuildStatuses{api.BuildStatusBuilding}}
	builds, _ := listBuilds(t, db, team, building)
	require.Equal(t, []uuid.UUID{buildID}, buildIDs(builds))
	assert.Equal(t, forkID, builds[0].TemplateId)
	builds, _ = listBuilds(t, db, other, building)
	assert.Empty(t, builds)

	require.NoError(t, db.SqlcClient.FinishForkBuild(t.Context(), queries.FinishForkBuildParams{
		ForkEnvID: forkID, BuildID: buildID,
	}))

	for _, filter := range []*string{nil, &forkID, new(buildID.String())} {
		params := api.GetUnstableBuildsParams{BuildIdOrTemplate: filter}
		builds, _ = listBuilds(t, db, team, params)
		require.Equal(t, []uuid.UUID{buildID}, buildIDs(builds))
		assert.Equal(t, api.BuildStatusSuccess, builds[0].Status)
		builds, _ = listBuilds(t, db, other, params)
		assert.Empty(t, builds)
	}

	assert.Equal(t, http.StatusOK, serveGetBuild(t, db, team, buildID.String()).Code)
	assert.Equal(t, http.StatusNotFound, serveGetBuild(t, db, other, buildID.String()).Code)

	statuses := func(teamID uuid.UUID) []api.BuildStatusItem {
		t.Helper()
		recorder := serveBuildsHandler(t, &APIStore{sqlcDB: db.SqlcClient}, teamTestCaller(teamID, nil), func(store *APIStore, c *gin.Context) {
			store.GetUnstableBuildsStatuses(c, api.GetUnstableBuildsStatusesParams{BuildIds: []uuid.UUID{buildID}})
		})
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var response api.BuildsStatusesResponse
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))

		return response.BuildStatuses
	}
	items := statuses(team)
	require.Len(t, items, 1)
	assert.Equal(t, buildID, items[0].Id)
	assert.Equal(t, api.BuildStatusSuccess, items[0].Status)
	assert.Empty(t, statuses(other))
}

func TestListBuilds_PagesTheActiveAssignmentsOfTheFilteredTemplate(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	original := testutils.CreateTestTemplate(t, testDB, teamID)
	shared := testutils.CreateTestTemplate(t, testDB, testutils.CreateTestTeam(t, testDB))
	deleted := testutils.CreateTestTemplate(t, testDB, teamID)
	alias := "shared"
	createTestTemplateAliasWithName(ctx, t, testDB, original, alias, new("first"))
	createTestTemplateAliasWithName(ctx, t, testDB, shared, alias, new("second"))
	createTestTemplateAliasWithName(ctx, t, testDB, shared, "alpha", nil)
	createTestTemplateAliasWithName(ctx, t, testDB, deleted, alias, nil)

	// Two builds share a creation time, so the higher ID comes first.
	now := time.Now().UTC().Truncate(time.Second)
	first := insertTestBuild(t, ctx, testDB, original, dbtypes.BuildStatusGroupReady, 2, now)
	second := insertTestBuild(t, ctx, testDB, original, dbtypes.BuildStatusGroupReady, 2, now)
	if first.String() < second.String() {
		first, second = second, first
	}

	// The newest assignment to an active template names the first build's
	// template. Those of the second build tie, so the higher assignment ID does.
	insertTemplateTagAssignment(t, ctx, testDB, original, first, "default", now)
	insertTemplateTagAssignment(t, ctx, testDB, shared, first, "stable", now.Add(time.Second))
	insertTemplateTagAssignment(t, ctx, testDB, shared, first, "beta", now.Add(time.Second))
	insertTemplateTagAssignment(t, ctx, testDB, deleted, first, "latest", now.Add(2*time.Second))
	softDeleteTestTemplate(t, ctx, testDB, deleted)
	secondTemplate, secondAlias := shared, "alpha"
	toShared := insertTemplateTagAssignment(t, ctx, testDB, shared, second, "stable", now)
	toOriginal := insertTemplateTagAssignment(t, ctx, testDB, original, second, "default", now)
	if toOriginal.String() > toShared.String() {
		secondTemplate, secondAlias = original, alias
	}

	failed := insertTestBuild(t, ctx, testDB, original, dbtypes.BuildStatusGroupFailed, 2, now.Add(time.Minute))
	insertTemplateTagAssignment(t, ctx, testDB, shared, failed, "stable", now.Add(time.Minute))

	// Another team's build of the same template, and a build of a template the filter
	// does not name. That template's alias sorts before every other one.
	insertAssignedTestBuild(t, ctx, testDB, shared, dbtypes.BuildStatusGroupReady, now.Add(2*time.Minute))
	unrelated := testutils.CreateTestTemplate(t, testDB, teamID)
	createTestTemplateAliasWithName(ctx, t, testDB, unrelated, "aardvark", nil)
	insertAssignedTestBuild(t, ctx, testDB, unrelated, dbtypes.BuildStatusGroupReady, now.Add(3*time.Minute))

	type listed struct {
		id              uuid.UUID
		template, alias string
	}
	for name, tc := range map[string]struct {
		filter string
		want   []listed
	}{
		"by template ID": {filter: shared, want: []listed{{failed, shared, "alpha"}, {first, shared, "alpha"}, {second, shared, "alpha"}}},
		"by alias":       {filter: alias, want: []listed{{failed, shared, "alpha"}, {first, shared, "alpha"}, {second, secondTemplate, secondAlias}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			list := func(params api.GetUnstableBuildsParams) ([]listed, string) {
				t.Helper()
				params.BuildIdOrTemplate = &tc.filter
				builds, cursor := listBuilds(t, testDB, teamID, params)
				var got []listed
				for _, build := range builds {
					got = append(got, listed{build.Id, build.TemplateId, build.Template})
				}

				return got, cursor
			}

			got, cursor := list(api.GetUnstableBuildsParams{})
			assert.Equal(t, tc.want, got)
			assert.Empty(t, cursor)

			params := api.GetUnstableBuildsParams{Limit: new(int32(1)), Statuses: &api.BuildStatuses{api.BuildStatusSuccess}}
			got, cursor = list(params)
			require.Equal(t, tc.want[1:2], got)
			require.NotEmpty(t, cursor)

			params.Cursor = &cursor
			got, cursor = list(params)
			assert.Equal(t, tc.want[2:], got)
			assert.Empty(t, cursor, "the last page has no next cursor")
		})
	}

	builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{BuildIdOrTemplate: &deleted})
	assert.Empty(t, builds)

	// The handler cuts a page to its limit, so it cannot show that a query read more.
	statuses := []string{string(dbtypes.BuildStatusGroupReady), string(dbtypes.BuildStatusGroupFailed)}
	byID, err := testDB.SqlcClient.GetTeamBuildsPageByTemplateID(ctx, queries.GetTeamBuildsPageByTemplateIDParams{
		TeamID: teamID, TemplateID: shared, Statuses: statuses, CursorCreatedAt: buildsFirstPageTime, CursorID: buildsFirstPageID, LimitPlusOne: 2,
	})
	require.NoError(t, err)
	assert.Len(t, byID, 2)
	byAlias, err := testDB.SqlcClient.GetTeamBuildsPageByTemplateAlias(ctx, queries.GetTeamBuildsPageByTemplateAliasParams{
		TeamID: teamID, TemplateAlias: alias, Statuses: statuses, CursorCreatedAt: buildsFirstPageTime, CursorID: buildsFirstPageID, LimitPlusOne: 2,
	})
	require.NoError(t, err)
	assert.Len(t, byAlias, 2)
}

func TestListBuilds_FiltersByStatus(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	now := time.Now().UTC().Truncate(time.Second)

	templateID := testutils.CreateTestTemplate(t, testDB, teamID)
	failed := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupFailed, now.Add(-4*time.Hour))
	setBuildReasonMessage(t, ctx, testDB, failed, "step 3 failed")
	uploaded := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now.Add(-3*time.Hour))
	building := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupInProgress, now.Add(-2*time.Hour))
	pending := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupPending, now.Add(-time.Hour))

	for name, tc := range map[string]struct {
		statuses   *api.BuildStatuses
		wantIDs    []uuid.UUID
		wantStatus api.BuildStatus
	}{
		"building covers pending and running builds": {statuses: &api.BuildStatuses{api.BuildStatusBuilding}, wantIDs: []uuid.UUID{pending, building}, wantStatus: api.BuildStatusBuilding},
		"success covers uploaded builds":             {statuses: &api.BuildStatuses{api.BuildStatusSuccess}, wantIDs: []uuid.UUID{uploaded}, wantStatus: api.BuildStatusSuccess},
		"failed lists failed builds":                 {statuses: &api.BuildStatuses{api.BuildStatusFailed}, wantIDs: []uuid.UUID{failed}, wantStatus: api.BuildStatusFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{Statuses: tc.statuses})

			assert.Equal(t, tc.wantIDs, buildIDs(builds))
			for _, build := range builds {
				assert.Equal(t, tc.wantStatus, build.Status)
			}
		})
	}

	t.Run("building with another status lists both", func(t *testing.T) {
		t.Parallel()

		builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{Statuses: &api.BuildStatuses{api.BuildStatusFailed, api.BuildStatusBuilding}})

		assert.Equal(t, []uuid.UUID{pending, building, failed}, buildIDs(builds))
	})

	t.Run("no status lists every build", func(t *testing.T) {
		t.Parallel()

		builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{})

		assert.Equal(t, []uuid.UUID{pending, building, uploaded, failed}, buildIDs(builds))
	})

	t.Run("only a failed build carries its failure message", func(t *testing.T) {
		t.Parallel()

		builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{})

		for _, build := range builds {
			if build.Id == failed {
				assert.Equal(t, new("step 3 failed"), build.StatusMessage)
			} else {
				assert.Nil(t, build.StatusMessage)
			}
		}
	})
}

func TestListBuilds_PaginatesBuildingBuilds(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	now := time.Now().UTC().Truncate(time.Second)

	templateID := testutils.CreateTestTemplate(t, testDB, teamID)
	oldest := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupPending, now.Add(-5*time.Hour))
	insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now.Add(-4*time.Hour))
	middle := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupInProgress, now.Add(-3*time.Hour))
	insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupFailed, now.Add(-2*time.Hour))
	newest := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupPending, now.Add(-time.Hour))

	deletedTemplateID := testutils.CreateTestTemplate(t, testDB, teamID)
	insertAssignedTestBuild(t, ctx, testDB, deletedTemplateID, dbtypes.BuildStatusGroupInProgress, now.Add(-90*time.Minute))
	softDeleteTestTemplate(t, ctx, testDB, deletedTemplateID)

	otherTemplateID := testutils.CreateTestTemplate(t, testDB, testutils.CreateTestTeam(t, testDB))
	insertAssignedTestBuild(t, ctx, testDB, otherTemplateID, dbtypes.BuildStatusGroupInProgress, now)

	statuses := &api.BuildStatuses{api.BuildStatusBuilding}

	first, cursor := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{Statuses: statuses, Limit: new(int32(2))})
	require.Equal(t, []uuid.UUID{newest, middle}, buildIDs(first))
	require.NotEmpty(t, cursor)

	second, cursor := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{Statuses: statuses, Limit: new(int32(2)), Cursor: &cursor})
	assert.Equal(t, []uuid.UUID{oldest}, buildIDs(second))
	assert.Empty(t, cursor, "the last page has no next cursor")
}

func TestIsBuildingStatusGroups(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		statuses *api.BuildStatuses
		want     bool
	}{
		"building":                 {statuses: &api.BuildStatuses{api.BuildStatusBuilding}, want: true},
		"building twice":           {statuses: &api.BuildStatuses{api.BuildStatusBuilding, api.BuildStatusBuilding}, want: true},
		"building and failed":      {statuses: &api.BuildStatuses{api.BuildStatusBuilding, api.BuildStatusFailed}},
		"success":                  {statuses: &api.BuildStatuses{api.BuildStatusSuccess}},
		"no status lists them all": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, isBuildingStatusGroups(buildStatusGroupsFilter(tc.statuses)))
		})
	}

	t.Run("the order of the groups does not matter", func(t *testing.T) {
		t.Parallel()

		groups := buildStatusGroupsFilter(&api.BuildStatuses{api.BuildStatusBuilding})
		slices.Reverse(groups)

		assert.True(t, isBuildingStatusGroups(groups))
	})
}

func TestListBuilds_RejectsMalformedCursors(t *testing.T) {
	t.Parallel()

	for name, cursor := range map[string]string{
		"without a separator": "2026-01-01T00:00:00Z",
		"with a bad time":     "yesterday|" + uuid.NewString(),
		"with a bad build ID": "2026-01-01T00:00:00Z|not-a-uuid",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			recorder := serveBuildsHandler(t, &APIStore{}, teamTestCaller(uuid.New(), nil), func(store *APIStore, c *gin.Context) {
				store.GetUnstableBuilds(c, api.GetUnstableBuildsParams{Cursor: &cursor})
			})

			assert.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
		})
	}
}

func TestBuildsStatuses_ReturnsOnlyTheTeamsBuilds(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	now := time.Now().UTC().Truncate(time.Second)

	templateID := testutils.CreateTestTemplate(t, testDB, teamID)
	running := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupInProgress, now.Add(-time.Hour))
	failed := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupFailed, now)
	setBuildReasonMessage(t, ctx, testDB, failed, "out of disk")

	otherTemplateID := testutils.CreateTestTemplate(t, testDB, testutils.CreateTestTeam(t, testDB))
	otherTeams := insertAssignedTestBuild(t, ctx, testDB, otherTemplateID, dbtypes.BuildStatusGroupInProgress, now)

	recorder := serveBuildsHandler(t, &APIStore{sqlcDB: testDB.SqlcClient}, teamTestCaller(teamID, nil), func(store *APIStore, c *gin.Context) {
		store.GetUnstableBuildsStatuses(c, api.GetUnstableBuildsStatusesParams{BuildIds: []uuid.UUID{running, failed, otherTeams}})
	})
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var response api.BuildsStatusesResponse
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))

	byID := make(map[uuid.UUID]api.BuildStatusItem, len(response.BuildStatuses))
	for _, status := range response.BuildStatuses {
		byID[status.Id] = status
	}
	require.Len(t, byID, 2, "another team's build is left out")
	assert.Equal(t, api.BuildStatusBuilding, byID[running].Status)
	assert.Nil(t, byID[running].StatusMessage)
	assert.Equal(t, api.BuildStatusFailed, byID[failed].Status)
	assert.Equal(t, new("out of disk"), byID[failed].StatusMessage)
}

func TestBuildsStatuses_RejectsMoreThanAHundredIDs(t *testing.T) {
	t.Parallel()

	ids := make([]uuid.UUID, maxBuildStatusesIDs+1)
	for i := range ids {
		ids[i] = uuid.New()
	}

	recorder := serveBuildsHandler(t, &APIStore{}, teamTestCaller(uuid.New(), nil), func(store *APIStore, c *gin.Context) {
		store.GetUnstableBuildsStatuses(c, api.GetUnstableBuildsStatusesParams{BuildIds: ids})
	})

	assert.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestGetBuild_ReturnsTheBuildWithItsTemplateNames(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	createdAt := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)

	templateID, alias := testutils.CreateTestTemplateWithAlias(t, testDB, teamID)
	buildID := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupFailed, createdAt)
	setBuildReasonMessage(t, ctx, testDB, buildID, "step 3 failed")

	recorder := serveGetBuild(t, testDB, teamID, buildID.String())
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var build api.BuildInfo
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &build))
	assert.Equal(t, &[]string{alias}, build.Names)
	assert.True(t, createdAt.Equal(build.CreatedAt))
	assert.Equal(t, api.BuildStatusFailed, build.Status)
	assert.Equal(t, new("step 3 failed"), build.StatusMessage)
}

func TestBuilds_ReturnSizesAndResizeLimits(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)
	now := time.Now().UTC().Truncate(time.Second)

	templateID := testutils.CreateTestTemplate(t, testDB, teamID)
	fixed := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now.Add(-2*time.Hour))
	resizable := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now.Add(-time.Hour))
	setBuildResizeLimits(t, ctx, testDB, resizable, 8, 8192, nil)
	// A snapshot of a grown sandbox starts at the size it was taken at.
	grown := insertAssignedTestBuild(t, ctx, testDB, templateID, dbtypes.BuildStatusGroupReady, now)
	setBuildResizeLimits(t, ctx, testDB, grown, 8, 8192, new(int64(6144)))

	type sizes struct {
		cpu, memory       int64
		maxCPU, maxMemory *int64
	}
	want := map[uuid.UUID]sizes{
		fixed:     {cpu: 2, memory: 2048},
		resizable: {cpu: 2, memory: 2048, maxCPU: new(int64(8)), maxMemory: new(int64(8192))},
		grown:     {cpu: 2, memory: 6144, maxCPU: new(int64(8)), maxMemory: new(int64(8192))},
	}

	builds, _ := listBuilds(t, testDB, teamID, api.GetUnstableBuildsParams{})
	require.Len(t, builds, len(want))
	for _, build := range builds {
		got := sizes{build.CpuCount, build.MemoryMB, build.MaxCpuCount, build.MaxMemoryMB}
		assert.Equal(t, want[build.Id], got, "listed build %s", build.Id)
	}

	for buildID, w := range want {
		recorder := serveGetBuild(t, testDB, teamID, buildID.String())
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

		var build api.BuildInfo
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &build))
		got := sizes{build.CpuCount, build.MemoryMB, build.MaxCpuCount, build.MaxMemoryMB}
		assert.Equal(t, w, got, "build %s", buildID)
	}
}

func TestGetBuild_RefusesBuildsItCannotRead(t *testing.T) {
	t.Parallel()

	testDB := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, testDB)

	otherTemplateID := testutils.CreateTestTemplate(t, testDB, testutils.CreateTestTeam(t, testDB))
	otherTeams := insertAssignedTestBuild(t, ctx, testDB, otherTemplateID, dbtypes.BuildStatusGroupReady, time.Now())

	deletedTemplateID := testutils.CreateTestTemplate(t, testDB, teamID)
	ofDeletedTemplate := insertAssignedTestBuild(t, ctx, testDB, deletedTemplateID, dbtypes.BuildStatusGroupReady, time.Now())
	softDeleteTestTemplate(t, ctx, testDB, deletedTemplateID)

	for name, tc := range map[string]struct {
		buildID  string
		wantCode int
	}{
		"another team's build is not found":        {buildID: otherTeams.String(), wantCode: http.StatusNotFound},
		"a deleted template's build is not found":  {buildID: ofDeletedTemplate.String(), wantCode: http.StatusNotFound},
		"a build ID that is not a UUID is refused": {buildID: "not-a-uuid", wantCode: http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			recorder := serveGetBuild(t, testDB, teamID, tc.buildID)

			assert.Equal(t, tc.wantCode, recorder.Code, recorder.Body.String())
		})
	}
}

func serveBuildsHandler(t *testing.T, store *APIStore, caller defaultTemplatesTestCaller, call func(*APIStore, *gin.Context)) *httptest.ResponseRecorder {
	t.Helper()

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/unstable/builds", nil)
	caller(t, ginCtx)

	call(store, ginCtx)

	return recorder
}

func listBuilds(t *testing.T, testDB *testutils.Database, teamID uuid.UUID, params api.GetUnstableBuildsParams) ([]api.ListedBuild, string) {
	t.Helper()

	recorder := serveBuildsHandler(t, &APIStore{sqlcDB: testDB.SqlcClient}, teamTestCaller(teamID, nil), func(store *APIStore, c *gin.Context) {
		store.GetUnstableBuilds(c, params)
	})
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var response api.BuildsListResponse
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))

	return response.Data, sharedUtils.DerefOrDefault(response.NextCursor, "")
}

func serveGetBuild(t *testing.T, testDB *testutils.Database, teamID uuid.UUID, buildID string) *httptest.ResponseRecorder {
	t.Helper()

	return serveBuildsHandler(t, &APIStore{sqlcDB: testDB.SqlcClient}, teamTestCaller(teamID, nil), func(store *APIStore, c *gin.Context) {
		store.GetUnstableBuildsBuildID(c, buildID)
	})
}

func buildIDs(builds []api.ListedBuild) []uuid.UUID {
	var ids []uuid.UUID
	for _, build := range builds {
		ids = append(ids, build.Id)
	}

	return ids
}

func setBuildReasonMessage(t *testing.T, ctx context.Context, testDB *testutils.Database, buildID uuid.UUID, message string) {
	t.Helper()

	err := testDB.SqlcClient.TestsRawSQL(ctx, `UPDATE public.env_builds SET reason = jsonb_build_object('message', $2::text) WHERE id = $1`, buildID, message)
	require.NoError(t, err, "Failed to set build reason")
}

func setBuildResizeLimits(t *testing.T, ctx context.Context, testDB *testutils.Database, buildID uuid.UUID, maxVcpu, maxRAMMB int64, startMemoryMB *int64) {
	t.Helper()

	err := testDB.SqlcClient.TestsRawSQL(ctx, `UPDATE public.env_builds SET max_vcpu = $2, max_ram_mb = $3, start_memory_mb = $4 WHERE id = $1`, buildID, maxVcpu, maxRAMMB, startMemoryMB)
	require.NoError(t, err, "Failed to set build resize limits")
}

// insertAssignedTestBuild inserts a build and assigns it to its template, as
// the builds queries only list assigned builds.
func insertAssignedTestBuild(t *testing.T, ctx context.Context, testDB *testutils.Database, templateID string, statusGroup dbtypes.BuildStatusGroup, createdAt time.Time) uuid.UUID {
	t.Helper()

	buildID := insertTestBuild(t, ctx, testDB, templateID, statusGroup, 2, createdAt)
	insertTemplateTagAssignment(t, ctx, testDB, templateID, buildID, "default", createdAt)

	return buildID
}
