package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/readmodel"
)

func TestProvisionProjectCreatesTeamAndZeroConcurrencyLimitsAtomically(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, auth := newManagementStore(t, db)
	project := newProjectFixture()
	shard := int32(42)

	maxFreeDisk := int64(51200)
	req := api.ManagementProjectProvisionRequest{
		Project: project.request(),
		Limits: api.ManagementProjectLimits{
			Revision:                 1,
			ConcurrentSandboxes:      0,
			MaxSandboxLengthHours:    12,
			MaxVcpu:                  16,
			MaxRamMb:                 32768,
			DiskMb:                   20480,
			ConcurrentTemplateBuilds: 30,
			EventsTtlDays:            14,
			DefaultFreeDiskSizeMb:    10240,
			MaxFreeDiskSizeMb:        &maxFreeDisk,
			ApiTeamRpsList:           60,
			ApiTeamRpsDelete:         100,
			MaxSecrets:               25,
		},
	}
	req.Project.Shard = &shard

	created := callProvisionProject(t, store, project.id, req)
	require.Equal(t, http.StatusCreated, created.Code, created.Body.String())
	assert.Equal(t, api.ManagementProject{
		Id: project.id, Shard: &shard, Name: "Acme", Slug: project.slug, Email: "ops@acme.test",
	}, decodeManagementProject(t, created))

	row, err := db.AuthDB.GetTeamByTeamID(t.Context(), project.id)
	require.NoError(t, err)
	team := readmodel.NewTeam(row)
	assert.Equal(t, &shard, team.Shard)
	assert.EqualValues(t, 0, team.Limits.SandboxConcurrency, "newly provisioned project must immediately serve 0 instead of default_limits")
	assert.EqualValues(t, 30, team.Limits.BuildConcurrency)
	assert.Equal(t, []uuid.UUID{project.id}, *auth.invalidatedTeamIDs)
}

func TestProvisionProjectIsIdempotentAndReconcilesOnNewerRevision(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	project := newProjectFixture()

	maxFreeDisk := int64(51200)
	req := api.ManagementProjectProvisionRequest{
		Project: project.request(),
		Limits: api.ManagementProjectLimits{
			Revision:                 2,
			ConcurrentSandboxes:      0,
			MaxSandboxLengthHours:    12,
			MaxVcpu:                  16,
			MaxRamMb:                 32768,
			DiskMb:                   20480,
			ConcurrentTemplateBuilds: 30,
			EventsTtlDays:            14,
			DefaultFreeDiskSizeMb:    10240,
			MaxFreeDiskSizeMb:        &maxFreeDisk,
			ApiTeamRpsList:           60,
			ApiTeamRpsDelete:         100,
			MaxSecrets:               25,
		},
	}

	first := callProvisionProject(t, store, project.id, req)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())

	replay := callProvisionProject(t, store, project.id, req)
	require.Equal(t, http.StatusOK, replay.Code, replay.Body.String())

	stale := req
	stale.Project.Name = "Acme Renamed"
	stale.Limits.Revision = 1
	stale.Limits.ConcurrentSandboxes = 99
	reconciled := callProvisionProject(t, store, project.id, stale)
	require.Equal(t, http.StatusOK, reconciled.Code, reconciled.Body.String())

	row, err := db.AuthDB.GetTeamByTeamID(t.Context(), project.id)
	require.NoError(t, err)
	assert.Equal(t, "Acme Renamed", row.Name)
	assert.EqualValues(t, 0, row.ConcurrentSandboxes)

	updated := stale
	updated.Limits.Revision = 3
	updated.Limits.ConcurrentSandboxes = 8
	advanced := callProvisionProject(t, store, project.id, updated)
	require.Equal(t, http.StatusOK, advanced.Code, advanced.Body.String())

	row, err = db.AuthDB.GetTeamByTeamID(t.Context(), project.id)
	require.NoError(t, err)
	assert.EqualValues(t, 8, row.ConcurrentSandboxes)
}

func TestProvisionProjectInvalidLimitsCreatesNoTeamRow(t *testing.T) {
	t.Parallel()

	maxFreeDisk := int64(51200)

	for name, mutate := range map[string]func(*api.ManagementProjectLimits){
		"negative concurrent_sandboxes":   func(l *api.ManagementProjectLimits) { l.ConcurrentSandboxes = -1 },
		"zero revision":                   func(l *api.ManagementProjectLimits) { l.Revision = 0 },
		"default free disk above ceiling": func(l *api.ManagementProjectLimits) { l.DefaultFreeDiskSizeMb = maxFreeDisk + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			store, auth := newManagementStore(t, db)
			project := newProjectFixture()

			limits := api.ManagementProjectLimits{
				Revision:                 1,
				ConcurrentSandboxes:      5,
				MaxSandboxLengthHours:    12,
				MaxVcpu:                  16,
				MaxRamMb:                 32768,
				DiskMb:                   20480,
				ConcurrentTemplateBuilds: 30,
				EventsTtlDays:            14,
				DefaultFreeDiskSizeMb:    10240,
				MaxFreeDiskSizeMb:        &maxFreeDisk,
				ApiTeamRpsList:           60,
				ApiTeamRpsDelete:         100,
				MaxSecrets:               25,
			}
			mutate(&limits)

			res := callProvisionProject(t, store, project.id, api.ManagementProjectProvisionRequest{
				Project: project.request(),
				Limits:  limits,
			})
			require.Equal(t, http.StatusBadRequest, res.Code, res.Body.String())
			assert.False(t, teamRowExists(t, db, project.id), "invalid limits must not leave a team row behind")
			assert.Empty(t, *auth.invalidatedTeamIDs)
		})
	}
}

func TestProvisionProjectSlugConflictReturns409AndCreatesNothing(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, auth := newManagementStore(t, db)
	incumbent := newProjectFixture()
	challenger := newProjectFixture()

	maxFreeDisk := int64(51200)
	validLimits := api.ManagementProjectLimits{
		Revision:                 1,
		ConcurrentSandboxes:      5,
		MaxSandboxLengthHours:    12,
		MaxVcpu:                  16,
		MaxRamMb:                 32768,
		DiskMb:                   20480,
		ConcurrentTemplateBuilds: 30,
		EventsTtlDays:            14,
		DefaultFreeDiskSizeMb:    10240,
		MaxFreeDiskSizeMb:        &maxFreeDisk,
		ApiTeamRpsList:           60,
		ApiTeamRpsDelete:         100,
		MaxSecrets:               25,
	}

	require.Equal(t, http.StatusCreated, callProvisionProject(t, store, incumbent.id, api.ManagementProjectProvisionRequest{
		Project: incumbent.request(),
		Limits:  validLimits,
	}).Code)

	*auth.invalidatedTeamIDs = nil

	conflictReq := challenger.request()
	conflictReq.Slug = incumbent.slug
	conflict := callProvisionProject(t, store, challenger.id, api.ManagementProjectProvisionRequest{
		Project: conflictReq,
		Limits:  validLimits,
	})
	require.Equal(t, http.StatusConflict, conflict.Code, conflict.Body.String())
	assert.False(t, teamRowExists(t, db, challenger.id))
	assert.Empty(t, *auth.invalidatedTeamIDs)
}

func callProvisionProject(t *testing.T, store *APIStore, projectID uuid.UUID, req api.ManagementProjectProvisionRequest) *httptest.ResponseRecorder {
	t.Helper()

	body, err := json.Marshal(req)
	require.NoError(t, err)

	return callManagement(t, store, http.MethodPut, "/unstable/management/projects/"+projectID.String()+"/provision", string(body))
}

func teamRowExists(t *testing.T, db *testutils.Database, teamID uuid.UUID) bool {
	t.Helper()

	var exists bool
	require.NoError(t, db.SqlcClient.TestsRawSQLQuery(t.Context(),
		"SELECT EXISTS (SELECT 1 FROM public.teams WHERE id = $1)",
		func(rows pgx.Rows) error {
			require.True(t, rows.Next())

			return rows.Scan(&exists)
		}, teamID))

	return exists
}
