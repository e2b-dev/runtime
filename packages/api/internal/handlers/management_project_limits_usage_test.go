package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
)

type fakeProjectConcurrentSandboxCounter struct {
	count     int64
	err       error
	gotTeamID uuid.UUID
}

func (f *fakeProjectConcurrentSandboxCounter) CountConcurrentSandboxes(_ context.Context, teamID uuid.UUID) (int64, error) {
	f.gotTeamID = teamID

	return f.count, f.err
}

func TestManagementGetProjectLimitsUsage(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	projectID := testutils.CreateTestTeam(t, db)

	counter := &fakeProjectConcurrentSandboxCounter{count: 3}
	store.projectConcurrentSandboxesOverride = counter

	res := callManagement(t, store, http.MethodGet, "/unstable/management/projects/"+projectID.String()+"/limits/usage", "")
	require.Equal(t, http.StatusOK, res.Code, res.Body.String())

	var body api.ManagementProjectLimitsUsage
	require.NoError(t, json.Unmarshal(res.Body.Bytes(), &body))
	assert.EqualValues(t, 3, body.ConcurrentSandboxes)
	assert.Equal(t, projectID, counter.gotTeamID)
}

func TestManagementGetProjectLimitsUsageNotFoundForUnknownOrDeletedProject(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	store.projectConcurrentSandboxesOverride = &fakeProjectConcurrentSandboxCounter{}

	unknown := callManagement(t, store, http.MethodGet, "/unstable/management/projects/"+uuid.NewString()+"/limits/usage", "")
	require.Equal(t, http.StatusNotFound, unknown.Code, unknown.Body.String())

	deletedID := testutils.CreateTestTeam(t, db)
	markProjectDeleted(t, db, deletedID)
	deleted := callManagement(t, store, http.MethodGet, "/unstable/management/projects/"+deletedID.String()+"/limits/usage", "")
	require.Equal(t, http.StatusNotFound, deleted.Code, deleted.Body.String())
}

func TestManagementGetProjectLimitsUsageReturns500OnBackendError(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	projectID := testutils.CreateTestTeam(t, db)
	store.projectConcurrentSandboxesOverride = &fakeProjectConcurrentSandboxCounter{
		err: errors.New("sandbox store unavailable"),
	}

	res := callManagement(t, store, http.MethodGet, "/unstable/management/projects/"+projectID.String()+"/limits/usage", "")
	require.Equal(t, http.StatusInternalServerError, res.Code, res.Body.String())
}
