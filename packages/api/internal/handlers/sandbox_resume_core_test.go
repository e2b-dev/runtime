package handlers

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func resumeTestTeam(teamID uuid.UUID) *authtypes.Team {
	return &authtypes.Team{
		Team:   &dbtypes.Team{ID: teamID, Slug: "test-team"},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	}
}

func newResumeCoreStore(t *testing.T) (*APIStore, *startRecorder, uuid.UUID, string) {
	t.Helper()

	store, teamID, sandboxID := newPausedSnapshotStore(t, false, nil, 0, currentEnvd, nil)
	starts := &startRecorder{}
	store.resumeBackendOverride = notFoundResumeBackend{}
	store.createBackendOverride, store.templateSpawnCounter = starts, testSpawnCounter(t)

	return store, starts, teamID, sandboxID
}

func TestResumeCore_ZeroParamsResumeWithRESTDefaults(t *testing.T) {
	t.Parallel()

	store, starts, teamID, sandboxID := newResumeCoreStore(t)

	sbx, apiErr := store.resumeSandbox(t.Context(), resumeTestTeam(teamID), sandboxID, resumeSandboxParams{})

	require.Nil(t, apiErr)
	require.NotNil(t, sbx)
	assert.Equal(t, sandboxID, sbx.SandboxID)
	require.Equal(t, 1, starts.calls)
	assert.True(t, starts.isResume)
	assert.False(t, starts.coldBoot)
	assert.Equal(t, sandbox.SandboxTimeoutDefault, starts.timeout)
}

func TestResumeCore_TimeoutParam(t *testing.T) {
	t.Parallel()

	store, starts, teamID, sandboxID := newResumeCoreStore(t)

	_, apiErr := store.resumeSandbox(t.Context(), resumeTestTeam(teamID), sandboxID, resumeSandboxParams{
		ResumedSandbox: api.ResumedSandbox{Timeout: new(int32(600))},
	})

	require.Nil(t, apiErr)
	assert.Equal(t, 600*time.Second, starts.timeout)
}

func TestResumeCore_NotFound(t *testing.T) {
	t.Parallel()

	store, starts, teamID, sandboxID := newResumeCoreStore(t)

	for _, tt := range []struct {
		name      string
		teamID    uuid.UUID
		sandboxID string
	}{
		{name: "no snapshot", teamID: teamID, sandboxID: "i" + id.Generate()},
		{name: "another team's snapshot", teamID: uuid.New(), sandboxID: sandboxID},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sbx, apiErr := store.resumeSandbox(t.Context(), resumeTestTeam(tt.teamID), tt.sandboxID, resumeSandboxParams{})

			assert.Nil(t, sbx)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusNotFound, apiErr.Code)
			assert.Equal(t, utils.SandboxNotFoundMsg(tt.sandboxID), apiErr.ClientMsg)
			assert.Zero(t, starts.calls)
		})
	}
}

func TestResumeCore_AlreadyRunningConflicts(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	sandboxID := "i" + id.Generate()
	running := sandbox.Sandbox{SandboxID: sandboxID, TeamID: teamID, State: sandbox.StateRunning}
	store := &APIStore{resumeBackendOverride: &resumeWaitStub{reads: []sandbox.Sandbox{running}}}

	sbx, apiErr := store.resumeSandbox(t.Context(), resumeTestTeam(teamID), sandboxID, resumeSandboxParams{})

	assert.Nil(t, sbx)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusConflict, apiErr.Code)
	assert.Equal(t, "Sandbox "+sandboxID+" is already running", apiErr.ClientMsg)
}

func TestResumeCore_InvalidSandboxID(t *testing.T) {
	t.Parallel()

	sbx, apiErr := (&APIStore{}).resumeSandbox(t.Context(), resumeTestTeam(uuid.New()), "a-b-c", resumeSandboxParams{})

	assert.Nil(t, sbx)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusBadRequest, apiErr.Code)
	assert.Equal(t, "Invalid sandbox ID", apiErr.ClientMsg)
}
