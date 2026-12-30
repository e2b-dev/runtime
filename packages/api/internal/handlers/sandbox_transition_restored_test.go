package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

// resumeWaitStub scripts the record reads and the wait a resume of a Pausing
// sandbox goes through.
type resumeWaitStub struct {
	reads   []sandbox.Sandbox
	waitErr error
	calls   int
}

func (s *resumeWaitStub) GetSandbox(context.Context, uuid.UUID, string) (sandbox.Sandbox, error) {
	i := min(s.calls, len(s.reads)-1)
	s.calls++

	return s.reads[i], nil
}

func (s *resumeWaitStub) WaitForStateChange(context.Context, uuid.UUID, string) error {
	return s.waitErr
}

func postResume(t *testing.T, teamID uuid.UUID, sandboxID string, stub *resumeWaitStub) *httptest.ResponseRecorder {
	t.Helper()

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+sandboxID+"/resume", nil)
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team:   &dbtypes.Team{ID: teamID, Slug: "test-team"},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	})

	store := &APIStore{resumeBackendOverride: stub}
	store.PostSandboxesSandboxIDResume(ginCtx, sandboxID)

	return recorder
}

// A resume that waited on a pause the node refused answers 409 already
// running — the sandbox is healthy — never 500.
func TestResume_RestoredPauseAnswersAlreadyRunning(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	sandboxID := "i" + id.Generate()
	pausing := sandbox.Sandbox{SandboxID: sandboxID, TeamID: teamID, State: sandbox.StatePausing}
	running := pausing
	running.State = sandbox.StateRunning

	recorder := postResume(t, teamID, sandboxID, &resumeWaitStub{reads: []sandbox.Sandbox{pausing, running}, waitErr: sandbox.ErrTransitionRestored})

	require.Equal(t, http.StatusConflict, recorder.Code)
	assert.Contains(t, recorder.Body.String(), "already running")
}

// The transition can complete before the wait looks and report nothing; the
// re-read finds the sandbox running and answers 409 instead of starting a
// second instance.
func TestResume_CompletedRestoreIsCaughtByTheReRead(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	sandboxID := "i" + id.Generate()
	pausing := sandbox.Sandbox{SandboxID: sandboxID, TeamID: teamID, State: sandbox.StatePausing}
	running := pausing
	running.State = sandbox.StateRunning

	recorder := postResume(t, teamID, sandboxID, &resumeWaitStub{reads: []sandbox.Sandbox{pausing, running}, waitErr: nil})

	require.Equal(t, http.StatusConflict, recorder.Code)
	assert.Contains(t, recorder.Body.String(), "already running")
}

// The wait can end and leave the sandbox pausing: a pause that was cut off, or a
// new one. The resume has started nothing.
func TestResume_StillPausingAfterTheWaitIsRetryable(t *testing.T) {
	t.Parallel()

	for name, waitErr := range map[string]error{"wait ended": nil, "pause restored": sandbox.ErrTransitionRestored} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			teamID := uuid.New()
			sandboxID := "i" + id.Generate()
			pausing := sandbox.Sandbox{SandboxID: sandboxID, TeamID: teamID, State: sandbox.StatePausing}

			recorder := postResume(t, teamID, sandboxID, &resumeWaitStub{reads: []sandbox.Sandbox{pausing}, waitErr: waitErr})

			assert.Equal(t, http.StatusServiceUnavailable, recorder.Code)
			assert.Equal(t, "true", recorder.Header().Get(apierrors.ShouldRetryHeader))
			assert.Contains(t, recorder.Body.String(), "please retry in a few seconds")
		})
	}
}

// connectStub answers "pausing" until the wait reports the restore, then
// answers with the running sandbox.
type connectStub struct {
	sbx      sandbox.Sandbox
	waited   bool
	waitErr  error
	waitCall int
}

func (s *connectStub) KeepAliveFor(_ context.Context, _ uuid.UUID, sandboxID string, _ time.Duration, _ bool) (*sandbox.Sandbox, *api.APIError) {
	if !s.waited {
		return nil, &api.APIError{Code: http.StatusConflict, Err: &sandbox.NotRunningError{SandboxID: sandboxID, State: sandbox.StatePausing}, ClientMsg: "pausing"}
	}

	return &s.sbx, nil
}

func (s *connectStub) WaitForStateChange(context.Context, uuid.UUID, string) error {
	s.waitCall++
	s.waited = true

	return s.waitErr
}

func (s *connectStub) RecordConnectMemoryIgnored(context.Context) {}

func (s *connectStub) RecordConnectCPUCountIgnored(context.Context) {}

// A connect that waited on a refused-and-restored pause re-reads and connects
// to the running sandbox.
func TestConnect_RestoredPauseConnects(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	sandboxID := "i" + id.Generate()
	stub := &connectStub{
		sbx:     sandbox.Sandbox{SandboxID: sandboxID, TeamID: teamID, State: sandbox.StateRunning, StartTime: time.Now(), EndTime: time.Now().Add(time.Hour)},
		waitErr: sandbox.ErrTransitionRestored,
	}

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+sandboxID+"/connect", strings.NewReader(`{"timeout":60}`))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team:   &dbtypes.Team{ID: teamID, Slug: "test-team"},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	})

	store := &APIStore{connectBackendOverride: stub}
	store.PostSandboxesSandboxIDConnect(ginCtx, sandboxID)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.Equal(t, 1, stub.waitCall)
}

// A sandbox created before its cluster moved to a new domain connects with
// the cluster's current domain, not the one recorded at creation.
func TestConnect_AnswersWithTheClustersCurrentDomain(t *testing.T) {
	t.Parallel()

	teamID, clusterID := uuid.New(), uuid.New()
	sandboxID := "i" + id.Generate()
	recorded, current := "c-1.old.example.test", "c-1.new.example.test"
	stub := &connectStub{
		waited: true,
		sbx: sandbox.Sandbox{
			SandboxID: sandboxID, TeamID: teamID, ClusterID: clusterID, Domain: &recorded,
			State: sandbox.StateRunning, StartTime: time.Now(), EndTime: time.Now().Add(time.Hour),
		},
	}

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+sandboxID+"/connect", strings.NewReader(`{"timeout":60}`))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team:   &dbtypes.Team{ID: teamID, Slug: "test-team", ClusterID: &clusterID},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	})

	store := &APIStore{connectBackendOverride: stub, clusters: clusters.NewTestPool(clusters.NewTestCluster(clusterID, &current))}
	store.PostSandboxesSandboxIDConnect(ginCtx, sandboxID)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var body api.Sandbox
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	require.NotNil(t, body.Domain)
	assert.Equal(t, current, *body.Domain)
}

// unseenRecord is a read of the store from before the sandbox had a record.
type unseenRecord struct{ connectOrchestrator }

func (unseenRecord) GetSandbox(context.Context, uuid.UUID, string) (sandbox.Sandbox, error) {
	return sandbox.Sandbox{}, sandbox.ErrNotFound
}

func (unseenRecord) KeepAliveFor(context.Context, uuid.UUID, string, time.Duration, bool) (*sandbox.Sandbox, *api.APIError) {
	return nil, &api.APIError{Code: http.StatusNotFound, Err: sandbox.ErrNotFound}
}

// The request read no record, so only its start finds the sandbox still pausing.
func TestStart_ThatFindsTheSandboxPausingIsRetryable(t *testing.T) {
	t.Parallel()

	for name, handle := range map[string]func(a *APIStore, c *gin.Context, sandboxID string){
		"resume":  func(a *APIStore, c *gin.Context, sandboxID string) { a.PostSandboxesSandboxIDResume(c, sandboxID) },
		"connect": func(a *APIStore, c *gin.Context, sandboxID string) { a.PostSandboxesSandboxIDConnect(c, sandboxID) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			flags, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
			sbx := f.runSandbox(t, &startingAndStoppingNode{}, flags)
			require.Nil(t, f.api.pauseSandbox(t.Context(), f.teamID, sbx.SandboxID, pauseOptions{}))
			now := time.Now()
			_, apiErr := f.api.orchestrator.CreateSandbox(t.Context(), sbx.SandboxID, uuid.NewString(), f.team, f.api.buildResumeSandboxData(sbx.SandboxID, nil, nil), now, now.Add(time.Hour), time.Hour, true, false, sandbox.CreationMetadata{})
			require.Nil(t, apiErr)
			_, _, finish, err := f.store.StartRemoving(t.Context(), f.teamID, sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
			require.NoError(t, err)
			finish(t.Context(), errors.New("cut off"))
			unseen := unseenRecord{connectOrchestrator: f.api.orchestrator}
			f.api.resumeBackendOverride, f.api.connectBackendOverride = unseen, unseen

			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(`{"timeout":60}`))
			c.Request.Header.Set("Content-Type", "application/json")
			auth.SetTeamInfoForTest(t, c, f.team)
			handle(f.api, c, sbx.SandboxID)

			assert.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
			assert.Contains(t, recorder.Body.String(), "please retry in a few seconds")
			assert.Equal(t, "true", recorder.Header().Get(apierrors.ShouldRetryHeader))
		})
	}
}
