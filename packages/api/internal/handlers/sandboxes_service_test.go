package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/middleware"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/pauselimit"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type holdRefusalStorage struct {
	sandbox.Storage

	refused  func()
	removing chan context.Context
}

func (s *holdRefusalStorage) BeginRemoving(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandbox.RemoveOpts) (sandbox.StateTransition, bool, error) {
	if s.removing != nil {
		select {
		case s.removing <- ctx:
		default:
		}
	}
	transition, alreadyDone, err := s.Storage.BeginRemoving(ctx, teamID, sandboxID, opts)
	if errors.Is(err, sandbox.ErrLifecycleHeld) && s.refused != nil {
		s.refused()
	}

	return transition, alreadyDone, err
}

type killFixture struct {
	expiryFixture

	storage *holdRefusalStorage
}

func newKillFixture(t *testing.T) killFixture {
	t.Helper()

	db := testutils.SetupDatabase(t)
	redisClient := redis_utils.SetupInstance(t)
	redisStorage, err := sandboxredis.NewStorage(redisClient, noop.NewMeterProvider())
	require.NoError(t, err)
	go redisStorage.Start(t.Context())
	t.Cleanup(func() { redisStorage.Close(context.WithoutCancel(t.Context())) })
	storage := &holdRefusalStorage{Storage: redisStorage}
	store := sandbox.NewStore(storage, redisreservations.NewReservationStorage(redisClient, redisStorage.Notifier()), sandbox.Callbacks{
		AsyncNewlyCreatedSandbox: func(context.Context, sandbox.Sandbox, sandbox.CreationMetadata) {},
	})
	sem, err := sharedutils.NewAdjustableSemaphore(10)
	require.NoError(t, err)
	authService, err := authservice.NewAuthService(t.Context(), redisClient, db.AuthDB, auth.ProviderConfig{}, http.DefaultClient)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, authService.Close(context.WithoutCancel(t.Context()))) })

	teamID := testutils.CreateTestTeam(t, db)

	return killFixture{
		expiryFixture: expiryFixture{
			db:    db,
			store: store,
			api: &APIStore{
				redisClient:           redisClient,
				authService:           authService,
				sqlcDB:                db.SqlcClient,
				orchestrator:          orchestrator.NewTestOrchestratorWithStore(store),
				templateCache:         templatecache.NewTemplateCache(db.SqlcClient, redisClient),
				snapshotCache:         snapshotcache.NewSnapshotCache(db.SqlcClient, redisClient),
				snapshotBuildQuerySem: sem,
			},
			teamID: teamID,
			base:   testutils.CreateTestTemplate(t, db, teamID),
		},
		storage: storage,
	}
}

func (f killFixture) held(t *testing.T) string {
	t.Helper()

	sandboxID := "i" + id.Generate()
	f.run(t, sandboxID)
	sbx, err := f.store.Get(t.Context(), f.teamID, sandboxID)
	require.NoError(t, err)
	hold := sandbox.Hold{TeamID: f.teamID, SandboxID: sandboxID, ExecutionID: sbx.ExecutionID, SourceNodeID: sbx.NodeID, ID: uuid.NewString()}
	require.NoError(t, f.store.HoldExecution(t.Context(), hold, time.Now().Add(time.Hour)))

	return sandboxID
}

func requireAPIError(t *testing.T, err error, code int, msg string) {
	t.Helper()

	apiErr, ok := errors.AsType[*api.APIError](err)
	require.True(t, ok, "%T: %v", err, err)
	assert.Equal(t, code, apiErr.Code)
	assert.Equal(t, msg, apiErr.ClientMsg)
	assert.NotEmpty(t, err.Error())
}

func TestSandboxesKill(t *testing.T) {
	t.Parallel()

	t.Run("a paused sandbox is deleted and stays claimed", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		require.NoError(t, NewSandboxesService(f.api).Kill(t.Context(), f.teamID, sandboxID))
		assert.True(t, f.resumeBlocked(t, sandboxID))
		requireAPIError(t, NewSandboxesService(f.api).Kill(t.Context(), f.teamID, sandboxID), http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})

	t.Run("an unknown sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := "i" + id.Generate()

		requireAPIError(t, NewSandboxesService(f.api).Kill(t.Context(), f.teamID, sandboxID), http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})

	t.Run("another team's sandbox is not found and survives", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		otherTeamID := testutils.CreateTestTeam(t, f.db)

		requireAPIError(t, NewSandboxesService(f.api).Kill(t.Context(), otherTeamID, sandboxID), http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
		require.NoError(t, NewSandboxesService(f.api).Kill(t.Context(), f.teamID, sandboxID))
	})

	t.Run("a held sandbox is a conflict", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.held(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f.storage.refused = sync.OnceFunc(cancel)

		requireAPIError(t, NewSandboxesService(f.api).Kill(ctx, f.teamID, sandboxID), http.StatusConflict, utils.SandboxLifecycleHeldMsg(sandboxID))
		_, err := f.store.Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
	})

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)

		requireAPIError(t, NewSandboxesService(f.api).Kill(t.Context(), f.teamID, "a-b-c"), http.StatusBadRequest, "Invalid sandbox ID")
	})
}

func TestSandboxesCoreContext(t *testing.T) {
	t.Parallel()

	f := newKillFixture(t)
	sandboxID := f.held(t)
	team, err := f.api.authService.GetTeamByID(t.Context(), f.teamID)
	require.NoError(t, err)
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.LocalhostForwardingControlFlag.Key()).VariationForAll(false).VariationForKey(featureflags.TeamKind, f.teamID.String(), true))
	source.Update(source.Flag(featureflags.NodesSchedulingAPIFlag.Key()).VariationForAll(false).VariationForKey(featureflags.ClusterKind, clusters.WithClusterFallback(team.ClusterID).String(), true))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
	f.storage.removing = make(chan context.Context, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.storage.refused = sync.OnceFunc(cancel)

	called := time.Now()
	requireAPIError(t, NewSandboxesService(f.api).Kill(ctx, f.teamID, sandboxID), http.StatusConflict, utils.SandboxLifecycleHeldMsg(sandboxID))
	returned := time.Now()
	coreCtx := <-f.storage.removing
	deadline, ok := coreCtx.Deadline()
	require.True(t, ok)
	assert.False(t, deadline.Before(called.Add(cfg.RequestTimeout)))
	assert.False(t, deadline.After(returned.Add(cfg.RequestTimeout)))
	assert.True(t, flags.BoolFlag(coreCtx, featureflags.LocalhostForwardingControlFlag))
	assert.True(t, flags.BoolFlag(coreCtx, featureflags.NodesSchedulingAPIFlag))
}

func TestSandboxesErrorsFormat(t *testing.T) {
	t.Parallel()

	require.NoError(t, asError(nil))

	clientOnly := &api.APIError{Code: http.StatusNotFound, ClientMsg: "Sandbox sbx not found"}
	err := asError(clientOnly)
	requireAPIError(t, err, http.StatusNotFound, "Sandbox sbx not found")
	assert.Contains(t, err.Error(), "Sandbox sbx not found")
	require.NoError(t, clientOnly.Err)

	cause := errors.New("cause")
	err = asError(&api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error", Err: cause})
	requireAPIError(t, err, http.StatusInternalServerError, "Error")
	assert.Equal(t, "cause", err.Error())
}

func TestSandboxesPause(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox is paused with a memory snapshot", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		var opts sandbox.RemoveOpts
		f.api.pauseBackendOverride = pauseBackendStub{opts: &opts}

		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), f.teamID, "i"+id.Generate()))
		assert.Equal(t, sandbox.StateActionPause, opts.Action)
		assert.True(t, opts.WaitForLifecycleHold)
		assert.False(t, opts.FilesystemOnly)
		assert.False(t, opts.RequireEnvdHealthy)
	})

	t.Run("a paused sandbox is a conflict", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		requireAPIError(t, NewSandboxesService(f.api).Pause(t.Context(), f.teamID, sandboxID), http.StatusConflict, "Error pausing sandbox - sandbox '"+sandboxID+"' is already paused")
	})

	t.Run("a rate limit that targets the team applies", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		source := ldtestdata.DataSource()
		source.Update(source.Flag(featureflags.SandboxPauseRateLimitFlag.Key()).
			Variations(ldvalue.Null(), ldvalue.CopyArbitraryValue(map[string]int{"limit": 1, "period_s": 60})).
			FallthroughVariationIndex(0).
			VariationIndexForKey(featureflags.TeamKind, f.teamID.String(), 1))
		flags, err := featureflags.NewClientWithDatasource(source)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
		f.api.pauseLimiter, err = pauselimit.New(f.api.redisClient, flags, noop.NewMeterProvider())
		require.NoError(t, err)
		otherTeamID := testutils.CreateTestTeam(t, f.db)
		sandboxID := "i" + id.Generate()

		f.api.pauseBackendOverride = runningExecution("first")
		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), otherTeamID, sandboxID))
		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), f.teamID, sandboxID))
		f.api.pauseBackendOverride = runningExecution("second")
		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), otherTeamID, sandboxID))
		err = NewSandboxesService(f.api).Pause(t.Context(), f.teamID, sandboxID)
		apiErr, ok := errors.AsType[*api.APIError](err)
		require.True(t, ok, "%T: %v", err, err)
		assert.Equal(t, http.StatusTooManyRequests, apiErr.Code)
	})
}

func TestSandboxesNotImplemented(t *testing.T) {
	t.Parallel()

	s := NewSandboxesService(&APIStore{})
	_, err := s.Create(t.Context(), uuid.New(), sandboxes.CreateSandboxRequest{TemplateID: "base"})
	requireAPIError(t, err, http.StatusNotImplemented, "Not implemented")
	_, err = s.Resume(t.Context(), uuid.New(), "sbx", 0)
	requireAPIError(t, err, http.StatusNotImplemented, "Not implemented")
}

func deleteSandbox(t *testing.T, f killFixture, sandboxID string) *httptest.ResponseRecorder {
	t.Helper()

	team, err := f.api.authService.GetTeamByID(t.Context(), f.teamID)
	require.NoError(t, err)
	r := gin.New()
	r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, team) }, middleware.EnforceBlockedTeam())
	r.DELETE("/sandboxes/:sandboxID", func(c *gin.Context) { f.api.DeleteSandboxesSandboxID(c, c.Param("sandboxID")) })
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/sandboxes/"+sandboxID, nil))

	return recorder
}

func errorMessage(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()

	var apiErr api.Error
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))

	return apiErr.Message
}

func TestDeleteSandboxesSandboxID(t *testing.T) {
	t.Parallel()

	f := newKillFixture(t)
	sandboxID := f.pausedWithExpiry(t, time.Hour)

	recorder := deleteSandbox(t, f, sandboxID)
	require.Equal(t, http.StatusNoContent, recorder.Code)
	assert.Empty(t, recorder.Body.String())
	assert.True(t, f.resumeBlocked(t, sandboxID))

	recorder = deleteSandbox(t, f, sandboxID)
	require.Equal(t, http.StatusNotFound, recorder.Code)
	assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), errorMessage(t, recorder))

	recorder = deleteSandbox(t, f, "a-b-c")
	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestSandboxesTeam(t *testing.T) {
	t.Parallel()

	t.Run("an unknown team is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		requireAPIError(t, NewSandboxesService(f.api).Kill(t.Context(), uuid.New(), sandboxID), http.StatusNotFound, "Team not found")
	})

	t.Run("a banned or blocked team is served: the caller has verified it", func(t *testing.T) {
		t.Parallel()

		for _, update := range []string{
			"UPDATE public.teams SET is_banned = true WHERE id = $1",
			"UPDATE public.teams SET is_blocked = true, blocked_reason = 'unpaid' WHERE id = $1",
		} {
			f := newKillFixture(t)
			sandboxID := f.pausedWithExpiry(t, time.Hour)
			require.NoError(t, f.db.AuthDB.TestsRawSQL(t.Context(), update, f.teamID))

			require.NoError(t, NewSandboxesService(f.api).Kill(t.Context(), f.teamID, sandboxID), update)
			assert.True(t, f.resumeBlocked(t, sandboxID), update)
		}
	})
}
