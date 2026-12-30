package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldlog"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"golang.org/x/sync/errgroup"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/middleware"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/pauselimit"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type holdRefusalStorage struct {
	sandbox.Storage

	refused func()
	// joined runs once a removal has found another one under way.
	joined   func()
	removing chan context.Context
	adds     atomic.Int32
	failGet  atomic.Bool
	// got runs after each read of a record.
	got func(ctx context.Context)
}

func (s *holdRefusalStorage) Get(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandbox.Sandbox, error) {
	if s.failGet.CompareAndSwap(true, false) {
		return sandbox.Sandbox{}, errors.New("connection reset")
	}

	sbx, err := s.Storage.Get(ctx, teamID, sandboxID)
	if s.got != nil {
		s.got(ctx)
	}

	return sbx, err
}

func (s *holdRefusalStorage) Add(ctx context.Context, sbx sandbox.Sandbox) error {
	s.adds.Add(1)

	return s.Storage.Add(ctx, sbx)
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
	if err == nil && transition.InFlightID != "" && s.joined != nil {
		s.joined()
	}

	return transition, alreadyDone, err
}

// unsupportedPause is a node's refusal to pause a sandbox whose guest cannot be
// paused without its memory.
func unsupportedPause(t *testing.T) error {
	t.Helper()

	refusal, err := status.New(codes.FailedPrecondition, "no freeze").WithDetails(&errdetails.ErrorInfo{Domain: sandboxtypes.PauseRefusalDomain, Reason: sandboxtypes.PauseRefusedUnsupportedReason})
	require.NoError(t, err)

	return refusal.Err()
}

type killFixture struct {
	expiryFixture

	storage *holdRefusalStorage
	team    *authtypes.Team
}

type scanCountHook struct {
	count *atomic.Int64
}

func (h scanCountHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h scanCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "scan" {
			h.count.Add(1)
		}

		return next(ctx, cmd)
	}
}

func (h scanCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if cmd.Name() == "scan" {
				h.count.Add(1)
			}
		}

		return next(ctx, cmds)
	}
}

func newKillFixture(t *testing.T, hooks ...redis.Hook) killFixture {
	t.Helper()

	redisClient := redis_utils.SetupInstance(t)
	for _, h := range hooks {
		redisClient.AddHook(h)
	}

	return newKillFixtureOn(t, redisClient)
}

func newKillFixtureOn(t *testing.T, redisClient redis.UniversalClient) killFixture {
	t.Helper()

	db := testutils.SetupDatabase(t)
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

	tokens, err := sandbox.NewAccessTokenGenerator("test-seed")
	require.NoError(t, err)
	teamID := testutils.CreateTestTeam(t, db)
	team, err := authService.GetTeamByID(t.Context(), teamID)
	require.NoError(t, err)
	// Tests change the team after the fixture; the service must read it again.
	require.NoError(t, authService.InvalidateTeamCache(t.Context(), teamID))

	snapshots := snapshotcache.NewSnapshotCache(db.SqlcClient, redisClient)

	return killFixture{
		expiryFixture: expiryFixture{
			db:    db,
			store: store,
			api: &APIStore{
				redisClient:          redisClient,
				authService:          authService,
				sqlcDB:               db.SqlcClient,
				orchestrator:         orchestrator.NewTestOrchestratorWithDB(store, db.SqlcClient, snapshots),
				templateCache:        templatecache.NewTemplateCache(db.SqlcClient, redisClient),
				snapshotCache:        snapshots,
				snapshotDeleteSem:    sem,
				accessTokenGenerator: tokens,
			},
			teamID: teamID,
			base:   testutils.CreateTestTemplate(t, db, teamID),
		},
		storage: storage,
		team:    team,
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

		var scanCount atomic.Int64
		f := newKillFixture(t, scanCountHook{count: &scanCount})
		sandboxID := f.pausedWithExpiry(t, time.Hour)
		scanCount.Store(0)

		require.NoError(t, NewSandboxesService(f.api).Kill(t.Context(), f.teamID, sandboxID))
		assert.Zero(t, scanCount.Load())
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
	team := f.team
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

	require.NoError(t, asError(t.Context(), nil))

	clientOnly := &api.APIError{Code: http.StatusNotFound, ClientMsg: "Sandbox sbx not found"}
	err := asError(t.Context(), clientOnly)
	requireAPIError(t, err, http.StatusNotFound, "Sandbox sbx not found")
	assert.Contains(t, err.Error(), "Sandbox sbx not found")
	require.NoError(t, clientOnly.Err)

	cause := errors.New("cause")
	err = asError(t.Context(), &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error", Err: cause, Retryable: apierrors.CanRetry})
	requireAPIError(t, err, http.StatusInternalServerError, "Error")
	assert.Equal(t, "cause", err.Error())
	apiErr, _ := errors.AsType[*api.APIError](err)
	assert.Equal(t, apierrors.CanRetry, apiErr.Retryable)
}

func TestSandboxesErrorsAfterTheCallEnded(t *testing.T) {
	t.Parallel()

	ended, cancel := context.WithTimeoutCause(t.Context(), 0, sharedmiddleware.ErrRequestTimeout)
	t.Cleanup(cancel)
	<-ended.Done()
	live := t.Context()

	tests := []struct {
		name     string
		ended    bool
		apiErr   *api.APIError
		timedOut bool
	}{
		{name: "a server error after the call ended carries its cause", ended: true, apiErr: &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error waiting for sandbox to pause"}, timedOut: true},
		{name: "a client error after the call ended does not", ended: true, apiErr: &api.APIError{Code: http.StatusNotFound, ClientMsg: "Sandbox sbx not found"}},
		{name: "a server error in a live call does not", apiErr: &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := live
			if tt.ended {
				ctx = ended
			}
			apiErr, ok := errors.AsType[*api.APIError](asError(ctx, tt.apiErr))
			require.True(t, ok)
			assert.Equal(t, tt.apiErr.ClientMsg, apiErr.ClientMsg)
			assert.Equal(t, tt.timedOut, errors.Is(apiErr.Err, sharedmiddleware.ErrRequestTimeout))
		})
	}
}

func TestSandboxesPause(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox is paused with a memory snapshot", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		var opts sandbox.RemoveOpts
		f.api.pauseBackendOverride = pauseBackendStub{opts: &opts}

		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), f.teamID, "i"+id.Generate(), sandboxes.PauseRequest{}))
		assert.Equal(t, sandbox.StateActionPause, opts.Action)
		assert.True(t, opts.WaitForLifecycleHold)
		assert.False(t, opts.FilesystemOnly)
		assert.False(t, opts.RequireEnvdHealthy)
	})

	t.Run("the request asks the node for what the REST body asks", func(t *testing.T) {
		t.Parallel()

		for body, req := range map[string]sandboxes.PauseRequest{
			`{"memory": false}`:                              {FilesystemOnly: true},
			`{"requireHealthyGuest": true}`:                  {RequireHealthyGuest: true},
			`{"memory": false, "requireHealthyGuest": true}`: {FilesystemOnly: true, RequireHealthyGuest: true},
		} {
			f := newKillFixture(t)
			var opts sandbox.RemoveOpts
			f.api.pauseBackendOverride = pauseBackendStub{opts: &opts}

			require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), f.teamID, "i"+id.Generate(), req), body)
			_, restOpts, _ := postPauseWithBody(t, nil, body)
			restOpts.ExpectExecutionID = opts.ExpectExecutionID
			assert.Equal(t, restOpts, opts, body)
		}
	})

	t.Run("a strict pause of an unresponsive guest is refused as REST refuses it", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.api.pauseBackendOverride = pauseBackendStub{err: orchestrator.PauseRefusedEnvdUnresponsiveError{}}

		err := NewSandboxesService(f.api).Pause(t.Context(), f.teamID, testPauseSandboxID, sandboxes.PauseRequest{RequireHealthyGuest: true})
		recorder, _, _ := postPauseWithBody(t, orchestrator.PauseRefusedEnvdUnresponsiveError{}, `{"requireHealthyGuest": true}`)
		requireAPIError(t, err, recorder.Code, errorMessage(t, recorder))
	})

	t.Run("a paused sandbox is a conflict", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		requireAPIError(t, NewSandboxesService(f.api).Pause(t.Context(), f.teamID, sandboxID, sandboxes.PauseRequest{}), http.StatusConflict, "Error pausing sandbox - sandbox '"+sandboxID+"' is already paused")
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
		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), otherTeamID, sandboxID, sandboxes.PauseRequest{}))
		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), f.teamID, sandboxID, sandboxes.PauseRequest{}))
		f.api.pauseBackendOverride = runningExecution("second")
		require.NoError(t, NewSandboxesService(f.api).Pause(t.Context(), otherTeamID, sandboxID, sandboxes.PauseRequest{}))
		err = NewSandboxesService(f.api).Pause(t.Context(), f.teamID, sandboxID, sandboxes.PauseRequest{})
		apiErr, ok := errors.AsType[*api.APIError](err)
		require.True(t, ok, "%T: %v", err, err)
		assert.Equal(t, http.StatusTooManyRequests, apiErr.Code)
		var delayed interface{ RetryAfter() time.Duration }
		require.ErrorAs(t, apiErr.Err, &delayed)
		assert.Positive(t, delayed.RetryAfter())
		assert.Equal(t, time.Duration(delayed.RetryAfter().Seconds())*time.Second, delayed.RetryAfter())
	})
}

func (f killFixture) resumable(t *testing.T) *startRecorder {
	t.Helper()

	starts := &startRecorder{}
	f.api.featureFlags = connectMemoryFlags(t, false)
	f.api.resumeBackendOverride = notFoundResumeBackend{}
	f.api.createBackendOverride, f.api.templateSpawnCounter = starts, testSpawnCounter(t)

	return starts
}

func TestSandboxesResume(t *testing.T) {
	t.Parallel()

	t.Run("a paused sandbox is resumed for the timeout", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		sbx, err := NewSandboxesService(f.api).Resume(t.Context(), f.teamID, sandboxID, 10*time.Minute)
		require.NoError(t, err)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		require.Equal(t, 1, starts.calls)
		assert.True(t, starts.isResume)
		assert.Equal(t, 10*time.Minute, starts.timeout)

		// The resume answers the detail GET answers for the started sandbox.
		assert.False(t, sbx.EndTime.IsZero())
		assert.Equal(t, consts.ClientID, sbx.ClientID)
		assert.Equal(t, 10*time.Minute, sbx.EndTime.Sub(sbx.StartTime), "%s - %s", sbx.EndTime, sbx.StartTime)
		assert.Equal(t, int32(2048), sbx.MemoryMB)
		assert.Nil(t, sbx.Pause)
	})

	t.Run("a zero timeout is the REST default", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		_, err := NewSandboxesService(f.api).Resume(t.Context(), f.teamID, sandboxID, 0)
		require.NoError(t, err)
		assert.Equal(t, sandbox.SandboxTimeoutDefault, starts.timeout)
	})

	t.Run("an unknown sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := "i" + id.Generate()

		_, err := NewSandboxesService(f.api).Resume(t.Context(), f.teamID, sandboxID, 0)
		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), err.Error())
		assert.Zero(t, starts.calls)
	})
}

func (f killFixture) creatable(t *testing.T) (*coreCreateStart, string, string) {
	t.Helper()

	ctx := t.Context()
	flags, err := featureflags.NewClientWithLogLevel("", "", "", ldlog.Error)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(ctx))) })
	tokens, err := sandbox.NewAccessTokenGenerator("test-seed")
	require.NoError(t, err)
	start := &coreCreateStart{}
	f.api.featureFlags, f.api.accessTokenGenerator = flags, tokens
	f.api.createBackendOverride, f.api.templateSpawnCounter = start, testSpawnCounter(t)

	teamSlug := testutils.GetTeamSlug(t, ctx, f.db, f.teamID)
	templateID := createTestTemplate(ctx, t, f.db, f.teamID)
	createTestTemplateAliasWithName(ctx, t, f.db, templateID, "seam-create", &teamSlug)
	buildID := testutils.CreateTestBuild(t, ctx, f.db, templateID, dbtypes.BuildStatusGroupReady)
	require.NoError(t, f.db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.env_builds SET envd_version = '0.5.0' WHERE id = $1", buildID))
	testutils.CreateTestBuildAssignment(t, ctx, f.db, templateID, buildID, id.DefaultTag)

	return start, templateID, id.WithNamespace(teamSlug, "seam-create")
}

func TestSandboxesCreate(t *testing.T) {
	t.Parallel()

	t.Run("a sandbox is created with the request", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, templateID, ref := f.creatable(t)

		sbx, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{
			TemplateID:       ref,
			Timeout:          2 * time.Minute,
			Metadata:         map[string]string{"owner": "seam"},
			EnvVars:          map[string]string{"FOO": "bar"},
			WorkloadType:     "batch",
			WorkloadID:       "job-1",
			WorkloadRevision: "7",
		})
		require.NoError(t, err)
		require.Equal(t, 1, start.calls)
		assert.True(t, strings.HasPrefix(sbx.SandboxID, InstanceIDPrefix))
		assert.Equal(t, templateID, sbx.TemplateID)
		assert.Equal(t, "0.5.0", sbx.EnvdVersion)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		assert.Equal(t, 2*time.Minute, start.timeout)
		assert.Equal(t, map[string]string{"owner": "seam"}, start.data.Metadata)
		assert.Equal(t, map[string]string{"FOO": "bar"}, start.data.EnvVars)
		assert.Equal(t, sandboxtypes.Workload{Type: "batch", ID: "job-1", Revision: "7"}, start.data.Workload)

		// The create answers the detail GET answers for the new sandbox.
		assert.Equal(t, map[string]string{"owner": "seam"}, sbx.Metadata)
		assert.Equal(t, consts.ClientID, sbx.ClientID)
		assert.False(t, sbx.StartTime.IsZero())
		assert.Nil(t, sbx.Pause)
		require.NotNil(t, sbx.Lifecycle)
		assert.Equal(t, sandboxes.OnTimeoutKill, sbx.Lifecycle.OnTimeout)
	})

	t.Run("a zero request takes the REST defaults", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)

		_, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref})
		require.NoError(t, err)
		assert.Equal(t, sandbox.SandboxTimeoutDefaultV2, start.timeout)
		assert.Nil(t, start.data.Metadata)
		assert.Nil(t, start.data.EnvVars)
		assert.False(t, start.data.AutoPause)
		assert.Nil(t, start.data.PausedTTL)
		assert.Zero(t, start.data.Workload)
	})

	t.Run("the pause options reach the start", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)

		_, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{
			TemplateID:      ref,
			AutoPause:       new(true),
			AutoResume:      new(true),
			PausedRetention: new(2 * time.Hour),
		})
		require.NoError(t, err)
		assert.True(t, start.data.AutoPause)
		require.NotNil(t, start.data.AutoResume)
		assert.Equal(t, new(2*time.Hour), start.data.PausedTTL)
	})

	t.Run("an option the REST API refuses is refused", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)

		_, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref, AutoPauseMemory: new(false)})
		apiErr, ok := errors.AsType[*api.APIError](err)
		require.True(t, ok, "%T: %v", err, err)
		assert.Equal(t, http.StatusBadRequest, apiErr.Code)
		assert.Zero(t, start.calls)
	})

	t.Run("a project's localhost forwarding default applies when the control flag targets the team", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, templateID, ref := f.creatable(t)
		require.NoError(t, f.db.SqlcClient.TestsRawSQL(t.Context(), "UPDATE public.env_builds SET envd_version = $2 WHERE id IN (SELECT build_id FROM public.env_build_assignments WHERE env_id = $1)", templateID, sharedutils.MinEnvdVersionForExposeLocalhostPorts))
		require.NoError(t, f.db.SqlcClient.TestsRawSQL(t.Context(), "INSERT INTO projection.project_settings (project_id, revision, sandbox_default_expose_localhost_ports) VALUES ($1, 1, false)", f.teamID))
		source := ldtestdata.DataSource()
		source.Update(source.Flag(featureflags.LocalhostForwardingControlFlag.Key()).VariationForAll(false).VariationForKey(featureflags.TeamKind, f.teamID.String(), true))
		flags, err := featureflags.NewClientWithDatasource(source)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
		f.api.featureFlags = flags

		_, err = NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref})
		require.NoError(t, err)
		require.NotNil(t, start.data.Network)
		require.NotNil(t, start.data.Network.Ingress)
		require.NotNil(t, start.data.Network.Ingress.ExposeLocalhostPorts)
		assert.False(t, *start.data.Network.Ingress.ExposeLocalhostPorts)
	})

	t.Run("an unknown template is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, _ := f.creatable(t)

		_, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: "missing-" + uuid.NewString()})
		apiErr, ok := errors.AsType[*api.APIError](err)
		require.True(t, ok, "%T: %v", err, err)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		require.ErrorIs(t, apiErr.Err, sandboxes.ErrTemplateRefused)
		assert.Zero(t, start.calls)
	})
}

func (f killFixture) startable(t *testing.T) (string, *sandbox.AccessTokenGenerator) {
	t.Helper()

	_, templateID, ref := f.creatable(t)
	require.NoError(t, f.db.SqlcClient.TestsRawSQL(t.Context(), "UPDATE public.env_builds SET total_disk_size_mb = 1024 WHERE env_id = $1", templateID))
	f.api.createBackendOverride = nil
	f.api.orchestrator = orchestrator.NewTestOrchestratorWithNode(f.store, f.api.featureFlags, f.api.accessTokenGenerator)

	return ref, f.api.accessTokenGenerator
}

func TestSandboxesCreateKey(t *testing.T) {
	t.Parallel()

	t.Run("a retry with the key and request answers the recorded sandbox and starts nothing", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		ref, _ := f.startable(t)
		service := NewSandboxesService(f.api)
		req := sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref, Timeout: 2 * time.Minute, AllowPublicTraffic: new(false)}

		first, err := service.Create(t.Context(), f.teamID, req)
		require.NoError(t, err)
		retry, err := service.Create(t.Context(), f.teamID, req)
		require.NoError(t, err)

		assert.True(t, strings.HasPrefix(first.SandboxID, InstanceIDPrefix))
		assert.NotEmpty(t, first.EnvdAccessToken)
		assert.NotEmpty(t, first.TrafficAccessToken)
		assert.Equal(t, sandboxes.StateRunning, first.State)
		assert.True(t, first.EndTime.Equal(retry.EndTime), "%s != %s", first.EndTime, retry.EndTime)
		assert.True(t, first.StartTime.Equal(retry.StartTime), "%s != %s", first.StartTime, retry.StartTime)
		first.EndTime, retry.EndTime = time.Time{}, time.Time{}
		first.StartTime, retry.StartTime = time.Time{}, time.Time{}
		assert.Equal(t, first, retry)
		assert.Equal(t, int32(1), f.storage.adds.Load())
	})

	t.Run("a retry with the key and request matches after the project's defaults change", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		ref, _ := f.startable(t)
		service := NewSandboxesService(f.api)
		req := sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref}

		first, err := service.Create(t.Context(), f.teamID, req)
		require.NoError(t, err)
		require.NoError(t, f.db.SqlcClient.TestsRawSQL(t.Context(), "INSERT INTO projection.project_settings (project_id, revision, sandbox_default_expose_localhost_ports) VALUES ($1, 1, false)", f.teamID))
		require.NoError(t, f.api.authService.InvalidateTeamCache(t.Context(), f.teamID))
		team, err := f.api.authService.GetTeamByIDIncludingBanned(t.Context(), f.teamID)
		require.NoError(t, err)
		require.NotNil(t, team.ProjectSettings.SandboxSettings.DefaultExposeLocalhostPorts, "the retry must see the new default")

		retry, err := service.Create(t.Context(), f.teamID, req)
		require.NoError(t, err)
		assert.Equal(t, first.SandboxID, retry.SandboxID)
		assert.Equal(t, int32(1), f.storage.adds.Load())
	})

	t.Run("parallel creates with one key start one sandbox", func(t *testing.T) {
		t.Parallel()

		const creates = 8
		f := newKillFixture(t)
		ref, _ := f.startable(t)
		service := NewSandboxesService(f.api)

		results := make([]sandboxes.Sandbox, creates)
		errs := make([]error, creates)
		var group errgroup.Group
		for i := range creates {
			group.Go(func() error {
				results[i], errs[i] = service.Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref})

				return nil
			})
		}
		require.NoError(t, group.Wait())

		sandboxID := ""
		for i, err := range errs {
			if err != nil {
				requireIdempotencyError(t, err, http.StatusConflict, "idempotency_in_progress")

				continue
			}
			if sandboxID == "" {
				sandboxID = results[i].SandboxID
			}
			assert.Equal(t, sandboxID, results[i].SandboxID)
		}
		assert.NotEmpty(t, sandboxID)
		assert.Equal(t, int32(1), f.storage.adds.Load())
	})

	t.Run("the key with a different request is a mismatch", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		ref, _ := f.startable(t)
		service := NewSandboxesService(f.api)

		_, err := service.Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref})
		require.NoError(t, err)
		_, err = service.Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref, Timeout: time.Minute})
		requireIdempotencyError(t, err, http.StatusConflict, "idempotency_request_mismatch")
		assert.Equal(t, int32(1), f.storage.adds.Load())
	})

	t.Run("a retryable failure runs again", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)
		start.err = &api.APIError{Code: http.StatusServiceUnavailable, ClientMsg: "busy", Err: errors.New("busy"), Retryable: apierrors.CanRetry}
		service := NewSandboxesService(f.api)
		req := sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref}

		_, err := service.Create(t.Context(), f.teamID, req)
		requireAPIError(t, err, http.StatusServiceUnavailable, "busy")
		start.err = nil
		_, err = service.Create(t.Context(), f.teamID, req)
		require.NoError(t, err)
		assert.Equal(t, 2, start.calls)
	})

	t.Run("a create after the record expires starts a new sandbox", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		ref, _ := f.startable(t)
		service := NewSandboxesService(f.api)
		req := sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref}

		first, err := service.Create(t.Context(), f.teamID, req)
		require.NoError(t, err)
		deleted, err := f.api.redisClient.Del(t.Context(), idempotency.RecordKey(f.teamID.String(), "start-1")).Result()
		require.NoError(t, err)
		require.Equal(t, int64(1), deleted)

		second, err := service.Create(t.Context(), f.teamID, req)
		require.NoError(t, err)
		assert.NotEqual(t, first.SandboxID, second.SandboxID)
		assert.Equal(t, int32(2), f.storage.adds.Load())
	})

	t.Run("a retry of a template refusal answers the refusal", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, _ := f.creatable(t)
		service := NewSandboxesService(f.api)
		req := sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: "missing-" + uuid.NewString()}

		_, firstErr := service.Create(t.Context(), f.teamID, req)
		_, retryErr := service.Create(t.Context(), f.teamID, req)

		for _, err := range []error{firstErr, retryErr} {
			apiErr, ok := errors.AsType[*api.APIError](err)
			require.True(t, ok, "%T: %v", err, err)
			assert.Equal(t, http.StatusNotFound, apiErr.Code)
			require.ErrorIs(t, apiErr.Err, sandboxes.ErrTemplateRefused)
		}
		first, _ := errors.AsType[*api.APIError](firstErr)
		retry, _ := errors.AsType[*api.APIError](retryErr)
		assert.Equal(t, first.ClientMsg, retry.ClientMsg)
		assert.Equal(t, first.ErrorCode, retry.ErrorCode)
		assert.Equal(t, first.Retryable, retry.Retryable)
		assert.Zero(t, start.calls)
	})

	t.Run("an empty key starts a sandbox per create", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		ref, _ := f.startable(t)
		service := NewSandboxesService(f.api)

		first, err := service.Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref})
		require.NoError(t, err)
		second, err := service.Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref})
		require.NoError(t, err)
		assert.NotEqual(t, first.SandboxID, second.SandboxID)
		assert.Equal(t, int32(2), f.storage.adds.Load())
	})

	t.Run("a key the REST header refuses is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)

		for _, key := range []string{"Start-1", "start_1", "start/1", strings.Repeat("k", 256)} {
			_, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{Key: key, TemplateID: ref})
			apiErr, ok := errors.AsType[*api.APIError](err)
			require.True(t, ok, "%T: %v", err, err)
			assert.Equal(t, http.StatusBadRequest, apiErr.Code, key)
		}
		assert.Zero(t, start.calls)
	})

	t.Run("a keyed create is refused when idempotency is misconfigured", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)
		source := ldtestdata.DataSource()
		source.Update(source.Flag(featureflags.APIIdempotencyTTLSeconds.Key()).ValueForAll(ldvalue.Int(0)))
		flags, err := featureflags.NewClientWithDatasource(source)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
		f.api.featureFlags = flags

		_, err = NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: ref})
		requireAPIError(t, err, http.StatusServiceUnavailable, "Request result is unavailable; retry with the same Idempotency-Key")
		apiErr, _ := errors.AsType[*api.APIError](err)
		assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)
		assert.Zero(t, start.calls)
	})
}

func requireIdempotencyError(t *testing.T, err error, code int, errorCode string) {
	t.Helper()

	apiErr, ok := errors.AsType[*api.APIError](err)
	require.True(t, ok, "%T: %v", err, err)
	assert.Equal(t, code, apiErr.Code)
	assert.Equal(t, errorCode, apiErr.ErrorCode)
}

func TestSandboxesCreateNetwork(t *testing.T) {
	t.Parallel()

	t.Run("public traffic disallowed answers the sandbox's traffic token", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		ref, tokens := f.startable(t)

		sbx, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref, AllowPublicTraffic: new(false)})
		require.NoError(t, err)
		want, err := tokens.GenerateTrafficAccessToken(sbx.SandboxID)
		require.NoError(t, err)
		assert.Equal(t, want, sbx.TrafficAccessToken)
	})

	t.Run("public traffic allowed answers no traffic token", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		ref, _ := f.startable(t)

		sbx, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref, AllowPublicTraffic: new(true)})
		require.NoError(t, err)
		assert.Empty(t, sbx.TrafficAccessToken)
	})

	t.Run("the network options reach the start", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)

		_, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref, AllowInternetAccess: new(false), AllowPublicTraffic: new(false)})
		require.NoError(t, err)
		assert.Equal(t, new(false), start.data.AllowInternetAccess)
		require.NotNil(t, start.data.Network)
		assert.Equal(t, new(false), start.data.Network.Ingress.AllowPublicAccess)
	})

	t.Run("unset network options are the REST default", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)

		_, err := NewSandboxesService(f.api).Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: ref})
		require.NoError(t, err)
		assert.Nil(t, start.data.AllowInternetAccess)
		assert.Nil(t, start.data.Network)
	})
}

func TestSandboxesCheckTemplate(t *testing.T) {
	t.Parallel()

	t.Run("a template resolves and nothing starts", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, templateID, ref := f.creatable(t)

		tmpl, err := NewSandboxesService(f.api).CheckTemplate(t.Context(), f.teamID, ref)
		require.NoError(t, err)
		assert.Equal(t, sandboxes.Template{ID: templateID, EnvdVersion: "0.5.0"}, tmpl)
		assert.Zero(t, start.calls)
	})

	t.Run("an unknown template is refused as not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, _ := f.creatable(t)

		_, err := NewSandboxesService(f.api).CheckTemplate(t.Context(), f.teamID, "missing-"+uuid.NewString())
		apiErr, ok := errors.AsType[*api.APIError](err)
		require.True(t, ok, "%T: %v", err, err)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		require.ErrorIs(t, apiErr.Err, sandboxes.ErrTemplateRefused)
		assert.Zero(t, start.calls)
	})

	t.Run("an unknown team is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		start, _, ref := f.creatable(t)

		_, err := NewSandboxesService(f.api).CheckTemplate(t.Context(), uuid.New(), ref)
		requireAPIError(t, err, http.StatusNotFound, "Team not found")
		assert.Zero(t, start.calls)
	})
}

func TestCheckTemplate_InheritedSizeAsCreate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		build     string
		errorCode string
	}{
		{
			name:      "an inherited memory above the team limit",
			build:     "UPDATE public.env_builds SET ram_mb = 1024, max_ram_mb = 4096, start_memory_mb = 3072, envd_version = '0.11.0' WHERE env_id IN (SELECT id FROM public.envs WHERE team_id = $1)",
			errorCode: "sandbox_memory_team_limit",
		},
		{
			name:      "an inherited cpuCount above the template's maximum",
			build:     "UPDATE public.env_builds SET vcpu = 4, max_vcpu = 2 WHERE env_id IN (SELECT id FROM public.envs WHERE team_id = $1)",
			errorCode: "sandbox_cpu_count_out_of_range",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			ref, _ := f.startable(t)
			require.NoError(t, f.db.SqlcClient.TestsRawSQL(t.Context(), tt.build, f.teamID))
			team := *f.team
			limits := *team.Limits
			limits.MaxRamMb = 2048
			team.Limits = &limits

			_, _, checkErr := f.api.checkTemplate(t.Context(), &team, ref)
			_, createErr := f.api.createSandbox(t.Context(), &team, createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: ref}})
			require.NotNil(t, checkErr)
			require.NotNil(t, createErr)
			assert.Equal(t, tt.errorCode, checkErr.ErrorCode, checkErr.ClientMsg)
			assert.Equal(t, createErr.Code, checkErr.Code)
			assert.Equal(t, createErr.ClientMsg, checkErr.ClientMsg)
			assert.Equal(t, createErr.ErrorCode, checkErr.ErrorCode)
			require.ErrorIs(t, checkErr.Err, sandboxes.ErrTemplateRefused)
			require.ErrorIs(t, createErr.Err, sandboxes.ErrTemplateRefused)
			assert.Zero(t, f.storage.adds.Load())
		})
	}
}

func TestMapRecordToSandbox(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	traffic, envd, domain, alias := "traffic", "envd", "example.test", "base"
	sbx := sandbox.Sandbox{
		SandboxID: "isandbox", ClientID: consts.ClientID, BaseTemplateID: "tmpl", Alias: &alias, EnvdVersion: "0.5.0",
		EnvdAccessToken: &envd, TrafficAccessToken: &traffic, Domain: &domain,
		StartTime: start, EndTime: start.Add(time.Hour), VCpu: 2, RamMB: 512, TotalDiskSizeMB: 1024,
		Metadata: map[string]string{"owner": "test"}, AutoPause: true,
	}

	got := mapRecordToSandbox(sbx, &domain, sandboxes.StateRunning)
	assert.Equal(t, "isandbox", got.SandboxID)
	assert.Equal(t, "tmpl", got.TemplateID)
	assert.Equal(t, "envd", got.EnvdAccessToken)
	assert.Equal(t, "traffic", got.TrafficAccessToken)
	assert.Equal(t, "example.test", got.Domain)
	assert.Equal(t, "base", got.Alias)
	assert.Equal(t, sandboxes.StateRunning, got.State)
	assert.True(t, start.Add(time.Hour).Equal(got.EndTime))
	assert.Equal(t, map[string]string{"owner": "test"}, got.Metadata)
	assert.True(t, got.HasAlias)
	assert.Equal(t, consts.ClientID, got.ClientID)
	assert.True(t, start.Equal(got.StartTime))
	assert.Equal(t, int32(1024), got.DiskSizeMB)
	assert.Nil(t, got.Pause)
	require.NotNil(t, got.Lifecycle)
	assert.Equal(t, sandboxes.OnTimeoutPause, got.Lifecycle.OnTimeout)

	assert.NotNil(t, got.VolumeMounts)

	// A pausing sandbox answers as paused, with the time it would have timed
	// out as its pause's end.
	pausing := mapRecordToSandbox(sbx, nil, sandboxes.StatePaused)
	assert.Equal(t, sandboxes.StatePaused, pausing.State)
	assert.True(t, pausing.EndTime.IsZero())
	require.NotNil(t, pausing.Pause)
	assert.True(t, start.Add(time.Hour).Equal(pausing.Pause.EndTime))
	assert.Empty(t, pausing.Pause.Mode)
	assert.Empty(t, pausing.Domain)
}

func deleteSandbox(t *testing.T, f killFixture, sandboxID string) *httptest.ResponseRecorder {
	t.Helper()

	r := gin.New()
	r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, f.team) }, middleware.EnforceBlockedTeam())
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

	for name, tc := range map[string]struct {
		update string
		msg    string
	}{
		"banned":  {"UPDATE public.teams SET is_banned = true WHERE id = $1", "team is banned"},
		"blocked": {"UPDATE public.teams SET is_blocked = true, blocked_reason = 'unpaid' WHERE id = $1", "team is blocked: unpaid"},
	} {
		t.Run("a "+name+" team is refused to start, extend, connect, pause or update a sandbox as REST refuses it", func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			starts := f.resumable(t)
			var pauseOpts sandbox.RemoveOpts
			f.api.pauseBackendOverride = pauseBackendStub{opts: &pauseOpts}
			running := "i" + id.Generate()
			f.run(t, running)
			before, err := f.store.Get(t.Context(), f.teamID, running)
			require.NoError(t, err)
			paused := f.pausedWithExpiry(t, time.Hour)
			require.NoError(t, f.db.AuthDB.TestsRawSQL(t.Context(), tc.update, f.teamID))
			service := NewSandboxesService(f.api)

			for _, call := range []struct {
				method      string
				route, path string
				call        func() error
			}{
				{http.MethodPost, "/sandboxes", "/sandboxes", func() error {
					_, err := service.Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{TemplateID: f.base})

					return err
				}},
				{http.MethodPost, "/sandboxes", "/sandboxes", func() error {
					_, err := service.Create(t.Context(), f.teamID, sandboxes.CreateSandboxRequest{Key: "start-1", TemplateID: f.base})

					return err
				}},
				{http.MethodPost, "/sandboxes", "/sandboxes", func() error {
					_, err := service.CheckTemplate(t.Context(), f.teamID, f.base)

					return err
				}},
				{http.MethodPost, "/sandboxes/:sandboxID/resume", "/sandboxes/" + paused + "/resume", func() error {
					_, err := service.Resume(t.Context(), f.teamID, paused, 0)

					return err
				}},
				{http.MethodPost, "/sandboxes/:sandboxID/timeout", "/sandboxes/" + running + "/timeout", func() error {
					_, err := service.SetTimeout(t.Context(), f.teamID, running, 2*time.Hour)

					return err
				}},
				{http.MethodPost, "/sandboxes/:sandboxID/pause", "/sandboxes/" + running + "/pause", func() error {
					return service.Pause(t.Context(), f.teamID, running, sandboxes.PauseRequest{})
				}},
				{http.MethodPost, "/sandboxes/:sandboxID/refreshes", "/sandboxes/" + running + "/refreshes", func() error {
					_, err := service.Refresh(t.Context(), f.teamID, running, new(time.Hour))

					return err
				}},
				{http.MethodPost, "/sandboxes/:sandboxID/fork", "/sandboxes/" + running + "/fork", func() error {
					_, err := service.Fork(t.Context(), f.teamID, running, sandboxes.ForkRequest{Key: "fork-1"})

					return err
				}},
				{http.MethodPut, "/sandboxes/:sandboxID/network", "/sandboxes/" + running + "/network", func() error {
					return service.UpdateNetwork(t.Context(), f.teamID, running, sandboxes.NetworkUpdate{})
				}},
				{http.MethodPut, "/sandboxes/:sandboxID/paused-retention", "/sandboxes/" + paused + "/paused-retention", func() error {
					return service.SetPausedRetention(t.Context(), f.teamID, paused, nil)
				}},
				{http.MethodPost, "/v2/sandboxes/:sandboxID/connect", "/v2/sandboxes/" + paused + "/connect", func() error {
					_, _, err := service.Connect(t.Context(), f.teamID, paused, sandboxes.ConnectRequest{})

					return err
				}},
				{http.MethodPost, "/v2/sandboxes/:sandboxID/connect", "/v2/sandboxes/" + running + "/connect", func() error {
					_, _, err := service.Connect(t.Context(), f.teamID, running, sandboxes.ConnectRequest{})

					return err
				}},
			} {
				recorder := restTeamRequest(t, f, call.method, call.route, call.path)
				require.Equal(t, http.StatusForbidden, recorder.Code, call.route)
				err := call.call()
				requireAPIError(t, err, recorder.Code, errorMessage(t, recorder))
				requireAPIError(t, err, http.StatusForbidden, tc.msg)
				apiErr, _ := errors.AsType[*api.APIError](err)
				require.ErrorIs(t, apiErr.Err, sandboxes.ErrTeamBlocked, call.route)
			}
			assert.Zero(t, starts.calls)
			assert.Zero(t, f.api.redisClient.Exists(t.Context(), idempotency.RecordKey(f.teamID.String(), "start-1")).Val())
			assert.Zero(t, f.api.redisClient.Exists(t.Context(), idempotency.RecordKey(f.teamID.String(), "fork-1")).Val())
			assert.Zero(t, pauseOpts)
			assert.True(t, f.snapshotExpiry(t, paused).Valid)
			after, err := f.store.Get(t.Context(), f.teamID, running)
			require.NoError(t, err)
			assert.Equal(t, sandbox.StateRunning, after.State)
			assert.True(t, after.EndTime.Equal(before.EndTime))
		})

		t.Run("a "+name+" team is served to kill and read a sandbox and its metrics", func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			running, _ := f.runWith(t, nil, nil)
			paused := f.pausedWithExpiry(t, time.Hour)
			require.NoError(t, f.db.AuthDB.TestsRawSQL(t.Context(), tc.update, f.teamID))
			service := NewSandboxesService(f.api)

			assert.Equal(t, http.StatusNoContent, restTeamRequest(t, f, http.MethodGet, "/sandboxes/:sandboxID", "/sandboxes/"+running).Code)
			sbx, err := service.Get(t.Context(), f.teamID, running)
			require.NoError(t, err)
			assert.Equal(t, running, sbx.SandboxID)

			f.withMetrics(t)
			assert.Equal(t, http.StatusNoContent, restTeamRequest(t, f, http.MethodGet, "/sandboxes/metrics", "/sandboxes/metrics").Code)
			_, err = service.ListMetrics(t.Context(), f.teamID, []string{running})
			require.NoError(t, err)
			assert.Equal(t, http.StatusNoContent, restTeamRequest(t, f, http.MethodGet, "/sandboxes/:sandboxID/metrics", "/sandboxes/"+running+"/metrics").Code)
			_, err = service.GetMetrics(t.Context(), f.teamID, running, nil, nil)
			require.NoError(t, err)

			assert.Equal(t, http.StatusNoContent, restTeamRequest(t, f, http.MethodDelete, "/sandboxes/:sandboxID", "/sandboxes/"+paused).Code)
			require.NoError(t, service.Kill(t.Context(), f.teamID, paused))
			assert.True(t, f.resumeBlocked(t, paused))
		})
	}
}

func restTeamRequest(t *testing.T, f killFixture, method, route, path string) *httptest.ResponseRecorder {
	t.Helper()

	team, err := f.api.authService.GetTeamByIDIncludingBanned(t.Context(), f.teamID)
	require.NoError(t, err)
	r := gin.New()
	r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, team) }, middleware.EnforceBannedTeam(), middleware.EnforceBlockedTeam())
	r.Handle(method, route, func(c *gin.Context) { c.Status(http.StatusNoContent) })
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), method, path, nil))

	return recorder
}
