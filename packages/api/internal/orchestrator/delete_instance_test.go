package orchestrator

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// pauseStubClient answers every Pause with a fixed error (nil = success).
type pauseStubClient struct {
	orchestrator.SandboxServiceClient

	err error
	// deleteErr is the answer to every Delete (nil = success).
	deleteErr error
	// gate, when set, holds the answer until closed.
	gate <-chan struct{}
	// onPause, when set, runs before the answer — a test's chance to change
	// the record underneath the restore.
	onPause func()

	mu      sync.Mutex
	deletes int
}

func (c *pauseStubClient) Delete(context.Context, *orchestrator.SandboxDeleteRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deletes++
	if c.deleteErr != nil {
		return nil, c.deleteErr
	}

	return &emptypb.Empty{}, nil
}

func (c *pauseStubClient) deleteCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.deletes
}

func (c *pauseStubClient) Pause(_ context.Context, _ *orchestrator.SandboxPauseRequest, _ ...grpc.CallOption) (*orchestrator.SandboxPauseResponse, error) {
	if c.gate != nil {
		<-c.gate
	}
	if c.onPause != nil {
		c.onPause()
	}
	if c.err != nil {
		return nil, c.err
	}

	return &orchestrator.SandboxPauseResponse{}, nil
}

// recordingCollector counts InstanceStopped emissions — the stopped-analytics
// channel the restore must not fire.
type recordingCollector struct {
	analyticscollector.AnalyticsCollectorClient

	mu      sync.Mutex
	stopped int
	last    *analyticscollector.InstanceStoppedEvent
}

func (r *recordingCollector) InstanceStopped(_ context.Context, event *analyticscollector.InstanceStoppedEvent, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped++
	r.last = event

	return &emptypb.Empty{}, nil
}

func (r *recordingCollector) stoppedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.stopped
}

func (r *recordingCollector) lastStopped() *analyticscollector.InstanceStoppedEvent {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.last
}

type refusalFixture struct {
	o        *Orchestrator
	client   redis.UniversalClient
	recorder *recordingCollector
	sbx      sandbox.Sandbox
	reader   *sdkmetric.ManualReader
}

// restoreOutcomes returns the pause-refusal-restore counter by (outcome, caller).
func (f refusalFixture) restoreOutcomes(t *testing.T) map[string]int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, f.reader.Collect(t.Context(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != string(telemetry.ApiOrchestratorPauseRefusalRestore) {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				var outcome, caller string
				for _, kv := range dp.Attributes.ToSlice() {
					switch string(kv.Key) {
					case "outcome":
						outcome = kv.Value.Emit()
					case "caller":
						caller = kv.Value.Emit()
					}
				}
				out[outcome+"/"+caller] += dp.Value
			}
		}
	}

	return out
}

func refusedPauseErr() error {
	return status.Error(codes.ResourceExhausted, "node is busy persisting sandbox, please retry")
}

type transitionReadContextKey struct{}

// transitionReadHook closes ready once a command whose context carries
// transitionReadContextKey reads a transition marker that exists. From then
// on the reader holds the transition's ID, and the wait it starts sees the
// transition's result however soon the transition finishes.
type transitionReadHook struct {
	ready chan struct{}
	once  sync.Once
}

func (h *transitionReadHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *transitionReadHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *transitionReadHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && ctx.Value(transitionReadContextKey{}) == true && cmd.Name() == "get" && isTransitionMarker(fmt.Sprint(cmd.Args()[1])) {
			h.once.Do(func() { close(h.ready) })
		}

		return err
	}
}

// isTransitionMarker matches the transition marker key, which ends in
// :transition; a result key carries the transition ID after it.
func isTransitionMarker(key string) bool {
	return strings.HasSuffix(key, ":transition")
}

func newRefusalFixture(t *testing.T, restoreFlag bool, clusterID uuid.UUID, pauseErr error, hooks ...redis.Hook) refusalFixture {
	t.Helper()

	return newRefusalFixtureOn(t, redis_utils.SetupInstance(t), restoreFlag, clusterID, pauseErr, hooks...)
}

func newRefusalFixtureOn(t *testing.T, redisClient redis.UniversalClient, restoreFlag bool, clusterID uuid.UUID, pauseErr error, hooks ...redis.Hook) refusalFixture {
	t.Helper()

	db := testutils.SetupDatabase(t)
	for _, hook := range hooks {
		redisClient.AddHook(hook)
	}

	storage, err := sandboxredis.NewStorage(redisClient, noop.NewMeterProvider())
	require.NoError(t, err)
	go storage.Start(t.Context())
	t.Cleanup(func() { storage.Close(context.WithoutCancel(t.Context())) })

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.PauseRefusalRestoreFlag.Key()).VariationForAll(restoreFlag))
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	posthog, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)

	sem, err := utils.NewAdjustableSemaphore(1)
	require.NoError(t, err)

	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
	sourceBuildID := testutils.CreateTestBuild(t, t.Context(), db, baseTemplateID, types.BuildStatusGroupReady)

	// A release that reads memory:false: a checkpoint checks its node.
	node := nodemanager.NewTestNode("node-1", api.NodeStatusReady, 0, 8, nodemanager.WithOrchestratorVersion(placement.Require(placement.FilesystemOnlyCheckpoint).MinVersion()))
	node.ClusterID = clusterID
	node.SetSandboxClient(&pauseStubClient{err: pauseErr})

	recorder := &recordingCollector{}
	reader := sdkmetric.NewManualReader()
	restoreCounter, err := telemetry.GetCounter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator"), telemetry.ApiOrchestratorPauseRefusalRestore)
	require.NoError(t, err)

	o := &Orchestrator{
		pauseRefusalRestoreCounter: restoreCounter,
		sqlcDB:                     db.SqlcClient,
		snapshotUpsertSem:          sem,
		sandboxStore: sandbox.NewStore(
			storage,
			redisreservations.NewReservationStorage(redisClient, storage.Notifier()),
			sandbox.Callbacks{
				AsyncNewlyCreatedSandbox: func(context.Context, sandbox.Sandbox, sandbox.CreationMetadata) {},
			},
		),
		featureFlagsClient: ff,
		posthogClient:      posthog,
		analytics:          analyticscollector.NewAnalyticsWithClient(recorder),
		snapshotCache:      snapshotcache.NewSnapshotCache(db.SqlcClient, redisClient),
		nodes:              smap.New[*nodemanager.Node](),
	}
	o.nodes.Insert(o.scopedNodeID(clusterID, node.ID), node)

	sbx := sandbox.Sandbox{
		SandboxID:         "sbx-" + uuid.NewString()[:8],
		TemplateID:        baseTemplateID,
		ExecutionID:       uuid.NewString(),
		TeamID:            teamID,
		BuildID:           sourceBuildID,
		BaseTemplateID:    baseTemplateID,
		MaxInstanceLength: time.Hour,
		StartTime:         time.Now(),
		EndTime:           time.Now().Add(time.Hour),
		VCpu:              2,
		RamMB:             512,
		NodeID:            node.ID,
		ClusterID:         clusterID,
		State:             sandbox.StateRunning,
	}
	require.NoError(t, o.sandboxStore.Add(t.Context(), sbx, nil))

	return refusalFixture{o: o, client: redisClient, recorder: recorder, sbx: sbx, reader: reader}
}

func (f refusalFixture) removePause(t *testing.T) error {
	t.Helper()

	return f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
}

// A retryable refusal with the restore flag on leaves the sandbox in service
// on a local-cluster node: record intact (Running, pre-pause expiry, not
// expired) and no stopped-analytics emission.
func TestRemoveSandbox_RefusalRestoresLocalNode(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, true, consts.LocalClusterID, refusedPauseErr())

	err := f.removePause(t)
	require.ErrorIs(t, err, PauseQueueExhaustedError{})

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err, "the record must survive a restored refusal")
	assert.Equal(t, sandbox.StateRunning, stored.State)
	assert.WithinDuration(t, f.sbx.EndTime, stored.EndTime, time.Second, "the restore must reinstate the expiry StartRemoving clamped")
	assert.WithinDuration(t, time.Now().Add(refusalRetryAfter), stored.RefusedUntil, time.Second, "the record carries the eviction retry window")

	expired, err := f.o.sandboxStore.ExpiredItems(t.Context())
	require.NoError(t, err)
	for _, e := range expired {
		assert.NotEqual(t, f.sbx.SandboxID, e.SandboxID, "a restored sandbox must not read as expired")
	}

	time.Sleep(300 * time.Millisecond)
	assert.Zero(t, f.recorder.stoppedCount(), "a restored sandbox must not emit stopped analytics")
	assert.Equal(t, map[string]int64{"restored/request": 1}, f.restoreOutcomes(t))

	// A retried pause later still transitions: the record is Running again.
	_, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
	require.NoError(t, err, "a retried pause must be admissible after the restore")
	finish(t.Context(), nil)
}

// The evictor is the dominant caller, and the label the rollout is read
// through: an eviction's restore is counted as one.
func TestRemoveSandbox_RefusalRestoreCountsTheEvictionCaller(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, true, consts.LocalClusterID, refusedPauseErr())
	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
		s.EndTime = time.Now().Add(-time.Minute)

		return s, nil
	})
	require.NoError(t, err)

	err = f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: true, ExpectExecutionID: f.sbx.ExecutionID})
	require.ErrorIs(t, err, PauseQueueExhaustedError{})

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandbox.StateRunning, stored.State)
	assert.WithinDuration(t, time.Now(), stored.RefusedSince, time.Second, "the first refusal is stamped for the retry budget")
	assert.Equal(t, map[string]int64{"restored/eviction": 1}, f.restoreOutcomes(t))
}

// A refused-and-restored pause tells its concurrent waiters so: a plain
// waiter gets ErrTransitionRestored (the resume endpoint turns that into
// "already running", connect re-reads), a joining pause gets the same 503.
func TestRemoveSandbox_RefusalInformsWaiters(t *testing.T) {
	t.Parallel()

	ready := make(chan struct{})
	f := newRefusalFixture(t, true, consts.LocalClusterID, refusedPauseErr(), &transitionReadHook{ready: ready})
	ctx := t.Context()
	waitCtx := context.WithValue(ctx, transitionReadContextKey{}, true)

	waiter := make(chan error, 1)
	go func() {
		for {
			sbx, err := f.o.sandboxStore.Get(ctx, f.sbx.TeamID, f.sbx.SandboxID)
			if err == nil && sbx.State == sandbox.StatePausing {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		waiter <- f.o.sandboxStore.WaitForStateChange(waitCtx, f.sbx.TeamID, f.sbx.SandboxID)
	}()

	// Hold the node's answer until the waiter has read the transition marker:
	// a wait that starts after the pause finished finds no transition to join.
	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)
	node.SetSandboxClient(&pauseStubClient{err: refusedPauseErr(), gate: ready})

	err := f.removePause(t)
	require.ErrorIs(t, err, PauseQueueExhaustedError{})

	select {
	case werr := <-waiter:
		require.ErrorIs(t, werr, sandbox.ErrTransitionRestored)
	case <-time.After(5 * time.Second):
		require.Fail(t, "waiter did not wake")
	}

	// A pause that joins after the restore is admitted afresh — the record is Running.
	_, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
	require.NoError(t, err)
	finish(t.Context(), nil)
}

// If the record cannot be restored after a refusal, the sandbox is killed on
// the node right away: the node refused before it stopped the sandbox, so
// its route is still live and would otherwise outlive the record until the
// orphan reconciler.
func TestRemoveSandbox_FailedRestoreKillsTheRefusedSandbox(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, true, consts.LocalClusterID, refusedPauseErr())
	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)
	stub := &pauseStubClient{err: refusedPauseErr()}
	stub.onPause = func() {
		// Move the record off Pausing underneath the pause so RestoreRunning refuses.
		_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
			s.State = sandbox.StateKilling

			return s, nil
		})
		require.NoError(t, err)
	}
	node.SetSandboxClient(stub)

	err := f.removePause(t)
	require.ErrorIs(t, err, ErrSandboxOperationFailed)

	assert.Equal(t, 1, stub.deleteCount(), "the node is asked to kill the sandbox now, not by the reconciler later")
	_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)
	assert.Equal(t, map[string]int64{"restore_failed/request": 1}, f.restoreOutcomes(t))
}

// A request pause pinned to an execution a resume has since replaced leaves
// the new execution's record alone and reports the change, so the caller can
// check the new execution before pausing it.
func TestRemoveSandbox_PinnedPauseOfReplacedExecution(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, false, consts.LocalClusterID, nil)

	err := f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause, ExpectExecutionID: uuid.NewString()})
	require.ErrorIs(t, err, ErrExecutionChanged)

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, f.sbx.ExecutionID, stored.ExecutionID)
	assert.Equal(t, sandbox.StateRunning, stored.State)
}

// A refused pause whose record was removed and the ID reclaimed by a new
// incarnation while the RPC was in flight must leave that incarnation alone:
// its record is not rewritten with the stale one, not removed, and its VM is
// not killed on the node.
func TestRemoveSandbox_SupersededRefusalLeavesNewIncarnationAlone(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, true, consts.LocalClusterID, refusedPauseErr())
	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)

	resumed := f.sbx
	resumed.ExecutionID = uuid.NewString()
	resumed.MaxInstanceLength = 3 * time.Hour
	resumed.EndTime = time.Now().Add(2 * time.Hour)

	stub := &pauseStubClient{err: refusedPauseErr()}
	stub.onPause = func() {
		f.o.sandboxStore.Remove(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, f.sbx.ExecutionID)
		require.NoError(t, f.o.sandboxStore.Add(t.Context(), resumed, nil))
	}
	node.SetSandboxClient(stub)

	err := f.removePause(t)
	require.ErrorIs(t, err, ErrSandboxNotFound, "the caller's sandbox is gone, as when it was removed before the pause")
	require.ErrorIs(t, err, sandbox.ErrExecutionMismatch)
	require.NotErrorIs(t, err, PauseQueueExhaustedError{})

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err, "the incarnation that reclaimed the ID must survive")
	assert.Equal(t, resumed.ExecutionID, stored.ExecutionID)
	assert.Equal(t, sandbox.StateRunning, stored.State)
	assert.WithinDuration(t, resumed.EndTime, stored.EndTime, time.Second, "its expiry is its own, not the stale rollback's")
	assert.True(t, stored.RefusedUntil.IsZero(), "the refusal is the old incarnation's, not stamped on the new one")

	assert.Zero(t, stub.deleteCount(), "the node must not be asked to kill the sandbox that now owns the ID")
	time.Sleep(200 * time.Millisecond)
	assert.Zero(t, f.recorder.stoppedCount(), "no stopped event for a removal someone else already completed")
	assert.Equal(t, map[string]int64{"superseded/request": 1}, f.restoreOutcomes(t))
}

// Flag off: a refusal still ends today's way — record removed, stopped
// analytics emitted, today's generic error to the caller. No 503 may promise
// a retry the record cannot honor. The refused VM is still live on the node,
// so it is killed with the record.
func TestRemoveSandbox_RefusalFlagOffRemovesToday(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, false, consts.LocalClusterID, refusedPauseErr())
	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)
	stub := &pauseStubClient{err: refusedPauseErr()}
	node.SetSandboxClient(stub)

	err := f.removePause(t)
	require.ErrorIs(t, err, ErrSandboxOperationFailed)
	require.NotErrorIs(t, err, PauseQueueExhaustedError{})

	_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound, "flag off keeps today's removal")
	assert.Equal(t, 1, stub.deleteCount(), "the refused VM goes with its record, not with the reconciler later")

	require.Eventually(t, func() bool { return f.recorder.stoppedCount() == 1 },
		3*time.Second, 10*time.Millisecond, "flag off keeps today's stopped-analytics emission")
}

// checkpointInProgressPauseErr is the node refusing a pause while a
// checkpoint of the sandbox is in flight: the busy-node code with the
// CHECKPOINT_IN_PROGRESS detail.
func checkpointInProgressPauseErr(t *testing.T) error {
	t.Helper()

	refusal, err := status.New(codes.ResourceExhausted, "sandbox is being checkpointed, please retry").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS, HttpStatus: 503},
	)
	require.NoError(t, err)

	return refusal.Err()
}

// A pause refused for a checkpoint in flight restores the record with the
// restore flag off: the node has said the sandbox is alive and the refusal
// ends with the checkpoint, so neither the record nor the VM goes.
func TestRemoveSandbox_CheckpointInProgressRestoresWithFlagOff(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, false, consts.LocalClusterID, checkpointInProgressPauseErr(t))
	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)
	stub := &pauseStubClient{err: checkpointInProgressPauseErr(t)}
	node.SetSandboxClient(stub)

	err := f.removePause(t)
	require.ErrorIs(t, err, PauseRefusedCheckpointInProgressError{})
	require.ErrorIs(t, err, PauseQueueExhaustedError{})

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err, "the record must survive the refusal with the flag off")
	assert.Equal(t, sandbox.StateRunning, stored.State)
	assert.Zero(t, stub.deleteCount(), "the sandbox stays on its node through the checkpoint")
	assert.Equal(t, map[string]int64{"restored/request": 1}, f.restoreOutcomes(t))

	time.Sleep(300 * time.Millisecond)
	assert.Zero(t, f.recorder.stoppedCount(), "a restored sandbox must not emit stopped analytics")
}

// A node migrating the sandbox refuses its kill with the answer a pause gets.
// The record goes back to Running instead of being removed under a running
// VM, the node is not asked again, and the caller is told the sandbox is held.
func TestRemoveSandbox_KillRefusedForAMigrationKeepsTheRecord(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, false, consts.LocalClusterID, nil)
	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)
	stub := &pauseStubClient{deleteErr: checkpointInProgressPauseErr(t)}
	node.SetSandboxClient(stub)

	err := f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionKill, Reason: sandbox.KillReasonRequest})
	require.ErrorIs(t, err, ErrSandboxLifecycleHeld)

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err, "the record of the running VM stays")
	assert.Equal(t, sandbox.StateRunning, stored.State)
	assert.WithinDuration(t, f.sbx.EndTime, stored.EndTime, time.Second, "the restore reinstates the expiry the kill clamped")
	assert.Equal(t, 1, stub.deleteCount(), "the refused sandbox is not killed again")
	assert.Empty(t, f.restoreOutcomes(t), "a kill's restore is not counted as a pause's")

	time.Sleep(300 * time.Millisecond)
	assert.Zero(t, f.recorder.stoppedCount(), "no stop is reported for a sandbox still running")
}

// envdUnresponsivePauseErr is the node refusing a memory pause because the
// guest agent did not answer its probe: the busy-node code with the
// ENVD_UNRESPONSIVE detail.
func envdUnresponsivePauseErr(t *testing.T) error {
	t.Helper()

	refusal, err := status.New(codes.ResourceExhausted, "sandbox 'x' guest agent is not responding, please retry").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_ENVD_UNRESPONSIVE, HttpStatus: 503},
	)
	require.NoError(t, err)

	return refusal.Err()
}

// A pause refused for an unresponsive guest agent restores the record with
// the restore flag off: the node left the VM running and untouched, so
// neither the record nor the VM goes.
func TestRemoveSandbox_EnvdUnresponsiveRestoresWithFlagOff(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, false, consts.LocalClusterID, envdUnresponsivePauseErr(t))
	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)
	stub := &pauseStubClient{err: envdUnresponsivePauseErr(t)}
	node.SetSandboxClient(stub)

	err := f.removePause(t)
	require.ErrorIs(t, err, PauseRefusedEnvdUnresponsiveError{})
	require.ErrorIs(t, err, PauseQueueExhaustedError{})
	require.NotErrorIs(t, err, PauseRefusedCheckpointInProgressError{})

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err, "the record must survive the refusal with the flag off")
	assert.Equal(t, sandbox.StateRunning, stored.State)
	assert.Zero(t, stub.deleteCount(), "the sandbox stays on its node, running")
	assert.True(t, stored.RefusedSince.IsZero(), "a guest-agent refusal holds the sweep without opening an overstay episode")
	assert.WithinDuration(t, time.Now(), stored.EnvdRefusedSince, time.Second, "it opens the guest agent's own episode, which the evictor's grace is measured against")
	assert.WithinDuration(t, time.Now().Add(refusalRetryAfter), stored.RefusedUntil, time.Second, "the sweep is still held for the retry window")
	assert.Equal(t, map[string]int64{"restored/request": 1}, f.restoreOutcomes(t))

	time.Sleep(300 * time.Millisecond)
	assert.Zero(t, f.recorder.stoppedCount(), "a restored sandbox must not emit stopped analytics")
}

// A pause refused because the disk could not store every write keeps the
// sandbox with no flag configured, for a request and for the evictor alike: the
// node holds the only copy of the sandbox, so neither the record nor the VM goes.
func TestRemoveSandbox_DiskWritesLostRestoresWithDefaultFlags(t *testing.T) {
	t.Parallel()

	for caller, eviction := range map[string]bool{"request": false, "eviction": true} {
		t.Run(caller, func(t *testing.T) {
			t.Parallel()

			f := newRefusalFixture(t, false, consts.LocalClusterID, nil)
			defaults, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
			require.NoError(t, err)
			t.Cleanup(func() { _ = defaults.Close(context.WithoutCancel(t.Context())) })
			f.o.featureFlagsClient = defaults
			node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
			require.True(t, ok)
			stub := &pauseStubClient{err: diskWritesLostPauseErr()}
			node.SetSandboxClient(stub)

			opts := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
			endTime := f.sbx.EndTime
			if eviction {
				endTime = time.Now().Add(-time.Minute)
				_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
					s.EndTime = endTime

					return s, nil
				})
				require.NoError(t, err)
				opts.Eviction = true
				opts.ExpectExecutionID = f.sbx.ExecutionID
			}

			err = f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, opts)
			require.ErrorIs(t, err, PauseRefusedDiskWritesLostError{})
			require.NotErrorIs(t, err, PauseQueueExhaustedError{})

			stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
			require.NoError(t, err, "the record must survive the refusal")
			assert.Equal(t, sandbox.StateRunning, stored.State)
			assert.WithinDuration(t, endTime, stored.EndTime, time.Second, "the restore reinstates the expiry")
			assert.Zero(t, stub.deleteCount(), "no kill is sent to the node")
			assert.True(t, stored.RefusedSince.IsZero(), "the refusal opens no overstay episode")
			assert.WithinDuration(t, time.Now().Add(refusalRetryAfter), stored.RefusedUntil, time.Second, "the timeout kill of a sandbox without an auto-pause is held no longer than for a busy node")
			assert.Equal(t, map[string]int64{"restored/" + caller: 1}, f.restoreOutcomes(t))

			time.Sleep(300 * time.Millisecond)
			assert.Zero(t, f.recorder.stoppedCount(), "a restored sandbox must not emit stopped analytics")
		})
	}
}

// A successful pause removes and emits exactly as before, flag on or not.
func TestRemoveSandbox_SuccessRemovesAndEmits(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, true, consts.LocalClusterID, nil)

	require.NoError(t, f.removePause(t))

	_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)

	require.Eventually(t, func() bool { return f.recorder.stoppedCount() == 1 },
		3*time.Second, 10*time.Millisecond)
}

// A fatal (non-retryable) pause failure removes and emits exactly as before.
func TestRemoveSandbox_FatalFailureRemovesAndEmits(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, true, consts.LocalClusterID, status.Error(codes.Internal, "snapshot failed"))

	err := f.removePause(t)
	require.ErrorIs(t, err, ErrSandboxOperationFailed)

	_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)

	require.Eventually(t, func() bool { return f.recorder.stoppedCount() == 1 },
		3*time.Second, 10*time.Millisecond)
}

// The Pausing→Running edge exists for exactly one reason — the refusal
// restore — and Pausing gains no other exit.
func TestPausingTransitionsPinRestoreEdge(t *testing.T) {
	t.Parallel()

	assert.Equal(t,
		map[sandbox.State]bool{sandbox.StateKilling: true, sandbox.StateRunning: true},
		sandbox.AllowedTransitions[sandbox.StatePausing])
}

// Only an acknowledged delete frees the sandbox's CPU and memory in the API's
// view of the node. On NotFound the node's last report may already leave the
// sandbox out, so debiting it again would undercount the node until the next
// sync and let the scheduler overfill it.
func TestKillSandboxOnNode_ResourceAccounting(t *testing.T) {
	t.Parallel()

	const mib = uint64(1024 * 1024)

	sbx := sandbox.NodeSandbox{SandboxID: "sandbox-to-delete", VCpu: 2, RamMB: 512}
	cases := []struct {
		name       string
		deleteErr  error
		wantErr    bool
		wantCPU    uint32
		wantMemory uint64
	}{
		{
			name:       "acknowledged delete frees the sandbox",
			wantCPU:    2,
			wantMemory: 512 * mib,
		},
		{
			name:       "not found leaves allocations unchanged",
			deleteErr:  status.Error(codes.NotFound, "sandbox not found"),
			wantCPU:    4,
			wantMemory: 1024 * mib,
		},
		{
			name:       "other delete error leaves allocations unchanged",
			deleteErr:  status.Error(codes.Unavailable, "node unavailable"),
			wantErr:    true,
			wantCPU:    4,
			wantMemory: 1024 * mib,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			node := nodemanager.NewTestNode("node-1", api.NodeStatusReady, 0, 8)
			stub := &pauseStubClient{deleteErr: tt.deleteErr}
			node.SetSandboxClient(stub)
			node.UpdateMetricsFromServiceInfoResponse(&orchestratorinfo.ServiceInfoResponse{
				MetricCpuAllocated:         4,
				MetricCpuCount:             8,
				MetricMemoryAllocatedBytes: 1024 * mib,
				MetricMemoryTotalBytes:     2048 * mib,
			})

			err := (&Orchestrator{}).killSandboxOnNode(t.Context(), node, sbx, sandbox.KillReasonUnknown)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, 1, stub.deleteCount())
			metrics := node.Metrics()
			assert.Equal(t, tt.wantCPU, metrics.CpuAllocated)
			assert.Equal(t, tt.wantMemory, metrics.MemoryAllocatedBytes)
		})
	}
}
