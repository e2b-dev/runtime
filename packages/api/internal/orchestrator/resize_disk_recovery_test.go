package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
)

// growingNode is a node with one sandbox, whose disk it really resizes: every
// answer about the size comes from the disk, not from the caller's record.
type growingNode struct {
	orchestratorgrpc.SandboxServiceClient

	sbx sandbox.Sandbox

	mu     sync.Mutex
	diskMB int64
	// answer is returned after the disk was grown, as a lost reply is.
	answer error
	// refusal answers a resize, pause or checkpoint without doing it.
	refusal error
	// claimMB is reported in place of the disk's size.
	claimMB *int64
	// silent leaves the size out of List and DiskSize, as a node still growing the
	// disk does.
	silent bool
	// gone leaves the run out of List, as a node does while it captures or reboots
	// it, ended lists it as ended, and listErr fails List.
	gone, ended bool
	listErr     error
	paused      *orchestratorgrpc.SandboxPauseRequest
	// grown, when set, runs once the disk is grown and before the answer.
	grown func()
	// listed, when set, runs once, after a List read the size and before its
	// answer.
	listed func()
	// sized, when set, runs under mu after DiskSize read the size.
	sized        func()
	checkpointed func()
	calls        []string
}

func (n *growingNode) called(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls = append(n.calls, name)
}

func (n *growingNode) callsMade() []string {
	n.mu.Lock()
	defer n.mu.Unlock()

	return append([]string(nil), n.calls...)
}

func (n *growingNode) set(change func(*growingNode)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	change(n)
}

func (n *growingNode) size() *int64 {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.claimMB != nil {
		return n.claimMB
	}

	return new(n.diskMB)
}

func (n *growingNode) refused() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.refusal
}

func (n *growingNode) ResizeDisk(_ context.Context, req *orchestratorgrpc.SandboxResizeDiskRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxResizeDiskResponse, error) {
	n.called("resize")
	if req.GetExecutionId() != n.sbx.ExecutionID {
		return nil, status.Error(codes.NotFound, "sandbox not found")
	}
	if err := n.refused(); err != nil {
		return nil, err
	}
	n.mu.Lock()
	n.diskMB = max(n.diskMB, req.GetDiskSizeMb())
	answer, grown := n.answer, n.grown
	n.mu.Unlock()
	if grown != nil {
		grown()
	}
	if answer != nil {
		return nil, answer
	}

	return &orchestratorgrpc.SandboxResizeDiskResponse{DiskSizeMb: n.size()}, nil
}

func (n *growingNode) List(context.Context, *emptypb.Empty, ...grpc.CallOption) (*orchestratorgrpc.SandboxListResponse, error) {
	n.called("list")
	entry := &orchestratorgrpc.RunningSandbox{
		SandboxId: n.sbx.SandboxID, TeamId: n.sbx.TeamID.String(), ExecutionId: n.sbx.ExecutionID,
		StartTime: timestamppb.Now(), DiskSizeMb: n.size(),
	}
	n.mu.Lock()
	if n.silent {
		entry.DiskSizeMb = nil
	}
	entry.Ended = n.ended
	listed, gone, listErr := n.listed, n.gone, n.listErr
	n.listed = nil
	n.mu.Unlock()
	if listed != nil {
		listed()
	}
	if gone || listErr != nil {
		return &orchestratorgrpc.SandboxListResponse{}, listErr
	}

	return &orchestratorgrpc.SandboxListResponse{Sandboxes: []*orchestratorgrpc.RunningSandbox{entry}}, nil
}

func (n *growingNode) DiskSize(_ context.Context, req *orchestratorgrpc.SandboxDiskSizeRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxDiskSizeResponse, error) {
	n.called("size")
	if req.GetSandboxId() != n.sbx.SandboxID || req.GetExecutionId() != n.sbx.ExecutionID {
		return nil, status.Error(codes.NotFound, "sandbox not found")
	}
	size := n.size()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.silent {
		return &orchestratorgrpc.SandboxDiskSizeResponse{}, nil
	}
	if n.sized != nil {
		n.sized()
	}

	return &orchestratorgrpc.SandboxDiskSizeResponse{DiskSizeMb: size}, nil
}

func (n *growingNode) Update(context.Context, *orchestratorgrpc.SandboxUpdateRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	n.called("update")

	return &emptypb.Empty{}, nil
}

func (n *growingNode) Pause(_ context.Context, req *orchestratorgrpc.SandboxPauseRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxPauseResponse, error) {
	n.called("pause")
	n.set(func(n *growingNode) { n.paused = req })
	if err := n.refused(); err != nil {
		return nil, err
	}

	return &orchestratorgrpc.SandboxPauseResponse{DiskSizeMb: n.size()}, nil
}

func (n *growingNode) Checkpoint(context.Context, *orchestratorgrpc.SandboxCheckpointRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxCheckpointResponse, error) {
	n.called("checkpoint")
	if err := n.refused(); err != nil {
		return nil, err
	}
	if n.checkpointed != nil {
		n.checkpointed()
	}

	return &orchestratorgrpc.SandboxCheckpointResponse{DiskSizeMb: n.size()}, nil
}

func (n *growingNode) Delete(context.Context, *orchestratorgrpc.SandboxDeleteRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	n.called("delete")

	return &emptypb.Empty{}, nil
}

// diskRunFixture is a sandbox running with a 1024 MiB disk, in a real store and
// database, on a growingNode.
type diskRunFixture struct {
	refusalFixture

	node    *nodemanager.Node
	client  *growingNode
	stopped chan *analyticscollector.InstanceStoppedEvent
	limits  *types.TeamLimits
}

func newDiskRunFixture(t *testing.T) diskRunFixture {
	t.Helper()

	return newDiskRunFixtureOn(t, redis_utils.SetupInstance(t))
}

func newDiskRunFixtureOn(t *testing.T, redisClient redis.UniversalClient) diskRunFixture {
	t.Helper()

	return newDiskRunFixtureWith(t, redisClient, true)
}

func newDiskRunFixtureWith(t *testing.T, redisClient redis.UniversalClient, restoreFlag bool) diskRunFixture {
	t.Helper()

	f := newRefusalFixtureOn(t, redisClient, restoreFlag, consts.LocalClusterID, nil)
	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
		sbx.TotalDiskSizeMB, sbx.DiskContentMB = resizeOldMB, resizeOldMB

		return sbx, nil
	})
	require.NoError(t, err)

	client := &growingNode{sbx: f.sbx, diskMB: resizeOldMB}
	node := f.o.GetNode(f.sbx.ClusterID, f.sbx.NodeID)
	require.NotNil(t, node)
	node.SetSandboxClient(client)
	stopped := make(chan *analyticscollector.InstanceStoppedEvent, 4)
	f.o.analytics = analyticscollector.NewAnalyticsWithClient(stoppedEvents{events: stopped})

	return diskRunFixture{refusalFixture: f, node: node, client: client, stopped: stopped, limits: &types.TeamLimits{MaxFreeDiskSizeMb: resizeAllowanceMB}}
}

func (f diskRunFixture) resize(ctx context.Context, sizeMB int64) *api.APIError {
	_, apiErr := f.o.ResizeSandboxDisk(ctx, f.sbx.TeamID, f.limits, f.sbx.SandboxID, sizeMB)

	return apiErr
}

func (f diskRunFixture) record(t *testing.T) sandbox.Sandbox {
	t.Helper()

	sbx, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)

	return sbx
}

// expire puts the sandbox past its end time, where the evictor takes it.
func (f diskRunFixture) expire(t *testing.T) {
	t.Helper()

	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
		sbx.EndTime = time.Now().Add(-time.Second)

		return sbx, nil
	})
	require.NoError(t, err)
}

func (f diskRunFixture) lastBuild(t *testing.T) queries.EnvBuild {
	t.Helper()

	snapshot, err := f.o.sqlcDB.GetLastSnapshot(t.Context(), f.sbx.SandboxID)
	require.NoError(t, err)
	require.NotNil(t, snapshot.EnvBuild.TotalDiskSizeMb)

	return snapshot.EnvBuild
}

func (f diskRunFixture) requireStoppedGrown(t *testing.T) {
	t.Helper()

	select {
	case event := <-f.stopped:
		require.Equal(t, resizeNewMB, event.GetDiskSizeMb())
		require.True(t, event.GetDiskSizeConfirmed())
	case <-time.After(5 * time.Second):
		require.Fail(t, "no stopped event")
	}
}

// restartedAPI is another API process on the same store, database and node.
func (f diskRunFixture) restartedAPI(t *testing.T) *Orchestrator {
	t.Helper()

	storage, err := sandboxredis.NewStorage(f.refusalFixture.client, noop.NewMeterProvider())
	require.NoError(t, err)
	go storage.Start(t.Context())
	t.Cleanup(func() { storage.Close(context.WithoutCancel(t.Context())) })

	o := &Orchestrator{
		pauseRefusalRestoreCounter: f.o.pauseRefusalRestoreCounter,
		sqlcDB:                     f.o.sqlcDB,
		snapshotUpsertSem:          f.o.snapshotUpsertSem,
		sandboxStore:               sandbox.NewStore(storage, redisreservations.NewReservationStorage(f.refusalFixture.client, storage.Notifier()), sandbox.Callbacks{}),
		featureFlagsClient:         f.o.featureFlagsClient,
		posthogClient:              f.o.posthogClient,
		analytics:                  f.o.analytics,
		snapshotCache:              f.o.snapshotCache,
		nodes:                      smap.New[*nodemanager.Node](),
	}
	o.registerNode(f.node)

	return o
}

func TestResizeSandboxDisk_IsOnRecordBeforeTheNodeIsCalled(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	var during sandbox.Sandbox
	f.client.grown = func() { during = f.record(t) }

	require.Nil(t, f.resize(t.Context(), resizeNewMB))
	require.Len(t, during.DiskResizes, 1)
	assert.Equal(t, resizeNewMB, during.DiskResizes[0].SizeMB)
	assert.Equal(t, resizeOldMB, during.TotalDiskSizeMB)

	after := f.record(t)
	assert.Empty(t, after.DiskResizes)
	assert.Equal(t, resizeNewMB, after.TotalDiskSizeMB)
}

// The node grew the disk and its answer was lost. No client retries, and even
// the immediate repair fails, so the end of the run has to find the size.
func TestResizeSandboxDisk_LostAnswerIsSettledByTheEndOfTheRun(t *testing.T) {
	t.Parallel()

	for name, opts := range map[string]sandbox.RemoveOpts{
		"pause":         {Action: sandbox.StateActionPause},
		"timeout pause": {Action: sandbox.StateActionPause, Eviction: true},
		"kill":          {Action: sandbox.StateActionKill},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.client.answer, f.client.silent = status.Error(codes.Unavailable, "connection reset"), true

			apiErr := f.resize(t.Context(), resizeNewMB)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
			record := f.record(t)
			assert.Equal(t, resizeOldMB, record.TotalDiskSizeMB)
			require.NotEmpty(t, record.DiskResizes, "the record says its size is in doubt")

			f.client.set(func(n *growingNode) { n.silent = false })
			if opts.Eviction {
				opts.ExpectExecutionID = f.sbx.ExecutionID
				f.expire(t)
			}
			require.NoError(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, opts))

			f.requireStoppedGrown(t)
			if opts.Action == sandbox.StateActionPause {
				build := f.lastBuild(t)
				assert.Equal(t, resizeNewMB, *build.TotalDiskSizeMb)
				assert.Equal(t, resizeNewMB-resizeOldMB, build.FreeDiskSizeMb)
			}
		})
	}
}

// The node cannot be asked before the pause, so the build row begins with the
// old size; the pause's own answer corrects it before the build is ready.
func TestResizeSandboxDisk_PauseReplyCorrectsTheBuildRow(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.answer, f.client.silent = status.Error(codes.DeadlineExceeded, "late"), true
	require.NotNil(t, f.resize(t.Context(), resizeNewMB))

	require.NoError(t, f.removePause(t))
	build := f.lastBuild(t)
	assert.Equal(t, resizeNewMB, *build.TotalDiskSizeMb)
	assert.Equal(t, resizeNewMB-resizeOldMB, build.FreeDiskSizeMb)
	assert.Equal(t, []int64{resizeNewMB}, build.DiskResizesMb)
	f.requireStoppedGrown(t)
}

func TestResizeSandboxDisk_LostAnswerIsSettledForASnapshotTemplate(t *testing.T) {
	t.Parallel()

	for name, silent := range map[string]bool{"the node answers before": false, "only the checkpoint's reply says": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.client.answer, f.client.silent = status.Error(codes.Unavailable, "connection reset"), true
			require.NotNil(t, f.resize(t.Context(), resizeNewMB))
			f.client.set(func(n *growingNode) { n.silent = silent })

			result, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
			require.NoError(t, err)
			template, err := f.o.sqlcDB.GetTemplateWithBuildByTag(t.Context(), queries.GetTemplateWithBuildByTagParams{TemplateID: result.TemplateID})
			require.NoError(t, err)
			require.NotNil(t, template.EnvBuild.TotalDiskSizeMb)
			assert.Equal(t, resizeNewMB, *template.EnvBuild.TotalDiskSizeMb)
			assert.Equal(t, resizeNewMB-resizeOldMB, template.EnvBuild.FreeDiskSizeMb)
			assert.Equal(t, []int64{resizeNewMB}, template.EnvBuild.DiskResizesMb, "the guest may not have used the larger disk yet")
		})
	}
}

// An API that dies after the node was called leaves only what it committed
// before: the resize on record. The next API must do with that.
func TestResizeSandboxDisk_APIRestartsBeforeTheAnswer(t *testing.T) {
	t.Parallel()

	die := func(t *testing.T, f diskRunFixture) {
		t.Helper()

		r := &diskResize{o: f.o, id: "dead-api", limits: f.limits, sizeMB: resizeNewMB}
		_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, r.record)
		require.NoError(t, err)
		_, err = f.client.ResizeDisk(t.Context(), &orchestratorgrpc.SandboxResizeDiskRequest{ExecutionId: f.sbx.ExecutionID, DiskSizeMb: resizeNewMB})
		require.NoError(t, err)
	}

	t.Run("then the sandbox pauses", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		die(t, f)

		require.NoError(t, f.restartedAPI(t).RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause}))
		assert.Equal(t, resizeNewMB, *f.lastBuild(t).TotalDiskSizeMb)
		f.requireStoppedGrown(t)
	})

	t.Run("then the node is synced", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		die(t, f)

		restarted := f.restartedAPI(t)
		require.NoError(t, f.node.Sync(t.Context(), restarted.sandboxStore))
		record := f.record(t)
		assert.Equal(t, resizeNewMB, record.TotalDiskSizeMB)
		assert.Equal(t, resizeOldMB, record.DiskContentMB)
		assert.NotEmpty(t, record.DiskResizes, "the guest may not have grown its filesystem, so a repeat is sent")
	})
}

const testLockKeyPrefix = "lock:"

// The record's lock expires during the node call, and a restart puts another run
// in the sandbox's place. The old run's resize must not reach that one's record.
func TestResizeSandboxDisk_LockExpiresDuringTheNodeCall(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	successor := f.record(t)
	successor.ExecutionID = uuid.NewString()
	f.client.grown = func() {
		redisClient := f.refusalFixture.client
		locks, err := redisClient.Keys(t.Context(), "*lock*"+f.sbx.SandboxID+"*").Result()
		require.NoError(t, err)
		if assert.Len(t, locks, 1) {
			// The client adds the test's own prefix to every key it is given.
			_, name, _ := strings.Cut(locks[0], testLockKeyPrefix)
			deleted, err := redisClient.Del(t.Context(), testLockKeyPrefix+name).Result()
			assert.NoError(t, err)
			assert.Equal(t, int64(1), deleted)
		}
		f.o.sandboxStore.Remove(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, f.sbx.ExecutionID)
		assert.NoError(t, f.o.sandboxStore.Add(t.Context(), successor, nil))
	}

	apiErr := f.resize(t.Context(), resizeNewMB)
	require.NotNil(t, apiErr)
	record := f.record(t)
	assert.Equal(t, successor.ExecutionID, record.ExecutionID)
	assert.Equal(t, resizeOldMB, record.TotalDiskSizeMB)
	assert.Empty(t, record.DiskResizes)
}

// The disk grows after the sync read its size and before the sync compares it,
// so the report the sync holds is older than the record.
func TestNodeSync_OldReportDoesNotUndoAResize(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.listed = func() { assert.Nil(t, f.resize(t.Context(), resizeNewMB)) }

	require.NoError(t, f.node.Sync(t.Context(), f.o.sandboxStore))
	assert.Equal(t, []string{"list", "resize", "size"}, f.client.callsMade(), "the node is asked again under the lock")
	assert.Equal(t, resizeNewMB, f.record(t).TotalDiskSizeMB)
}

func TestRepairDiskSize_LeavesALaterRunAlone(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.diskMB = resizeNewMB
	err := f.node.RepairDiskSize(t.Context(), f.o.sandboxStore, f.sbx.TeamID, f.sbx.SandboxID, "an earlier run")
	require.ErrorIs(t, err, sandbox.ErrExecutionMismatch)
	assert.Equal(t, resizeOldMB, f.record(t).TotalDiskSizeMB)
}

// Nothing was grown: the node says so, and the record is settled on the old size.
func TestResizeSandboxDisk_LostRequestIsCleared(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.answer = status.Error(codes.Unavailable, "connection refused")
	f.client.grown = func() { f.client.set(func(n *growingNode) { n.diskMB = resizeOldMB }) }

	require.NotNil(t, f.resize(t.Context(), resizeNewMB))
	record := f.record(t)
	assert.Equal(t, resizeOldMB, record.TotalDiskSizeMB)
	assert.Empty(t, record.DiskResizes)
}

// A sandbox that is ended while its disk grows waits for the resize, and ends
// with the grown size.
func TestResizeSandboxDisk_OverlapsTheEndOfTheRun(t *testing.T) {
	t.Parallel()

	for name, opts := range map[string]sandbox.RemoveOpts{
		"pause":         {Action: sandbox.StateActionPause},
		"timeout pause": {Action: sandbox.StateActionPause, Eviction: true},
		"timeout kill":  {Action: sandbox.StateActionKill, Eviction: true},
		"kill":          {Action: sandbox.StateActionKill},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			if opts.Eviction {
				opts.ExpectExecutionID = f.sbx.ExecutionID
				f.expire(t)
			}
			growing, answer := make(chan struct{}), make(chan struct{})
			f.client.grown = func() {
				close(growing)
				<-answer
			}
			resized := make(chan *api.APIError, 1)
			go func() { resized <- f.resize(t.Context(), resizeNewMB) }()
			<-growing

			ended := make(chan error, 1)
			go func() { ended <- f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, opts) }()
			time.Sleep(200 * time.Millisecond)
			assert.Equal(t, []string{"resize"}, f.client.callsMade(), "the end waits for the resize")

			close(answer)
			require.Nil(t, <-resized)
			require.NoError(t, <-ended)
			f.requireStoppedGrown(t)
			if opts.Action == sandbox.StateActionPause {
				assert.Equal(t, resizeNewMB, *f.lastBuild(t).TotalDiskSizeMb)
			}

			apiErr := f.resize(t.Context(), resizeCeilingMB)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusNotFound, apiErr.Code)
		})
	}
}

func TestResizeSandboxDisk_ConcurrentResizesEndAtTheLargest(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	var wg sync.WaitGroup
	for i := range int64(6) {
		wg.Go(func() {
			if apiErr := f.resize(t.Context(), resizeNewMB+i); apiErr != nil {
				assert.Equal(t, "disk_size_not_larger", apiErr.ErrorCode)
			}
		})
	}
	wg.Wait()

	record := f.record(t)
	assert.Equal(t, resizeNewMB+5, record.TotalDiskSizeMB)
	assert.Equal(t, *f.client.size(), record.TotalDiskSizeMB)
	assert.Empty(t, record.DiskResizes)
}

// The clients a resize stores its outcome with are closed once the drain
// returns, so it has to wait for a resize from before the lock to the commit.
func TestDrain_WaitsForDiskResize(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	locked, unlock := make(chan struct{}), make(chan struct{})
	held := make(chan error, 1)
	go func() {
		_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
			close(locked)
			<-unlock

			return sbx, nil
		})
		held <- err
	}()
	<-locked

	growing, answer := make(chan struct{}), make(chan struct{})
	f.client.grown = func() {
		close(growing)
		<-answer
	}
	resized := make(chan *api.APIError, 1)
	go func() { resized <- f.resize(t.Context(), resizeNewMB) }()
	require.Eventually(t, func() bool { return f.o.OutstandingWork() == 1 }, 5*time.Second, time.Millisecond)

	var recordAfterDrain sandbox.Sandbox
	drained := make(chan error, 1)
	go func() {
		err := f.o.Drain(t.Context())
		record, getErr := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
		recordAfterDrain = record
		drained <- errors.Join(err, getErr)
	}()
	stillDraining := func(why string) {
		select {
		case <-drained:
			require.Fail(t, "the drain returned "+why)
		case <-time.After(150 * time.Millisecond):
		}
	}
	stillDraining("while the resize waited for the lock")

	close(unlock)
	require.NoError(t, <-held)
	<-growing
	stillDraining("while the node grew the disk")

	close(answer)
	require.NoError(t, <-drained)
	assert.Equal(t, resizeNewMB, recordAfterDrain.TotalDiskSizeMB, "the outcome is stored before the drain returns")
	assert.Empty(t, recordAfterDrain.DiskResizes)
	require.Nil(t, <-resized)

	apiErr := f.resize(t.Context(), resizeCeilingMB)
	require.NotNil(t, apiErr)
	require.ErrorIs(t, apiErr.Err, ErrDraining)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
	assert.Equal(t, []string{"resize"}, f.client.callsMade())
}

func TestDiskResizeBudgetsNest(t *testing.T) {
	t.Parallel()

	assert.Less(t, diskResizeTimeout+diskSizeReadTimeout+2*sandboxtypes.AbortUpdateTimeout, trackedWorkBound,
		"a resize and the repair of a failed one end before the drain stops waiting")
	assert.Greater(t, diskResizeTimeout, diskResizeNodeTimeout+diskResizeStoreMargin)
}

// The ceiling is the template's content plus the allowance, wherever the disk
// stands between the two.
func TestResizeSandboxDisk_Ceiling(t *testing.T) {
	t.Parallel()

	const content, free, allowance = int64(30000), int64(512), int64(10240)
	newFixture := func(t *testing.T) resizeDiskFixture {
		t.Helper()

		f := newResizeDiskFixture(&resizingClient{})
		f.storage.sbx.TotalDiskSizeMB, f.storage.sbx.DiskContentMB = content+free, content
		f.limits.MaxFreeDiskSizeMb = allowance

		return f
	}
	requireRefused := func(t *testing.T, f resizeDiskFixture, sizeMB int64) {
		t.Helper()

		sent := len(f.client.requests)
		apiErr := f.resize(t.Context(), sizeMB)
		require.NotNil(t, apiErr)
		assert.Equal(t, "disk_size_above_limit", apiErr.ErrorCode)
		assert.Len(t, f.client.requests, sent)
	}

	t.Run("a template larger than the allowance still grows by it", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		requireRefused(t, f, content+allowance+1)
		apiErr := f.resize(t.Context(), content+allowance)
		require.Nil(t, apiErr)
	})

	t.Run("repeated resizes do not move it", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		for _, sizeMB := range []int64{content + 1024, content + 5000, content + allowance} {
			apiErr := f.resize(t.Context(), sizeMB)
			require.Nil(t, apiErr)
			assert.Equal(t, content, f.storage.sbx.DiskContentMB)
			requireRefused(t, f, content+allowance+1)
		}
	})

	t.Run("a lowered allowance", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		apiErr := f.resize(t.Context(), content+8000)
		require.Nil(t, apiErr)
		f.limits.MaxFreeDiskSizeMb = 4096

		requireRefused(t, f, content+8001)
		apiErr = f.resize(t.Context(), content+8000)
		require.Nil(t, apiErr, "the disk keeps the size it has")
	})

	t.Run("a sandbox from before the content was recorded", func(t *testing.T) {
		t.Parallel()

		f := newFixture(t)
		f.storage.sbx.DiskContentMB = 0
		apiErr := f.resize(t.Context(), content+free+1024)
		require.Nil(t, apiErr)
		assert.Equal(t, content+free, f.storage.sbx.DiskContentMB, "fixed at the size it started with")
		requireRefused(t, f, content+free+allowance+1)
	})
}

// A pause and a start from its build keep the ceiling where it was.
func TestResizeSandboxDisk_CeilingSurvivesAPause(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	require.Nil(t, f.resize(t.Context(), resizeCeilingMB))
	require.NoError(t, f.removePause(t))

	build := f.lastBuild(t)
	assert.Equal(t, resizeCeilingMB, *build.TotalDiskSizeMb)
	assert.Equal(t, resizeOldMB, diskContentMB(*build.TotalDiskSizeMb, build.FreeDiskSizeMb))
}
