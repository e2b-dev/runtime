package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	teamtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/factories"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	refusals "github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

type startingNode struct {
	pauseCapturingSandboxClient

	diskSizeMB *int64
	requests   []*orchestratorgrpc.SandboxCreateRequest
	started    func()
	deleted    atomic.Bool
}

func (n *startingNode) Delete(context.Context, *orchestratorgrpc.SandboxDeleteRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	time.Sleep(100 * time.Millisecond)
	n.deleted.Store(true)

	return &emptypb.Empty{}, nil
}

func (n *startingNode) Create(_ context.Context, req *orchestratorgrpc.SandboxCreateRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxCreateResponse, error) {
	n.requests = append(n.requests, req)
	if n.started != nil {
		n.started()
	}

	return &orchestratorgrpc.SandboxCreateResponse{DiskSizeMb: n.diskSizeMB}, nil
}

const snapshotEntry = "snapshot:last:v2:"

func startWithDisk(ctx context.Context, t *testing.T, o *Orchestrator, buildMB int64, unfinishedMB []int64, snapshot SandboxMetadata, options ...CreateOption) (sandbox.Sandbox, *api.APIError) {
	t.Helper()

	build := testBuild()
	build.TotalDiskSizeMb, build.FreeDiskSizeMb, build.DiskResizesMb = &buildMB, buildMB/2, unfinishedMB
	snapshot.TemplateID, snapshot.BaseTemplateID, snapshot.Build = "tpl", "base-tpl", build
	now := time.Now()

	return o.CreateSandbox(ctx, "i"+id.Generate(), uuid.NewString(), testTeam(),
		func(context.Context) (SandboxMetadata, *api.APIError) {
			return snapshot, nil
		}, now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{}, options...)
}

func TestCreateSandbox_GrowsTheDisk(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name            string
		buildMB, askMB  int64
		unfinishedMB    []int64
		answerMB        *int64
		wantAsked       *int64
		wantMB          int64
		wantDiskResizes []sandbox.DiskResize
	}{
		{name: "confirmed", buildMB: resizeOldMB, askMB: resizeNewMB, answerMB: new(resizeNewMB), wantAsked: new(resizeNewMB), wantMB: resizeNewMB},
		{name: "to the size it has, for the guest's part", buildMB: resizeNewMB, askMB: resizeNewMB, answerMB: new(resizeNewMB), wantAsked: new(resizeNewMB), wantMB: resizeNewMB},
		{name: "to the size it has, on a node that ignores it", buildMB: resizeNewMB, askMB: resizeNewMB, unfinishedMB: []int64{resizeNewMB}, wantAsked: new(resizeNewMB), wantMB: resizeNewMB, wantDiskResizes: []sandbox.DiskResize{{SizeMB: resizeNewMB}}},
		{name: "which finishes an earlier resize", buildMB: resizeNewMB, askMB: resizeNewMB, unfinishedMB: []int64{resizeNewMB}, answerMB: new(resizeNewMB), wantAsked: new(resizeNewMB), wantMB: resizeNewMB},
		{name: "not in a plain resume, which keeps an earlier resize open", buildMB: resizeNewMB, unfinishedMB: []int64{resizeNewMB}, wantMB: resizeNewMB, wantDiskResizes: []sandbox.DiskResize{{SizeMB: resizeNewMB}}},
		{name: "on a node that ignores it", buildMB: resizeOldMB, askMB: resizeNewMB, wantAsked: new(resizeNewMB), wantMB: resizeOldMB},
		{name: "with an impossible answer", buildMB: resizeOldMB, askMB: resizeNewMB, answerMB: new(int64(-1)), wantAsked: new(resizeNewMB), wantMB: resizeOldMB, wantDiskResizes: []sandbox.DiskResize{{SizeMB: resizeNewMB}}},
		{name: "to all of a disk that an earlier resize left unfinished", buildMB: resizeNewMB, askMB: resizeOldMB, unfinishedMB: []int64{resizeNewMB}, answerMB: new(resizeNewMB), wantAsked: new(resizeNewMB), wantMB: resizeNewMB},
		{name: "not below the snapshot's size", buildMB: resizeNewMB, askMB: resizeOldMB, wantMB: resizeNewMB},
		{name: "not unless asked", buildMB: resizeOldMB, wantMB: resizeOldMB},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			o := newCreateSandboxTestOrchestrator(t)
			client := &startingNode{diskSizeMB: tt.answerMB}
			o.nodes.Items()[o.scopedNodeID(uuid.Nil, "node-1")].SetSandboxClient(client)

			sbx, apiErr := startWithDisk(t.Context(), t, o, tt.buildMB, tt.unfinishedMB, SandboxMetadata{FilesystemOnlySnapshot: true}, WithDiskSizeMB(tt.askMB))
			require.Nil(t, apiErr)
			require.Len(t, client.requests, 1)
			assert.Equal(t, tt.wantAsked, client.requests[0].GrowDiskToMb)
			assert.Equal(t, tt.wantMB, sbx.TotalDiskSizeMB)
			assert.Equal(t, tt.buildMB/2, sbx.DiskContentMB, "the ceiling stays where it was")
			assert.Equal(t, tt.wantDiskResizes, sbx.DiskResizes)
		})
	}
}

func TestCreateSandbox_DiskSizeNeedsAFilesystemOnlySnapshot(t *testing.T) {
	t.Parallel()

	o := newCreateSandboxTestOrchestrator(t)
	client := &startingNode{}
	o.nodes.Items()[o.scopedNodeID(uuid.Nil, "node-1")].SetSandboxClient(client)
	_, apiErr := startWithDisk(t.Context(), t, o, resizeOldMB, nil, SandboxMetadata{}, WithDiskSizeMB(resizeNewMB))
	require.NotNil(t, apiErr)
	assert.Equal(t, ErrCodeSandboxNotRunning, apiErr.ErrorCode)
	assert.Empty(t, client.requests)
}

// The start's caller resumes the sandbox under the same ID right after the
// failure, and the node's delete names only that ID.
func TestCreateSandbox_RemovesAnUnstoredSandboxBeforeItsCallerStartsAgain(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	o := newCreateSandboxTestOrchestrator(t)
	client := &startingNode{started: cancel}
	o.nodes.Items()[o.scopedNodeID(uuid.Nil, "node-1")].SetSandboxClient(client)
	_, apiErr := startWithDisk(ctx, t, o, resizeOldMB, nil, SandboxMetadata{FilesystemOnlySnapshot: true}, WithDiskSizeMB(resizeNewMB))
	require.NotNil(t, apiErr)
	require.Len(t, client.requests, 1)
	assert.True(t, client.deleted.Load())
}

// A resume that joined a start with a larger disk asked for no such disk.
func TestJoinersMayRestart_AfterARefusedDiskSize(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		code string
		opts createOptions
		want bool
	}{
		"a refused start with a larger disk":  {code: errCodeSandboxCreateRefused, opts: createOptions{diskSizeMB: resizeNewMB}, want: true},
		"a refused start with another memory": {code: errCodeSandboxCreateRefused, opts: createOptions{memoryMB: new(int32(1024))}},
		"no snapshot for a larger disk":       {code: ErrCodeSandboxNotRunning, opts: createOptions{diskSizeMB: resizeNewMB}, want: true},
		"no snapshot of the build asked for":  {code: ErrCodeSandboxNotRunning, opts: createOptions{onlyBuildID: uuid.New()}, want: true},
		"no snapshot for a plain start":       {code: ErrCodeSandboxNotRunning},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, joinersMayRestart(&api.APIError{ErrorCode: tt.code}, tt.opts))
		})
	}
}

// Neither start of a disk restart rides another request's.
func TestCreateSandbox_DiskRestartDoesNotJoinAnotherStart(t *testing.T) {
	t.Parallel()

	for name, option := range map[string]CreateOption{"with the larger disk": WithDiskSizeMB(resizeNewMB), "as it was": FromBuild(uuid.New())} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			o := newCreateSandboxTestOrchestrator(t)
			sandboxID, team, now := "i"+id.Generate(), testTeam(), time.Now()
			finish, wait, apiErr := o.reserveStart(t.Context(), team, sandboxID, uuid.NewString(), 10)
			require.Nil(t, apiErr)
			require.Nil(t, wait)
			defer finish(sandbox.Sandbox{}, errors.New("test over"))

			_, apiErr = o.CreateSandbox(t.Context(), sandboxID, uuid.NewString(), team, nil, now, now.Add(time.Hour), time.Hour, true, false, sandbox.CreationMetadata{}, option)
			require.NotNil(t, apiErr)
			assert.Equal(t, ErrCodeStartInFlight, apiErr.ErrorCode)
		})
	}
}

// The node keeps the caller of a failed start waiting, and that caller has a
// sandbox to bring back.
func TestCreateSandbox_RemovalOfAnUnusableStartIsBounded(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		isResume bool
		demand   bool
		options  []CreateOption
		nodeGone bool
		code     int
	}{
		"its expiry could not be written":                     {isResume: true, code: http.StatusServiceUnavailable},
		"the node did not boot it from disk":                  {demand: true, code: http.StatusServiceUnavailable},
		"its expiry could not be written, node not cached":    {isResume: true, nodeGone: true, code: http.StatusServiceUnavailable},
		"the node did not boot it from disk, node not cached": {demand: true, nodeGone: true, code: http.StatusServiceUnavailable},
		"its record could not be written, node not cached":    {options: []CreateOption{WithDiskSizeMB(resizeNewMB)}, nodeGone: true, code: http.StatusInternalServerError},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var nodeOptions []nodemanager.TestOptions
			if tt.nodeGone {
				nodeOptions = append(nodeOptions, nodemanager.WithNodePlaneSource())
			}
			o := newCreateSandboxTestOrchestrator(t, nodeOptions...)
			o.sqlcDB = unreachableDB(t)
			client := &hangingDeleteNode{left: make(chan time.Duration, 1)}
			o.nodes.Items()[o.scopedNodeID(uuid.Nil, "node-1")].SetSandboxClient(client)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client.started = func() {
				if tt.nodeGone {
					loseNode(t, o, uuid.Nil, "node-1")
				}
				if tt.options != nil {
					cancel()
				}
			}
			build := testBuild()
			build.TotalDiskSizeMb = new(resizeOldMB)
			now := time.Now()
			_, apiErr := o.CreateSandbox(ctx, "i"+id.Generate(), uuid.NewString(), testTeam(),
				func(context.Context) (SandboxMetadata, *api.APIError) {
					return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: build, FilesystemOnlySnapshot: true, PausedTTLStored: true}, nil
				}, now, now.Add(time.Hour), time.Hour, tt.isResume, tt.demand, sandbox.CreationMetadata{}, tt.options...)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.code, apiErr.Code)
			assert.Less(t, time.Since(now), StartedSandboxRemoveTimeout)
			require.NotEmpty(t, client.left, "the node was not asked to remove the sandbox")
			left := <-client.left
			assert.Greater(t, left, time.Duration(0))
			assert.LessOrEqual(t, left, StartedSandboxRemoveTimeout)
		})
	}
}

// A node of the node plane leaves the cache with its client closed, so only the
// client of the node found again reaches it.
func TestCreateSandbox_RemovesAnUnusableStartThroughTheNodeFoundAgain(t *testing.T) {
	t.Parallel()

	o := newCreateSandboxTestOrchestrator(t, nodemanager.WithNodePlaneSource())
	closed := &hangingDeleteNode{left: make(chan time.Duration, 1)}
	found := &hangingDeleteNode{left: make(chan time.Duration, 1)}
	key := o.scopedNodeID(uuid.Nil, "node-1")
	o.nodes.Items()[key].SetSandboxClient(closed)
	closed.started = func() {
		again := nodemanager.NewTestNode("node-1", api.NodeStatusReady, 0, 8, nodemanager.WithNodePlaneSource())
		again.ClusterID = uuid.Nil
		again.SetSandboxClient(found)
		o.nodes.Remove(key)
		entered := make(chan struct{})
		o.discoveryGroup.DoChan(key, func() (any, error) {
			close(entered)
			time.Sleep(200 * time.Millisecond)
			o.nodes.Insert(key, again)

			return nil, nil
		})
		<-entered
	}
	build := testBuild()
	now := time.Now()
	_, apiErr := o.CreateSandbox(t.Context(), "i"+id.Generate(), uuid.NewString(), testTeam(),
		func(context.Context) (SandboxMetadata, *api.APIError) {
			return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: build, FilesystemOnlySnapshot: true, PausedTTLStored: true}, nil
		}, now, now.Add(time.Hour), time.Hour, false, true, sandbox.CreationMetadata{})
	require.NotNil(t, apiErr)
	assert.Len(t, found.left, 1)
	assert.Empty(t, closed.left)
}

// loseNode takes the node out of the cache while another request's discovery of it
// is under way, which outlasts the removal of a sandbox.
func loseNode(t *testing.T, o *Orchestrator, clusterID uuid.UUID, nodeID string) {
	t.Helper()

	entered, release := make(chan struct{}), make(chan struct{})
	discovery := o.discoveryGroup.DoChan(o.scopedNodeID(clusterID, nodeID), func() (any, error) {
		close(entered)
		<-release

		return nil, nil
	})
	<-entered
	o.nodes.Remove(o.scopedNodeID(clusterID, nodeID))
	timer := time.AfterFunc(StartedSandboxRemoveTimeout+time.Second, func() { close(release) })
	t.Cleanup(func() {
		if timer.Stop() {
			close(release)
		}
		<-discovery
	})
}

// The pause of a restart looks the node up too.
func TestPauseForDiskRestart_EndsInItsTimeWhenTheNodeIsNotCached(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	loseNode(t, f.o, f.sbx.ClusterID, f.sbx.NodeID)
	begun := time.Now()
	_, err := f.removeForRestart(t.Context(), DiskRestartStartReserve+500*time.Millisecond)
	require.ErrorIs(t, err, ErrDiskRestartUnconfirmed)
	assert.Less(t, time.Since(begun), diskRestartListTimeout+3*time.Second)
	f.runsOn(t)
}

// The restarted sandbox starts from its own build. The link to the build it was
// first started from is then on the restart's build alone.
func TestPauseForDiskRestart_RecordsTheBuildOfAnotherSandbox(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	db := &testutils.Database{SqlcClient: f.o.sqlcDB}
	other := testutils.UpsertTestSnapshot(t, t.Context(), db, "snapshot-"+uuid.NewString(), "sbx-"+uuid.NewString()[:8], f.sbx.TeamID, f.sbx.BaseTemplateID)
	f.change(t, func(sbx *sandbox.Sandbox) { sbx.BuildID = other.BuildID })
	restart, err := f.pauseForRestart(t.Context(), time.Minute)
	require.NoError(t, err)
	assert.Equal(t, &other.BuildID, parentBuildOf(t, db, restart.BuildID))
}

type hangingDeleteNode struct {
	startingNode

	left chan time.Duration
}

func (n *hangingDeleteNode) Delete(ctx context.Context, _ *orchestratorgrpc.SandboxDeleteRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	deadline, _ := ctx.Deadline()
	n.left <- time.Until(deadline)

	return nil, status.Error(codes.DeadlineExceeded, "no answer")
}

func (f diskRunFixture) pauseForRestart(ctx context.Context, left time.Duration) (*DiskRestart, error) {
	restart := f.newRestart(left)

	return restart, f.pauseFor(ctx, restart)
}

func (f diskRunFixture) newRestart(left time.Duration) *DiskRestart {
	return &DiskRestart{ExecutionID: f.sbx.ExecutionID, SizeMB: resizeNewMB, Until: time.Now().Add(left)}
}

func (f diskRunFixture) pauseFor(ctx context.Context, restart *DiskRestart) error {
	return f.o.PauseForDiskRestart(WithDiskRestartCompletion(ctx), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause, FilesystemOnly: true}, restart)
}

// removeForRestart is pauseForRestart from where the run begins to pause, for a
// restart whose time ran out by then.
func (f diskRunFixture) removeForRestart(ctx context.Context, left time.Duration) (*DiskRestart, error) {
	restart := f.newRestart(left)
	ctx = context.WithValue(WithDiskRestartCompletion(ctx), diskRestartKey{}, true)

	return restart, f.o.removeSandbox(ctx, f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause, FilesystemOnly: true}, restart)
}

func (f diskRunFixture) pauseOrRemoveForRestart(ctx context.Context, left time.Duration) (*DiskRestart, error) {
	if left > DiskRestartStartReserve+diskRestartMinPauseTime {
		return f.pauseForRestart(ctx, left)
	}

	return f.removeForRestart(ctx, left)
}

func TestPauseForDiskRestart_WithoutTimeToPauseChangesNothing(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	restart, err := f.pauseForRestart(t.Context(), DiskRestartStartReserve+time.Second)
	require.ErrorIs(t, err, ErrDiskRestartTooLate)
	assert.False(t, restart.Begun)
	assert.Equal(t, sandbox.StateRunning, f.record(t).State)
	assert.NotContains(t, f.client.callsMade(), "pause")
	assert.Zero(t, f.refusalFixture.client.Exists(t.Context(), redis_utils.GetLockKey(snapshotEntry+f.sbx.SandboxID)).Val(), "the cache is let go")
}

// The caller of any other pause gets its answer from a request that ends sooner than the
// call to the node.
func TestPause_OnlyARestartsWaitsForTheEndOfTheVM(t *testing.T) {
	t.Parallel()

	ordinary := func(opts sandbox.RemoveOpts) func(t *testing.T, f diskRunFixture) error {
		return func(t *testing.T, f diskRunFixture) error {
			t.Helper()
			if opts.Eviction {
				f.expire(t)
			}

			return f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, opts)
		}
	}
	restart := func(left time.Duration) func(t *testing.T, f diskRunFixture) error {
		return func(t *testing.T, f diskRunFixture) error {
			t.Helper()
			_, err := f.removeForRestart(t.Context(), left)

			return err
		}
	}
	for name, tt := range map[string]struct {
		pause func(t *testing.T, f diskRunFixture) error
		want  time.Duration
	}{
		"a request's":                    {pause: ordinary(sandbox.RemoveOpts{Action: sandbox.StateActionPause})},
		"a request's, of the disk alone": {pause: ordinary(sandbox.RemoveOpts{Action: sandbox.StateActionPause, FilesystemOnly: true})},
		"a timeout's":                    {pause: ordinary(sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: true})},
		"a restart's":                    {pause: restart(DiskRestartStartReserve + 25*time.Second), want: 20 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			require.NoError(t, tt.pause(t, f))
			require.NotNil(t, f.client.paused)
			assert.InDelta(t, tt.want.Milliseconds(), f.client.paused.GetConfirmEndWithinMs(), 3000)
			assert.Equal(t, tt.want > 0, f.client.paused.GetConfirmEndWithinMs() != 0)
		})
	}
}

func TestPauseForDiskRestart_RefusedByTheNodeKeepsTheSandbox(t *testing.T) {
	t.Parallel()

	poweredOff, err := status.New(codes.ResourceExhausted, "guest powered off").WithDetails(
		&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_ENVD_UNRESPONSIVE, HttpStatus: 503},
		&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_GUEST_POWERED_OFF, HttpStatus: 503},
	)
	require.NoError(t, err)
	for name, refusal := range map[string]error{
		"a busy node":              status.Error(codes.ResourceExhausted, "busy"),
		"a guest that powered off": poweredOff.Err(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixtureWith(t, redis_utils.SetupInstance(t), false)
			f.client.refusal = refusal
			_, err := f.pauseForRestart(t.Context(), time.Minute)
			require.ErrorIs(t, err, PauseQueueExhaustedError{})
			after := f.record(t)
			assert.Equal(t, sandbox.StateRunning, after.State)
			assert.Equal(t, f.sbx.ExecutionID, after.ExecutionID)
			assert.NotContains(t, f.client.callsMade(), "delete")
		})
	}
}

// The restart's pause is a request as any other for a disk that lost writes. Only what
// its node said counts as the run's time, not what the pauses that joined are told.
func TestPauseForDiskRestart_OfADiskThatLostWrites(t *testing.T) {
	t.Parallel()

	t.Run("which the node says first", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.client.set(func(n *growingNode) { n.refusal = diskWritesLostPauseErr() })
		_, err := f.pauseForRestart(t.Context(), time.Minute)
		require.ErrorIs(t, err, PauseRefusedDiskWritesLostError{})
		f.runsOn(t)
		after := f.record(t)
		assert.True(t, after.DiskLossUnresolved())
		assert.WithinDuration(t, time.Now(), after.RanUntil, 30*time.Second)
	})

	for name, tt := range map[string]struct {
		refusal error
		wantErr error
		moves   bool
	}{
		"and whose node is busy now":         {refusal: status.Error(codes.ResourceExhausted, "busy"), wantErr: PauseQueueExhaustedError{}, moves: true},
		"and whose node lists the run":       {refusal: status.Error(codes.FailedPrecondition, "not now"), wantErr: ErrDiskRestartNotPaused, moves: true},
		"and whose node does not answer now": {refusal: status.Error(codes.Unavailable, "connection reset"), wantErr: ErrDiskRestartUnconfirmed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.client.set(func(n *growingNode) { n.refusal = tt.refusal })
			now := time.Now().Truncate(time.Millisecond)
			f.change(t, func(sbx *sandbox.Sandbox) {
				sbx.DiskRefusedSince, sbx.DiskRefusedUntil, sbx.RanUntil = now.Add(-3*time.Hour), now.Add(time.Hour), now.Add(-time.Hour)
			})
			before := f.record(t)
			_, err := f.pauseForRestart(t.Context(), time.Minute)
			require.ErrorIs(t, err, tt.wantErr)
			f.runsOn(t)
			after := f.record(t)
			assert.True(t, before.DiskRefusedSince.Equal(after.DiskRefusedSince))
			assert.True(t, before.DiskRefusedUntil.Equal(after.DiskRefusedUntil), "a request does not put off the sweep")
			assert.Equal(t, tt.moves, after.RanUntil.After(before.RanUntil))
		})
	}
}

// The store can take a while to put the record back. The run is not known to have
// lasted longer than its node said once.
func TestPauseForDiskRestart_StoreRetriesDoNotLengthenTheRun(t *testing.T) {
	t.Parallel()

	for name, refusal := range map[string]error{
		"after a refusal":              diskWritesLostPauseErr(),
		"after the node lists the run": status.Error(codes.FailedPrecondition, "not now"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			outage := &storeOutage{}
			outage.failures.Store(restoreAttempts)
			f.refusalFixture.client.AddHook(outage)
			f.client.set(func(n *growingNode) { n.refusal = refusal })
			now := time.Now()
			f.change(t, func(sbx *sandbox.Sandbox) {
				sbx.DiskRefusedSince, sbx.DiskRefusedUntil, sbx.RanUntil = now.Add(-3*time.Hour), now.Add(time.Hour), now.Add(-time.Hour)
			})

			asked := time.Now()
			_, err := f.pauseForRestart(t.Context(), time.Minute)
			require.Error(t, err)
			require.Greater(t, time.Since(asked), 7*time.Second, "the store was away for all tries of one write-back")
			require.EqualValues(t, restoreAttempts+1, outage.attempts.Load())
			f.runsOn(t)
			assert.WithinDuration(t, asked, f.record(t).RanUntil, 3*time.Second)
		})
	}
}

func TestPauseForDiskRestart_LearnedSizeChangesNothing(t *testing.T) {
	t.Parallel()

	requireLearnedSizeChangesNothing(t, func(t *testing.T, f diskRunFixture) error {
		t.Helper()

		_, err := f.pauseForRestart(t.Context(), time.Minute)

		return err
	})
}

// A restart whose pause fails with little time left needs it for the record.
func TestKeepAfterFailedPause_LearnedSizeTakesNoTime(t *testing.T) {
	t.Parallel()

	for name, learns := range map[string]bool{"without a learned size": false, "with one": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.loseAnswer(t)
			socket := &hungSocket{late: 4900 * time.Millisecond, hangs: func(cmd redis.Cmder) bool {
				return storesRecord(cmd) || isLockRelease(cmd)
			}}
			f.refusalFixture.client.AddHook(socket)
			transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
			require.NoError(t, err)
			learned := transition.Sandbox
			if learns {
				learned, err = learned.WithDiskSize(resizeNewMB)
				require.NoError(t, err)
			}

			socket.armed.Store(true)
			kept, answer, ended := f.o.keepAfterFailedPause(WithDiskRestartCompletion(t.Context()), transition, learned, PauseRefusedDiskWritesLostError{}, &DiskRestart{Until: time.Now().Add(15 * time.Second)})
			socket.armed.Store(false)
			finish(t.Context(), ended)
			assert.True(t, kept)
			require.ErrorIs(t, answer, PauseRefusedDiskWritesLostError{})
			assert.Equal(t, sandbox.StateRunning, f.record(t).State)
		})
	}
}

// Nobody pauses a sandbox that an earlier pause left pausing.
func TestPauseForDiskRestart_OfARecordLeftPausing(t *testing.T) {
	t.Parallel()

	t.Run("without a snapshot it is not taken for paused", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		_, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
		require.NoError(t, err)
		finish(t.Context(), errors.New("cut off"))

		restart, err := f.pauseForRestart(t.Context(), time.Minute)
		require.ErrorIs(t, err, ErrSandboxOperationFailed)
		assert.False(t, restart.Begun)
		assert.Equal(t, sandbox.StatePausing, f.record(t).State)
		assert.Empty(t, f.client.callsMade())
	})

	t.Run("with its snapshot it was paused by another request", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		outage := &removalOutage{}
		f.refusalFixture.client.AddHook(outage)
		outage.down.Store(true)
		require.NoError(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause}))
		require.Equal(t, sandbox.StatePausing, f.record(t).State)
		outage.down.Store(false)

		restart, err := f.pauseForRestart(t.Context(), time.Minute)
		require.ErrorIs(t, err, ErrPauseJoined)
		assert.False(t, restart.Begun)
		_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
		require.ErrorIs(t, err, sandbox.ErrNotFound)
	})
}

// A writer that read the snapshot before the restart's could store it after the
// record is gone, for a resume by another request to start from.
func TestPauseForDiskRestart_LeavesNoOlderSnapshotInTheCache(t *testing.T) {
	t.Parallel()

	t.Run("while a writer holds it nothing is changed", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		lock := redis_utils.GetLockKey(snapshotEntry + f.sbx.SandboxID)
		require.NoError(t, f.refusalFixture.client.Set(t.Context(), lock, "another writer", time.Minute).Err())
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		restart, err := f.pauseForRestart(ctx, time.Minute)
		require.Error(t, err)
		assert.False(t, restart.Begun)
		after := f.record(t)
		assert.Equal(t, sandbox.StateRunning, after.State)
		assert.Equal(t, f.sbx.ExecutionID, after.ExecutionID)
	})

	t.Run("it waits for a writer and keeps later ones out", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		client := f.refusalFixture.client
		lock := redis_utils.GetLockKey(snapshotEntry + f.sbx.SandboxID)
		require.NoError(t, client.Set(t.Context(), lock, "another writer", time.Minute).Err())
		var laterWriter atomic.Bool
		f.node.SetSandboxClient(&pausingNode{growingNode: f.client, pausing: func() {
			taken, err := client.SetNX(context.WithoutCancel(t.Context()), lock, "a later writer", time.Minute).Result()
			laterWriter.Store(err != nil || taken)
		}})
		older := snapshotcache.SnapshotInfo{EnvBuild: queries.EnvBuild{ID: uuid.New()}, Format: snapshotcache.SnapshotInfoFormat}
		data, err := json.Marshal(older) //nolint:musttag // Snapshot rows use their Go field names in the shared cache format.
		require.NoError(t, err)
		wrote := make(chan struct{})
		go func() {
			defer close(wrote)
			time.Sleep(300 * time.Millisecond)
			assert.NoError(t, client.Set(t.Context(), snapshotEntry+f.sbx.SandboxID, data, time.Minute).Err())
			client.Del(t.Context(), lock)
		}()
		restart, err := f.pauseForRestart(t.Context(), time.Minute)
		require.NoError(t, err)
		<-wrote
		assert.False(t, laterWriter.Load())
		cached, err := f.cached(t)
		require.NoError(t, err)
		assert.NotEqual(t, older.EnvBuild.ID, cached.EnvBuild.ID)
		assert.Equal(t, restart.BuildID, cached.EnvBuild.ID)
		assert.Zero(t, client.Exists(t.Context(), lock).Val(), "the cache is let go")
	})
}

type cacheFault struct {
	fails atomic.Pointer[func(cmd redis.Cmder) bool]
}

func (h *cacheFault) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *cacheFault) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *cacheFault) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if fails := h.fails.Load(); fails != nil && len(cmd.Args()) > 1 && strings.Contains(fmt.Sprint(cmd.Args()[1]), snapshotEntry) && (*fails)(cmd) {
			err := errors.New("no answer")
			cmd.SetErr(err)

			return err
		}

		return next(ctx, cmd)
	}
}

func (f diskRunFixture) cached(t *testing.T) (*snapshotcache.SnapshotInfo, error) {
	t.Helper()

	return snapshotcache.NewSnapshotCache(f.o.sqlcDB, f.refusalFixture.client).Get(t.Context(), f.sbx.SandboxID)
}

func (f diskRunFixture) cacheOlderSnapshot(t *testing.T) uuid.UUID {
	t.Helper()

	older := snapshotcache.SnapshotInfo{EnvBuild: queries.EnvBuild{ID: uuid.New()}, Format: snapshotcache.SnapshotInfoFormat}
	data, err := json.Marshal(older) //nolint:musttag // Snapshot rows use their Go field names in the shared cache format.
	require.NoError(t, err)
	require.NoError(t, f.refusalFixture.client.Set(t.Context(), snapshotEntry+f.sbx.SandboxID, data, 5*time.Minute).Err())

	return older.EnvBuild.ID
}

func TestPauseForDiskRestart_WhenTheCacheFails(t *testing.T) {
	t.Parallel()

	t.Run("before the pause nothing is changed", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		fault := &cacheFault{}
		f.refusalFixture.client.AddHook(fault)
		f.cacheOlderSnapshot(t)
		fault.fails.Store(new(func(cmd redis.Cmder) bool { return cmd.Name() == "del" }))
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		restart, err := f.pauseForRestart(ctx, time.Minute)
		require.Error(t, err)
		assert.False(t, restart.Begun)
		assert.Equal(t, sandbox.StateRunning, f.record(t).State)
		assert.NotContains(t, f.client.callsMade(), "pause")
	})

	for name, failing := range map[string]string{"removing": "del", "storing": "set"} {
		t.Run(name+" fails after the pause", func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			fault := &cacheFault{}
			f.refusalFixture.client.AddHook(fault)
			f.cacheOlderSnapshot(t)
			f.node.SetSandboxClient(&pausingNode{growingNode: f.client, pausing: func() {
				fault.fails.Store(new(func(cmd redis.Cmder) bool { return cmd.Name() == failing }))
			}})
			restart, err := f.pauseForRestart(t.Context(), time.Minute)
			require.NoError(t, err)
			_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
			require.ErrorIs(t, err, sandbox.ErrNotFound)
			cached, err := f.cached(t)
			require.NoError(t, err)
			assert.Equal(t, restart.BuildID, cached.EnvBuild.ID)
		})
	}
}

type restartStorage struct {
	sandbox.Storage

	begin   func()
	restore func(ctx context.Context) error
	finish  func(ctx context.Context) error
	// boundRestore keeps the deadline of the restoration itself.
	boundRestore bool
	answerLost   bool
	update       func() error
}

func (s *restartStorage) BeginUpdate(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandbox.Sandbox, sandboxtypes.UpdateToken, error) {
	if s.update != nil {
		if err := s.update(); err != nil {
			return sandbox.Sandbox{}, "", err
		}
	}

	return s.Storage.BeginUpdate(ctx, teamID, sandboxID)
}

func (s *restartStorage) BeginRemoving(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandbox.RemoveOpts) (sandbox.StateTransition, bool, error) {
	if s.begin != nil {
		s.begin()
	}

	return s.Storage.BeginRemoving(ctx, teamID, sandboxID, opts)
}

func (s *restartStorage) RestoreRunning(ctx context.Context, transition sandbox.StateTransition, opts sandbox.RestoreOpts) (sandbox.Sandbox, error) {
	if err := s.restore(ctx); err != nil {
		return sandbox.Sandbox{}, err
	}
	if !s.boundRestore {
		ctx = context.WithoutCancel(ctx)
	}

	restored, err := s.Storage.RestoreRunning(ctx, transition, opts)
	if err == nil && s.answerLost {
		return sandbox.Sandbox{}, errors.New("no answer")
	}

	return restored, err
}

func (s *restartStorage) FinishTransition(ctx context.Context, teamID uuid.UUID, sandboxID, transitionID string, action sandbox.StateAction, outcome sandboxtypes.TransitionOutcome) error {
	if s.finish != nil {
		if err := s.finish(ctx); err != nil {
			return err
		}
	}

	return s.Storage.FinishTransition(ctx, teamID, sandboxID, transitionID, action, outcome)
}

func (f diskRunFixture) useStorage(t *testing.T, changed *restartStorage) {
	t.Helper()

	client := f.refusalFixture.client
	storage, err := sandboxredis.NewStorage(client, noop.NewMeterProvider())
	require.NoError(t, err)
	go storage.Start(t.Context())
	t.Cleanup(func() { storage.Close(context.WithoutCancel(t.Context())) })
	changed.Storage = storage
	f.o.sandboxStore = sandbox.NewStore(changed, redisreservations.NewReservationStorage(client, storage.Notifier()), sandbox.Callbacks{})
}

// A sandbox whose timeout ended long ago is evicted at once when a pause leaves its
// record, so a pause must never leave one while an older snapshot can be read.
func TestPauseForDiskRestart_OfAnOverdueSandbox(t *testing.T) {
	t.Parallel()

	overdue := func(t *testing.T, sizeMB int64) (diskRunFixture, uuid.UUID) {
		t.Helper()

		f := newDiskRunFixture(t)
		_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
			sbx.EndTime = time.Now().Add(-sandbox.StaleCutoff - time.Minute)
			sbx.TotalDiskSizeMB = sizeMB

			return sbx, nil
		})
		require.NoError(t, err)
		f.useStorage(t, &restartStorage{restore: func(context.Context) error { return errors.New("no answer") }})

		return f, f.cacheOlderSnapshot(t)
	}
	evict := func(t *testing.T, f diskRunFixture) {
		t.Helper()

		expired, err := f.o.sandboxStore.ExpiredItems(t.Context())
		require.NoError(t, err)
		for _, sbx := range expired {
			if sbx.SandboxID == f.sbx.SandboxID {
				require.NoError(t, f.o.RemoveSandbox(t.Context(), sbx.TeamID, sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: true}))
			}
		}
	}

	t.Run("is refused while it runs when the cache cannot be held", func(t *testing.T) {
		t.Parallel()

		f, older := overdue(t, resizeOldMB)
		lock := redis_utils.GetLockKey(snapshotEntry + f.sbx.SandboxID)
		require.NoError(t, f.refusalFixture.client.Set(t.Context(), lock, "another writer", time.Minute).Err())
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		restart, err := f.pauseForRestart(ctx, time.Minute)
		require.Error(t, err)
		assert.False(t, restart.Begun)
		assert.Equal(t, sandbox.StateRunning, f.record(t).State)
		assert.NotContains(t, f.client.callsMade(), "pause")

		require.NoError(t, f.refusalFixture.client.Del(t.Context(), lock).Err())
		evict(t, f)
		_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
		require.ErrorIs(t, err, sandbox.ErrNotFound, "evicted as any other")
		cached, err := f.cached(t)
		require.NoError(t, err)
		assert.NotEqual(t, older, cached.EnvBuild.ID)
		assert.Equal(t, f.lastBuild(t).ID, cached.EnvBuild.ID)
	})

	for name, sizeMB := range map[string]int64{
		"pauses to the newest snapshot": resizeOldMB,
		"pauses to the newest snapshot when its grown disk cannot be put back on record": resizeNewMB,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f, older := overdue(t, sizeMB)
			fault := &cacheFault{}
			f.refusalFixture.client.AddHook(fault)
			f.node.SetSandboxClient(&pausingNode{growingNode: f.client, pausing: func() {
				fault.fails.Store(new(func(redis.Cmder) bool { return true }))
			}})
			restart, err := f.pauseForRestart(t.Context(), time.Minute)
			require.NoError(t, err)
			fault.fails.Store(nil)
			evict(t, f)
			_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
			require.ErrorIs(t, err, sandbox.ErrNotFound)
			cached, err := f.cached(t)
			require.NoError(t, err)
			assert.NotEqual(t, older, cached.EnvBuild.ID)
			assert.Equal(t, restart.BuildID, cached.EnvBuild.ID)
		})
	}
}

// Another pause that begins once the restart holds the cache needs the cache to
// end, and the restart waits for that pause.
func TestPauseForDiskRestart_AndAnotherPauseEndInTime(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	older := f.cacheOlderSnapshot(t)
	pausing, other := make(chan struct{}), make(chan error, 1)
	f.node.SetSandboxClient(&pausingNode{growingNode: f.client, pausing: sync.OnceFunc(func() { close(pausing) })})
	fault := &cacheFault{}
	f.refusalFixture.client.AddHook(fault)
	begin := sync.OnceFunc(func() {
		go func() {
			other <- f.o.RemoveSandbox(context.WithoutCancel(t.Context()), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
		}()
		<-pausing
	})
	fault.fails.Store(new(func(cmd redis.Cmder) bool {
		if cmd.Name() == "del" {
			begin()
		}

		return false
	}))
	const wait = 2 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	begun := time.Now()
	restart, err := f.pauseForRestart(ctx, time.Minute)
	require.Error(t, err)
	assert.False(t, restart.Begun)
	require.NoError(t, <-other)
	assert.Less(t, time.Since(begun), wait+2*time.Second)
	cached, err := f.cached(t)
	require.NoError(t, err)
	assert.NotEqual(t, older, cached.EnvBuild.ID)
	assert.Equal(t, f.lastBuild(t).ID, cached.EnvBuild.ID)
}

// A pause that was cut off leaves its record, and a start then finds that record.
func TestJoinStart_OfARecordThatDoesNotRun(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		action    sandbox.StateAction
		code      int
		retryable apierrors.Retryability
	}{
		"pausing": {action: sandbox.StateActionPause, code: http.StatusServiceUnavailable, retryable: apierrors.CanRetry},
		"killing": {action: sandbox.StateActionKill, code: http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			_, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: tt.action})
			require.NoError(t, err)
			finish(t.Context(), errors.New("cut off"))
			_, waitForStart, err := f.o.sandboxStore.Reserve(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, uuid.NewString(), 10)
			require.NoError(t, err)
			require.NotNil(t, waitForStart)
			for _, connect := range []bool{false, true} {
				_, apiErr, retry := f.o.joinStart(t.Context(), &teamtypes.Team{Team: &teamdata.Team{ID: f.sbx.TeamID}}, f.sbx.SandboxID, time.Minute, false, createOptions{connect: connect}, waitForStart, true)
				require.NotNil(t, apiErr)
				assert.False(t, retry)
				assert.Equal(t, tt.code, apiErr.Code)
				assert.Equal(t, tt.retryable, apiErr.Retryable)
			}
		})
	}
}

func TestPauseForDiskRestart_EndsInItsTimeWhenItPutsTheRecordBack(t *testing.T) {
	t.Parallel()

	t.Run("the disk had grown", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
			sbx.TotalDiskSizeMB = resizeNewMB

			return sbx, nil
		})
		require.NoError(t, err)
		var finished time.Time
		f.useStorage(t, &restartStorage{
			restore: func(ctx context.Context) error {
				deadline, _ := ctx.Deadline()
				time.Sleep(time.Until(deadline) - 100*time.Millisecond)

				return nil
			},
			finish: func(ctx context.Context) error {
				finished, _ = ctx.Deadline()
				<-ctx.Done()

				return ctx.Err()
			},
		})
		restart, err := f.removeForRestart(t.Context(), 2*time.Second)
		require.ErrorIs(t, err, ErrDiskAlreadyGrown)
		assert.False(t, finished.IsZero())
		assert.LessOrEqual(t, finished, restart.Until)
		assert.Equal(t, sandbox.StateRunning, f.record(t).State)
	})

	t.Run("the node refused the pause", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.client.refusal = userError(t, codes.ResourceExhausted, orchestratorgrpc.UserErrorCode_CHECKPOINT_IN_PROGRESS)
		var restored, finished time.Time
		f.useStorage(t, &restartStorage{
			restore: func(ctx context.Context) error {
				restored, _ = ctx.Deadline()

				return nil
			},
			finish: func(ctx context.Context) error {
				finished, _ = ctx.Deadline()

				return nil
			},
		})
		restart, err := f.pauseForRestart(t.Context(), time.Minute)
		require.Error(t, err)
		assert.Equal(t, sandbox.StateRunning, f.record(t).State)
		require.False(t, restored.IsZero())
		assert.GreaterOrEqual(t, finished.Sub(restored), DiskRestartCompletionTimeout)
		assert.LessOrEqual(t, finished, restart.Until.Add(-DiskRestartCompletionTimeout))
	})
}

// Redis stops answering writes. Without a deadline on the socket each step would last
// until the client's read timeout of 5 seconds.
func TestPauseForDiskRestart_EndsInItsTimeWhenRedisStalls(t *testing.T) {
	t.Parallel()

	newFixture := func(t *testing.T) (f diskRunFixture, stall func()) {
		t.Helper()

		server, ok := redis_utils.SetupContainerInstance(t).(*redis.Client)
		require.True(t, ok)
		client, closeAll, err := factories.NewRedisClientWithDeadlines(t.Context(), factories.RedisConfig{RedisURL: server.Options().Addr})
		require.NoError(t, err)
		t.Cleanup(func() {
			assert.NoError(t, server.Do(context.WithoutCancel(t.Context()), "CLIENT", "UNPAUSE").Err())
			assert.NoError(t, closeAll())
		})

		return newDiskRunFixtureOn(t, client), func() {
			assert.NoError(t, server.Do(t.Context(), "CLIENT", "PAUSE", 60000, "WRITE").Err())
		}
	}

	t.Run("before the pause", func(t *testing.T) {
		t.Parallel()

		f, stall := newFixture(t)
		stall()
		const wait = time.Second
		ctx, cancel := context.WithTimeout(t.Context(), wait)
		defer cancel()
		begun := time.Now()
		restart, err := f.pauseForRestart(ctx, time.Minute)
		require.Error(t, err)
		assert.Less(t, time.Since(begun), wait+time.Second)
		assert.False(t, restart.Begun)
		assert.Equal(t, sandbox.StateRunning, f.record(t).State)
	})

	t.Run("while it puts the record back", func(t *testing.T) {
		t.Parallel()

		f, stall := newFixture(t)
		_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
			sbx.TotalDiskSizeMB = resizeNewMB

			return sbx, nil
		})
		require.NoError(t, err)
		f.useStorage(t, &restartStorage{restore: func(context.Context) error {
			stall()

			return nil
		}, boundRestore: true})
		const left = 2 * time.Second
		begun := time.Now()
		_, err = f.removeForRestart(t.Context(), left)
		require.Error(t, err)
		// The removal of the record, the end of its transition and the release of the
		// cache each come after the time is over.
		assert.Less(t, time.Since(begun), left+3*DiskRestartCompletionTimeout+3*time.Second)
	})
}

type pausingNode struct {
	*growingNode

	pausing func()
}

func (n *pausingNode) Pause(ctx context.Context, req *orchestratorgrpc.SandboxPauseRequest, opts ...grpc.CallOption) (*orchestratorgrpc.SandboxPauseResponse, error) {
	n.pausing()

	return n.growingNode.Pause(ctx, req, opts...)
}

// The time of a pause can be over by the time it begins. Its node is not asked then.
func TestPauseForDiskRestart_KeepsTheSandboxWhenItsTimeIsOver(t *testing.T) {
	t.Parallel()

	for _, left := range []time.Duration{time.Second, DiskRestartStartReserve - time.Second} {
		t.Run(left.String(), func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			_, err := f.removeForRestart(t.Context(), left)
			require.ErrorIs(t, err, ErrDiskRestartNotPaused)
			f.runsOn(t)
			assert.NotContains(t, f.client.callsMade(), "pause")
		})
	}
}

// The steps between the first look at the time and the call to the node can use it up.
// The node would then cut the capture off, which ends the sandbox.
func TestPauseForDiskRestart_ChecksTheTimeWhenTheNodeIsAsked(t *testing.T) {
	t.Parallel()

	const tooLittle = diskRestartMinPauseTime - time.Millisecond
	for name, tt := range map[string]struct {
		leftAfter time.Duration
		sizeMB    int64
		asked     bool
	}{
		"after a slow begin":                      {leftAfter: tooLittle},
		"after a slow restoration of a grown one": {leftAfter: tooLittle, sizeMB: resizeNewMB},
		"after a slow begin with time to spare":   {leftAfter: 3 * diskRestartMinPauseTime, asked: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			restart := f.newRestart(time.Minute)
			// The step moves the end of the restart. If it took the time instead, a busy
			// machine could use up what is left before the step.
			step := func() { restart.Until = time.Now().Add(DiskRestartStartReserve + tt.leftAfter) }
			storage := &restartStorage{begin: step, restore: func(context.Context) error { return nil }}
			if tt.sizeMB != 0 {
				f.change(t, func(sbx *sandbox.Sandbox) { sbx.TotalDiskSizeMB = tt.sizeMB })
				var restorations atomic.Int32
				storage.begin = nil
				storage.restore = func(context.Context) error {
					if restorations.Add(1) > 1 {
						return nil
					}
					step()

					return errors.New("no answer")
				}
			}
			f.useStorage(t, storage)
			err := f.pauseFor(t.Context(), restart)
			if tt.asked {
				require.NoError(t, err)
				assert.Contains(t, f.client.callsMade(), "pause")

				return
			}
			require.ErrorIs(t, err, ErrDiskRestartTooLate)
			assert.NotContains(t, f.client.callsMade(), "pause")
			f.runsOn(t)
			var failedBuilds int
			require.NoError(t, f.o.sqlcDB.Pool().QueryRow(t.Context(), "SELECT count(*) FROM public.env_builds WHERE status_group = 'failed' AND finished_at IS NOT NULL").Scan(&failedBuilds))
			assert.Equal(t, 1, failedBuilds, "the pause's build is not left open")
		})
	}
}

func (f diskRunFixture) runsOn(t *testing.T) {
	t.Helper()

	after := f.record(t)
	assert.Equal(t, sandbox.StateRunning, after.State)
	assert.Equal(t, f.sbx.ExecutionID, after.ExecutionID)
	assert.NotContains(t, f.client.callsMade(), "delete")
}

// endedOnNode is a node's answer to a pause after which it does not have the sandbox.
func endedOnNode(t *testing.T) error {
	t.Helper()

	st, err := status.New(codes.Internal, "error snapshotting sandbox").WithDetails(&errdetails.ErrorInfo{Domain: refusals.PauseRefusalDomain, Reason: refusals.PauseEndedReason})
	require.NoError(t, err)

	return st.Err()
}

// The caller asked for a larger disk. Only a run that its node says has ended is taken
// off the record. One that the node does not list can be rebooting in place, and its
// successor would be killed as an orphan if the record was gone.
func TestPauseForDiskRestart_WhenThePauseFails(t *testing.T) {
	t.Parallel()

	failed, answered := status.Error(codes.Internal, "failed"), status.Error(codes.FailedPrecondition, "not now")
	lost, ended := status.Error(codes.Unavailable, "connection reset"), endedOnNode(t)
	for name, tt := range map[string]struct {
		node    func(*growingNode)
		wantErr error
		ended   bool
	}{
		"and the node still has the run":                 {node: func(n *growingNode) { n.refusal = answered }, wantErr: ErrDiskRestartNotPaused},
		"and the node says that the run ended":           {node: func(n *growingNode) { n.refusal, n.gone = ended, true }, wantErr: ErrSandboxOperationFailed, ended: true},
		"and the node lists the run as ended":            {node: func(n *growingNode) { n.refusal, n.ended = failed, true }, wantErr: ErrSandboxOperationFailed, ended: true},
		"and the node does not list the run":             {node: func(n *growingNode) { n.refusal, n.gone = answered, true }, wantErr: ErrDiskRestartUnconfirmed},
		"without an answer during a reboot of the run":   {node: func(n *growingNode) { n.refusal, n.gone = lost, true }, wantErr: ErrDiskRestartUnconfirmed},
		"without an answer and the node lists the run":   {node: func(n *growingNode) { n.refusal = lost }, wantErr: ErrDiskRestartUnconfirmed},
		"in the connection and the node lists the run":   {node: func(n *growingNode) { n.refusal = failed }, wantErr: ErrDiskRestartUnconfirmed},
		"without an answer and the node cannot be asked": {node: func(n *growingNode) { n.refusal, n.listErr = lost, lost }, wantErr: ErrDiskRestartUnconfirmed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.client.set(tt.node)
			_, err := f.pauseForRestart(t.Context(), time.Minute)
			require.ErrorIs(t, err, tt.wantErr)
			if tt.ended {
				_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
				require.ErrorIs(t, err, sandbox.ErrNotFound)

				return
			}
			f.runsOn(t)
		})
	}
}

// An ordinary pause kills such a sandbox, which can never be paused.
func TestPauseForDiskRestart_WithoutTheBaseTemplateKeepsTheSandbox(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.change(t, func(sbx *sandbox.Sandbox) { sbx.BaseTemplateID = "deleted" })
	_, err := f.pauseForRestart(t.Context(), time.Minute)
	require.ErrorIs(t, err, ErrDiskRestartNotPaused)
	assert.True(t, dberrors.IsForeignKeyViolation(err))
	f.runsOn(t)
	assert.NotContains(t, f.client.callsMade(), "pause")
}

// The refused save already ended the VM, so a record put back would name none.
func TestPauseForDiskRestart_IntoADeletedProjectEndsTheSandbox(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.o.sandboxDataDeletionClusters = []uuid.UUID{f.sbx.ClusterID}
	require.NoError(t, f.o.sqlcDB.MarkProjectDeleted(t.Context(), queries.MarkProjectDeletedParams{ProjectID: f.sbx.TeamID, BlockedReason: "deleted"}))
	_, err := f.o.sqlcDB.SoftDeleteProjectEnvironments(t.Context(), f.sbx.TeamID)
	require.NoError(t, err)

	begun := time.Now()
	_, err = f.pauseForRestart(t.Context(), time.Minute)
	require.ErrorIs(t, err, ErrSandboxDeleted)
	assert.Less(t, time.Since(begun), 10*time.Second, "the restart waited for its own hold of the cached snapshot")
	_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)
	assert.NotContains(t, f.client.callsMade(), "pause")
	assert.Contains(t, f.client.callsMade(), "delete")
}

func TestPauseForDiskRestart_RefusedAndNotPutBackAtOnce(t *testing.T) {
	t.Parallel()

	busy := status.Error(codes.ResourceExhausted, "busy")

	t.Run("the answer is lost", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.client.set(func(n *growingNode) { n.refusal = busy })
		f.useStorage(t, &restartStorage{restore: func(context.Context) error { return nil }, answerLost: true})
		_, err := f.pauseForRestart(t.Context(), time.Minute)
		require.ErrorIs(t, err, PauseQueueExhaustedError{})
		f.runsOn(t)
	})

	t.Run("the store fails for a while", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.client.set(func(n *growingNode) { n.refusal = busy })
		var tries atomic.Int32
		f.useStorage(t, &restartStorage{restore: func(context.Context) error {
			if tries.Add(1) < 3 {
				return errors.New("no answer")
			}

			return nil
		}})
		_, err := f.pauseForRestart(t.Context(), time.Minute)
		require.ErrorIs(t, err, PauseQueueExhaustedError{})
		f.runsOn(t)
	})

	t.Run("the store fails to the end", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.client.set(func(n *growingNode) { n.refusal = busy })
		f.useStorage(t, &restartStorage{restore: func(context.Context) error { return errors.New("no answer") }})
		restart := f.newRestart(time.Minute)
		f.node.SetSandboxClient(&pausingNode{growingNode: f.client, pausing: func() { restart.Until = time.Now() }})
		err := f.pauseFor(t.Context(), restart)
		require.ErrorIs(t, err, ErrDiskRestartUnconfirmed)
		assert.Equal(t, sandbox.StatePausing, f.record(t).State, "nothing is removed")
		assert.NotContains(t, f.client.callsMade(), "delete")
	})
}

// The write that puts the record back can succeed and its answer be lost. A pause of
// a record that says it runs would undo what other requests change on it meanwhile.
func TestPauseForDiskRestart_WhenTheRestorationsAnswerIsLost(t *testing.T) {
	t.Parallel()

	denied := []string{"198.51.100.0/24"}
	for name, tt := range map[string]struct {
		// failing is how many looks at the record fail after it, -1 for all.
		failing int32
		left    time.Duration
		wantErr error
	}{
		"and the record is read at once":         {left: time.Minute, wantErr: ErrDiskAlreadyGrown},
		"and the first look at it fails too":     {failing: 1, left: time.Minute, wantErr: ErrDiskAlreadyGrown},
		"and the record cannot be read any more": {failing: -1, left: 2 * time.Second, wantErr: ErrDiskRestartUnconfirmed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.change(t, func(sbx *sandbox.Sandbox) { sbx.TotalDiskSizeMB = resizeNewMB })
			others := f.o.sandboxStore
			var looks atomic.Int32
			var changing atomic.Bool
			f.useStorage(t, &restartStorage{
				restore: func(context.Context) error { return nil }, answerLost: true,
				update: func() error {
					if changing.Load() {
						return nil
					}
					n := looks.Add(1)
					if n == 1 {
						changing.Store(true)
						apiErr := f.o.UpdateSandboxNetworkConfig(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, nil, denied, nil, nil, nil, nil)
						changing.Store(false)
						require.Nil(t, apiErr, "another request's change is accepted")
					}
					if tt.failing < 0 || n <= tt.failing {
						return errors.New("no answer")
					}

					return nil
				},
			})
			restart, err := f.pauseOrRemoveForRestart(t.Context(), tt.left)
			require.ErrorIs(t, err, tt.wantErr)
			assert.False(t, restart.Begun)
			assert.NotContains(t, f.client.callsMade(), "pause")
			f.o.sandboxStore = others
			f.runsOn(t)
			require.NotNil(t, f.record(t).Network)
			assert.Equal(t, denied, f.record(t).Network.Egress.DeniedAddresses)
		})
	}
}

// lateStorage fails the first restoration at once and hands it over, to be run later, as
// a call to a remote store can outlast its caller.
type lateStorage struct {
	restartStorage

	late atomic.Pointer[func() error]
}

func (s *lateStorage) RestoreRunning(ctx context.Context, transition sandbox.StateTransition, opts sandbox.RestoreOpts) (sandbox.Sandbox, error) {
	ctx = context.WithoutCancel(ctx)
	if s.late.CompareAndSwap(nil, new(func() error {
		_, err := s.Storage.RestoreRunning(ctx, transition, opts)

		return err
	})) {
		return sandbox.Sandbox{}, errors.New("no answer")
	}

	return s.Storage.RestoreRunning(ctx, transition, opts)
}

// A capture goes on from the record as it is now. A restoration sent before that and run
// during the capture must not let another request change what is being captured.
func TestPauseForDiskRestart_RefusesALateRestorationDuringTheCapture(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.change(t, func(sbx *sandbox.Sandbox) { sbx.TotalDiskSizeMB = resizeNewMB })
	storage := &lateStorage{}
	f.useStorage(t, &storage.restartStorage)
	f.o.sandboxStore = sandbox.NewStore(storage, redisreservations.NewReservationStorage(f.refusalFixture.client, storage.Storage.(*sandboxredis.Storage).Notifier()), sandbox.Callbacks{})
	var before, after sandbox.Sandbox
	var lateErr error
	var changed *api.APIError
	f.node.SetSandboxClient(&pausingNode{growingNode: f.client, pausing: func() {
		before = f.record(t)
		lateErr = (*storage.late.Load())()
		changed = f.o.UpdateSandboxNetworkConfig(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, nil, []string{"198.51.100.0/24"}, nil, nil, nil, nil)
		after = f.record(t)
	}})

	restart, err := f.pauseOrRemoveForRestart(t.Context(), time.Minute)
	require.NoError(t, err)
	assert.True(t, restart.Begun)
	require.ErrorIs(t, lateErr, sandbox.ErrRestoreConflict)
	assert.NotNil(t, changed, "a sandbox in the pause takes no new policy")
	assert.Equal(t, sandbox.StatePausing, after.State)
	assert.Equal(t, before, after)
}

func TestReadRestored_OfARecordInAPause(t *testing.T) {
	t.Parallel()

	pause := func(t *testing.T, f diskRunFixture) (transition sandbox.StateTransition, finish func(ctx context.Context, err error)) {
		t.Helper()
		transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
		require.NoError(t, err)

		return transition, finish
	}

	t.Run("its own", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		transition, finish := pause(t, f)
		defer finish(t.Context(), errors.New("given up"))
		f.change(t, func(sbx *sandbox.Sandbox) { sbx.Metadata = map[string]string{"changed": "meanwhile"} })

		outcome, pausing := f.o.readRestored(t.Context(), &transition)
		assert.Equal(t, restoreOutcomeRestoreFailed, outcome)
		assert.True(t, pausing)
		assert.Equal(t, map[string]string{"changed": "meanwhile"}, transition.Sandbox.Metadata)
		assert.Equal(t, restoreOutcomeRestored, f.o.restoreRefusedPause(t.Context(), transition, PauseRefusedCheckpointInProgressError{}, sandbox.RemoveOpts{Action: sandbox.StateActionPause}))
	})

	t.Run("another request's", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		transition, finish := pause(t, f)
		_, err := f.o.sandboxStore.RestoreRunning(t.Context(), transition, sandbox.RestoreOpts{})
		require.NoError(t, err)
		finish(t.Context(), sandbox.ErrTransitionRestored)
		_, finishOther := pause(t, f)
		defer finishOther(t.Context(), errors.New("given up"))
		before := f.record(t)

		outcome, pausing := f.o.readRestored(t.Context(), &transition)
		assert.Equal(t, restoreOutcomeSuperseded, outcome)
		assert.False(t, pausing)
		assert.Equal(t, before, f.record(t))
	})
}

// A restart took its snapshot and could not remove the record. A pause by another
// request removes it, and must not take the sandbox for paused: it starts in a moment.
func TestRemoveSandbox_RecordLeftPausingByARestart(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	outage := &removalOutage{}
	f.refusalFixture.client.AddHook(outage)
	end, err := f.o.BeginDiskRestart(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, time.Now().Add(time.Minute))
	require.NoError(t, err)
	outage.down.Store(true)
	_, err = f.pauseForRestart(t.Context(), time.Minute)
	require.NoError(t, err)
	require.Equal(t, sandbox.StatePausing, f.record(t).State)

	outage.down.Store(false)
	pause := func() error {
		return f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
	}
	require.ErrorIs(t, pause(), SandboxRestartingError{})
	_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)

	end(t.Context())
	require.ErrorIs(t, pause(), ErrSandboxNotFound)
}
