package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/factories"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator/orchestratortest"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// restartingNode is a node whose disks grow only at a start.
type restartingNode struct {
	orchestratorgrpc.SandboxServiceClient

	mu sync.Mutex
	// pauseErr fails the pause. The node still has the run after it, unless gone is
	// set, and says so, unless listErr is set.
	pauseErr, listErr error
	gone              bool
	run               *orchestratorgrpc.RunningSandbox
	growErr, startErr error
	// held is how many starts after a failed one find the ID still taken.
	held int
	// ignoresGrow is a node that predates growing a disk at a start.
	ignoresGrow bool
	pausing     func()
	starting    func()

	pauses []*orchestratorgrpc.SandboxPauseRequest
	starts []*orchestratorgrpc.SandboxCreateRequest
}

func (n *restartingNode) ResizeDisk(context.Context, *orchestratorgrpc.SandboxResizeDiskRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxResizeDiskResponse, error) {
	st, err := status.New(codes.FailedPrecondition, "cannot grow while mounted").WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED})
	if err != nil {
		return nil, err
	}

	return nil, st.Err()
}

func (n *restartingNode) Update(context.Context, *orchestratorgrpc.SandboxUpdateRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (n *restartingNode) DiskSize(context.Context, *orchestratorgrpc.SandboxDiskSizeRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxDiskSizeResponse, error) {
	return &orchestratorgrpc.SandboxDiskSizeResponse{}, nil
}

func (n *restartingNode) List(context.Context, *emptypb.Empty, ...grpc.CallOption) (*orchestratorgrpc.SandboxListResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.gone || n.listErr != nil {
		return &orchestratorgrpc.SandboxListResponse{}, n.listErr
	}

	return &orchestratorgrpc.SandboxListResponse{Sandboxes: []*orchestratorgrpc.RunningSandbox{n.run}}, nil
}

// endedOnNode is a node's answer to a pause after which it does not have the sandbox.
func endedOnNode(t *testing.T) error {
	t.Helper()

	st, err := status.New(codes.Internal, "error snapshotting sandbox").WithDetails(&errdetails.ErrorInfo{Domain: sandboxtypes.PauseRefusalDomain, Reason: sandboxtypes.PauseEndedReason})
	require.NoError(t, err)

	return st.Err()
}

func (n *restartingNode) Pause(_ context.Context, req *orchestratorgrpc.SandboxPauseRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxPauseResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pauses = append(n.pauses, req)
	if n.pausing != nil {
		n.pausing()
	}
	if n.pauseErr != nil {
		return nil, n.pauseErr
	}

	return &orchestratorgrpc.SandboxPauseResponse{FilesystemOnly: req.GetFilesystemOnly()}, nil
}

func (n *restartingNode) Create(ctx context.Context, req *orchestratorgrpc.SandboxCreateRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxCreateResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.starts = append(n.starts, req)
	n.run.ExecutionId = req.GetSandbox().GetExecutionId()
	if n.starting != nil {
		n.starting()
	}
	switch {
	case ctx.Err() != nil:
		return nil, status.FromContextError(ctx.Err()).Err()
	case n.startErr != nil:
		return nil, n.startErr
	case n.held > 0 && len(n.starts) > 1:
		n.held--

		return nil, status.Error(codes.AlreadyExists, "already running on this node")
	case req.GrowDiskToMb == nil || n.ignoresGrow:
		return &orchestratorgrpc.SandboxCreateResponse{}, nil
	case n.growErr != nil:
		return nil, n.growErr
	}

	return &orchestratorgrpc.SandboxCreateResponse{DiskSizeMb: req.GrowDiskToMb}, nil
}

func (n *restartingNode) Delete(context.Context, *orchestratorgrpc.SandboxDeleteRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (n *restartingNode) failStarts(grow, plain error) {
	n.starting = func() {
		n.startErr = plain
		if len(n.starts) == 1 {
			n.startErr = grow
		}
	}
}

func startGrowRefusal(t *testing.T, name string) error {
	t.Helper()

	recorded, err := orchestratortest.StartGrowRefusals()
	require.NoError(t, err)
	require.Contains(t, recorded, name)

	return status.ErrorProto(recorded[name])
}

type diskRestartFixture struct {
	killFixture

	node      *restartingNode
	sandboxID string
	before    sandbox.Sandbox
}

func newDiskRestartFixture(t *testing.T, hooks ...redis.Hook) diskRestartFixture {
	t.Helper()

	return newKillFixture(t, hooks...).withDiskRestarts(t)
}

func (f killFixture) withDiskRestarts(t *testing.T) diskRestartFixture {
	t.Helper()

	client := &restartingNode{}
	before := f.runSandbox(t, client, diskFlags(t, f.teamID))
	client.run = &orchestratorgrpc.RunningSandbox{SandboxId: before.SandboxID, TeamId: before.TeamID.String(), ExecutionId: before.ExecutionID, StartTime: timestamppb.Now()}

	return diskRestartFixture{killFixture: f, node: client, sandboxID: before.SandboxID, before: before}
}

func (f diskRestartFixture) restart(ctx context.Context, executionID string) (api.SandboxDiskResize, *api.APIError) {
	return f.api.growDiskWithRestart(ctx, f.team, f.sandboxID, executionID, 2048)
}

func (f diskRestartFixture) pauseByAnother(ctx context.Context, filesystemOnly bool) *api.APIError {
	return f.api.pauseSandbox(ctx, f.teamID, f.sandboxID, pauseOptions{filesystemOnly: filesystemOnly})
}

func (f diskRestartFixture) resumeByAnother(ctx context.Context) *api.APIError {
	var starts sandboxCreator = f.api.orchestrator
	if hooked, ok := f.api.createBackendOverride.(*startHook); ok {
		starts = hooked.sandboxCreator
	}
	now := time.Now()
	_, apiErr := starts.CreateSandbox(ctx, f.sandboxID, uuid.NewString(), f.team, f.api.buildResumeSandboxData(f.sandboxID, nil, nil), now, now.Add(time.Hour), time.Hour, true, false, sandbox.CreationMetadata{})

	return apiErr
}

type startHook struct {
	sandboxCreator

	before, after func(attempt int)
	starts        int
}

func (h *startHook) CreateSandbox(
	ctx context.Context, sandboxID, executionID string, team *authtypes.Team, fetch orchestrator.SandboxDataFetcher,
	startTime, endTime time.Time, timeout time.Duration, isResume, demandFilesystemBoot bool, meta sandbox.CreationMetadata, opts ...orchestrator.CreateOption,
) (sandbox.Sandbox, *api.APIError) {
	h.starts++
	if h.after != nil {
		defer h.after(h.starts)
	}
	if h.before != nil {
		h.before(h.starts)
	}

	return h.sandboxCreator.CreateSandbox(ctx, sandboxID, executionID, team, fetch, startTime, endTime, timeout, isResume, demandFilesystemBoot, meta, opts...)
}

func (f diskRestartFixture) beforeStarts(before func(attempt int)) {
	f.api.createBackendOverride = &startHook{sandboxCreator: f.api.orchestrator, before: before}
}

func (f diskRestartFixture) put(t *testing.T) *httptest.ResponseRecorder {
	t.Helper()

	return putDisk(t, f.api, f.team, f.sandboxID, `{"diskSizeMB":2048,"allowRestart":true}`)
}

func (f diskRestartFixture) record(t *testing.T) sandbox.Sandbox {
	t.Helper()

	sbx, err := f.store.Get(t.Context(), f.teamID, f.sandboxID)
	require.NoError(t, err)

	return sbx
}

func TestPutSandboxDisk_RestartsTheSandbox(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	resp := f.put(t)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	assert.JSONEq(t, `{"diskSizeMB":2048,"restarted":true}`, resp.Body.String())

	require.Len(t, f.node.pauses, 1)
	assert.True(t, f.node.pauses[0].GetFilesystemOnly())
	require.Len(t, f.node.starts, 1)
	start := f.node.starts[0]
	assert.Equal(t, int64(2048), start.GetGrowDiskToMb())
	assert.True(t, start.GetSandbox().GetSnapshot())
	assert.Equal(t, f.node.pauses[0].GetBuildId(), start.GetSandbox().GetBuildId(), "it starts from the snapshot just taken")

	after := f.record(t)
	assert.Equal(t, sandbox.StateRunning, after.State)
	assert.Equal(t, int64(2048), after.TotalDiskSizeMB)
	assert.Equal(t, int64(1024), after.DiskContentMB)
	assert.Empty(t, after.DiskResizes)
	assert.NotEqual(t, f.before.ExecutionID, after.ExecutionID)
	assert.WithinDuration(t, f.before.EndTime, after.EndTime, 10*time.Second, "it keeps the timeout it had left")
	assert.Equal(t, f.before.Metadata, after.Metadata)
	assert.True(t, after.AutoPause)
	assert.Equal(t, f.before.VCpu, after.VCpu)

	resp = putDisk(t, f.api, f.team, f.sandboxID, `{"diskSizeMB":2048}`)
	assert.JSONEq(t, `{"diskSizeMB":2048,"restarted":false}`, resp.Body.String())
}

func TestPutSandboxDisk_RestartNeedsPermission(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	resp := putDisk(t, f.api, f.team, f.sandboxID, `{"diskSizeMB":2048}`)
	assert.Equal(t, http.StatusConflict, resp.Code)
	assert.Contains(t, resp.Body.String(), `"error_code":"disk_resize_restart_required"`)
	assert.Empty(t, f.node.pauses)
	assert.Equal(t, f.before.ExecutionID, f.record(t).ExecutionID)
}

func TestPutSandboxDisk_RestartThatFails(t *testing.T) {
	t.Parallel()

	unsupported := unsupportedPause(t)
	writesLost, err := status.New(codes.ResourceExhausted, "writes lost").WithDetails(&errdetails.ErrorInfo{Domain: sandboxtypes.PauseRefusalDomain, Reason: sandboxtypes.PauseRefusedDiskWritesLostReason})
	require.NoError(t, err)
	noAgent, err := status.New(codes.ResourceExhausted, "no answer").WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_ENVD_UNRESPONSIVE})
	require.NoError(t, err)
	poweredOff, err := noAgent.WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_GUEST_POWERED_OFF})
	require.NoError(t, err)
	busy, err := status.New(codes.ResourceExhausted, "busy").WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_CHECKPOINT_IN_PROGRESS})
	require.NoError(t, err)
	refused, err := status.New(codes.FailedPrecondition, "cannot grow").WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_SANDBOX_CREATE_REFUSED})
	require.NoError(t, err)
	noTools, noSpace := startGrowRefusal(t, "no tools"), startGrowRefusal(t, "no space")

	for _, tt := range []struct {
		name                     string
		node                     func(*restartingNode)
		wantErrorCode            string
		wantMessage              string
		wantStarts               int
		restarted, paused, ended bool
	}{
		{name: "the pause is refused", node: func(n *restartingNode) { n.pauseErr = busy.Err() }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "is being snapshotted. The sandbox runs on unchanged; send the resize again"},
		{name: "the guest cannot be paused without its memory", node: func(n *restartingNode) { n.pauseErr = unsupported }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "without its memory. The sandbox runs on unchanged\""},
		{name: "the guest agent does not answer", node: func(n *restartingNode) { n.pauseErr = noAgent.Err() }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "guest agent is not responding. The sandbox runs on unchanged; send the resize again"},
		{name: "the guest powered off", node: func(n *restartingNode) { n.pauseErr = poweredOff.Err() }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "guest powered off before the restart; send the resize again"},
		{name: "the disk lost writes", node: func(n *restartingNode) { n.pauseErr = writesLost.Err() }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "could not store every write of its disk. The sandbox runs on unchanged\""},
		{name: "the node is busy", node: func(n *restartingNode) { n.pauseErr = status.Error(codes.ResourceExhausted, "busy") }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "node is busy. The sandbox runs on unchanged; send the resize again"},
		{name: "the node refuses the larger disk", node: func(n *restartingNode) { n.growErr = refused.Err() }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "restarted with the disk size it had", wantStarts: 2, restarted: true},
		{name: "the node has no tools", node: func(n *restartingNode) { n.growErr = noTools }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "could not be grown during the restart, because the node selected for it could not run the required tools. The sandbox was restarted with the disk size it had\"", wantStarts: 2, restarted: true},
		{name: "the node has no space", node: func(n *restartingNode) { n.growErr = noSpace }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "did not grow: it was restarted with the disk size it had\"", wantStarts: 2, restarted: true},
		{name: "the node does not know the field", node: func(n *restartingNode) { n.ignoresGrow = true }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "did not confirm the larger disk", wantStarts: 1, restarted: true},
		{name: "the pause fails and ends the sandbox", node: func(n *restartingNode) { n.pauseErr, n.gone = endedOnNode(t), true }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "the sandbox is no longer available", ended: true},
		{name: "the pause fails and the sandbox runs on", node: func(n *restartingNode) { n.pauseErr = status.Error(codes.FailedPrecondition, "failed") }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "pausing the sandbox for it failed. The sandbox runs on unchanged; send the resize again"},
		{name: "the pause fails and the node does not answer", node: func(n *restartingNode) {
			n.pauseErr = status.Error(codes.Unavailable, "connection reset")
			n.listErr = n.pauseErr
		}, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "whether it still runs could not be confirmed; ask for the sandbox"},
		{name: "the pause gets no answer during a reboot of the guest", node: func(n *restartingNode) {
			n.pauseErr, n.gone = status.Error(codes.Unavailable, "connection reset"), true
		}, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "whether it still runs could not be confirmed; ask for the sandbox"},
		{name: "nothing starts", node: func(n *restartingNode) { n.startErr = refused.Err() }, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "it is paused", wantStarts: 2, paused: true},
		{name: "the node has no tools and the plain resume fails too", node: func(n *restartingNode) {
			n.failStarts(noTools, refused.Err())
		}, wantErrorCode: errCodeDiskResizeRestartFailed, wantMessage: "did not grow: it is paused with its files kept", wantStarts: 2, paused: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			tt.node(f.node)
			resp := f.put(t)
			assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), tt.wantMessage)
			if tt.wantErrorCode != "" {
				assert.Contains(t, resp.Body.String(), `"error_code":"`+tt.wantErrorCode+`"`)
			}
			// "true" would make a client restart the sandbox by itself.
			if strings.Contains(tt.wantMessage, "send the resize again") {
				assert.Empty(t, resp.Header().Get(apierrors.ShouldRetryHeader))
			} else {
				assert.Equal(t, "false", resp.Header().Get(apierrors.ShouldRetryHeader))
			}
			assert.Len(t, f.node.starts, tt.wantStarts)

			if !tt.restarted {
				assert.NotContains(t, resp.Body.String(), "was restarted")
			}

			if tt.ended || tt.paused {
				_, err := f.store.Get(t.Context(), f.teamID, f.sandboxID)
				require.ErrorIs(t, err, sandbox.ErrNotFound)
			}
			if tt.ended {
				return
			}
			if tt.paused {
				snapshot, err := f.api.snapshotCache.Get(t.Context(), f.sandboxID)
				require.NoError(t, err)
				assert.True(t, snapshotIsFilesystemOnly(snapshot.Snapshot))

				return
			}
			after := f.record(t)
			assert.Equal(t, sandbox.StateRunning, after.State)
			assert.Equal(t, int64(1024), after.TotalDiskSizeMB)
			assert.Equal(t, tt.restarted, after.ExecutionID != f.before.ExecutionID)
			if tt.restarted {
				assert.Equal(t, tt.wantStarts == 1, f.node.starts[len(f.node.starts)-1].GrowDiskToMb != nil, "the second start is a plain resume")
			}
		})
	}
}

// The snapshot of an earlier pause outlives a later pause that fails.
func TestPutSandboxDisk_FailedPauseNamesTheSnapshotThatIsLeft(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	require.Nil(t, f.pauseByAnother(t.Context(), false))
	require.Nil(t, f.resumeByAnother(t.Context()))
	f.node.pauseErr, f.node.gone = endedOnNode(t), true
	resp := f.put(t)
	assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
	assert.Contains(t, resp.Body.String(), "resume it to go back to its last snapshot")
	assert.NotContains(t, resp.Body.String(), "no longer available")
	require.Nil(t, f.resumeByAnother(t.Context()))
	assert.Equal(t, sandbox.StateRunning, f.record(t).State)
}

// The snapshot of an earlier pause does not show that the sandbox stopped. Here the
// restart's own could not be stored, and no node was asked to pause.
func TestPutSandboxDisk_PauseThatNoNodeWasAskedForKeepsTheSandbox(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	require.Nil(t, f.pauseByAnother(t.Context(), false))
	require.Nil(t, f.resumeByAnother(t.Context()))
	pauses, before := len(f.node.pauses), f.record(t)
	require.NoError(t, f.api.sqlcDB.TestsRawSQL(t.Context(), `ALTER TABLE public.snapshots ADD CONSTRAINT no_more CHECK (false) NOT VALID`))

	resp := f.put(t)
	assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
	assert.Contains(t, resp.Body.String(), "pausing the sandbox for it failed. The sandbox runs on unchanged; send the resize again")
	assert.NotContains(t, resp.Body.String(), "last snapshot")
	assert.Len(t, f.node.pauses, pauses)
	after := f.record(t)
	assert.Equal(t, sandbox.StateRunning, after.State)
	assert.Equal(t, before.ExecutionID, after.ExecutionID)
}

// The node can have started the sandbox and its answer be lost. No record says so.
func TestPutSandboxDisk_LostAnswerOfAStartIsNotCalledPaused(t *testing.T) {
	t.Parallel()

	refused, err := status.New(codes.FailedPrecondition, "no").WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_SANDBOX_CREATE_REFUSED})
	require.NoError(t, err)
	lost := status.Error(codes.Unavailable, "connection reset")

	for name, answers := range map[string][2]error{
		"of the start with the larger disk": {lost, refused.Err()},
		"of the plain resume":               {refused.Err(), lost},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			f.beforeStarts(func(attempt int) { f.node.startErr = answers[min(attempt, 2)-1] })
			resp := f.put(t)
			assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), "could not be confirmed")
			assert.NotContains(t, resp.Body.String(), "it is paused")
			_, err := f.store.Get(t.Context(), f.teamID, f.sandboxID)
			require.ErrorIs(t, err, sandbox.ErrNotFound)
		})
	}
}

func TestPutSandboxDisk_PlainResumeWaitsForTheFailedStartToBeCleanedUp(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.node.growErr, f.node.held = status.Error(codes.Internal, "no"), 2
	resp := f.put(t)
	assert.Contains(t, resp.Body.String(), "restarted with the disk size it had")
	assert.Len(t, f.node.starts, 4)
	assert.Equal(t, sandbox.StateRunning, f.record(t).State)
}

// The cache may still hold the snapshot before the restart's.
func TestPutSandboxDisk_RestartReadsItsSnapshotFromTheDatabase(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.beforeStarts(func(int) {
		older, err := json.Marshal(snapshotcache.SnapshotInfo{EnvBuild: queries.EnvBuild{ID: uuid.New()}, Format: snapshotcache.SnapshotInfoFormat}) //nolint:musttag // Snapshot rows use their Go field names in the shared cache format.
		assert.NoError(t, err)
		assert.NoError(t, f.api.redisClient.Set(t.Context(), testSnapshotKeyPrefix+f.sandboxID, older, time.Minute).Err())
	})
	resp := f.put(t)
	assert.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	assert.Len(t, f.node.starts, 1)
}

type waitingResume struct {
	resumeWaitOrchestrator

	waiting func()
}

func (w waitingResume) WaitForStateChange(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	w.waiting()

	return w.resumeWaitOrchestrator.WaitForStateChange(ctx, teamID, sandboxID)
}

// A resume that waited for the restart's pause finds the sandbox paused when no
// start of the restart works.
func TestPutSandboxDisk_ResumeDuringTheRestartIsNotToldItRuns(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.node.startErr = status.Error(codes.Internal, "no")
	resumed := make(chan *api.APIError, 1)
	waiting := make(chan struct{})
	f.api.resumeBackendOverride = waitingResume{resumeWaitOrchestrator: f.api.orchestrator, waiting: sync.OnceFunc(func() { close(waiting) })}
	f.node.pausing = func() {
		go func() {
			_, apiErr := f.api.resumeSandbox(t.Context(), f.team, f.sandboxID, resumeSandboxParams{})
			resumed <- apiErr
		}()
		<-waiting
	}
	resp := f.put(t)
	assert.NotEqual(t, http.StatusOK, resp.Code)
	apiErr := <-resumed
	require.NotNil(t, apiErr)
	assert.NotErrorIs(t, apiErr.Err, sandboxes.ErrAlreadyRunning)
}

func TestDiskRestartPauseError_OfADeletedSandbox(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	restart := &orchestrator.DiskRestart{ExecutionID: f.before.ExecutionID}
	superseded := &api.APIError{Code: http.StatusConflict, Err: orchestrator.ErrExecutionChanged}
	assert.Equal(t, http.StatusConflict, f.api.diskRestartPauseError(t.Context(), f.team, f.sandboxID, restart, nil, superseded).Code)
	require.Nil(t, f.api.killSandbox(t.Context(), f.teamID, f.sandboxID))
	assert.Equal(t, http.StatusNotFound, f.api.diskRestartPauseError(t.Context(), f.team, f.sandboxID, restart, nil, superseded).Code)

	restart.Begun = true
	refusing := &APIStore{pauseBackendOverride: pauseBackendStub{err: orchestrator.ErrSandboxDeleted}}
	refused := refusing.pauseSandbox(t.Context(), f.teamID, f.sandboxID, pauseOptions{filesystemOnly: true})
	assert.Equal(t, http.StatusNotFound, f.api.diskRestartPauseError(t.Context(), f.team, f.sandboxID, restart, nil, refused).Code)
}

type failingDB struct {
	queries.DBTX

	reads atomic.Int32
}

func (db *failingDB) QueryRow(context.Context, string, ...any) pgx.Row {
	db.reads.Add(1)

	return failingRow{}
}

type failingRow struct{}

func (failingRow) Scan(...any) error { return errors.New("no answer") }

// The refusal says that the sandbox is gone. A look for a snapshot of it could only
// replace that answer.
func TestPutSandboxDisk_RestartOfASandboxInADeletedProject(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.api.orchestrator.RefuseSavesIntoDeletedForTest(f.before.ClusterID)
	require.NoError(t, f.db.SqlcClient.MarkProjectDeleted(t.Context(), queries.MarkProjectDeletedParams{ProjectID: f.teamID, BlockedReason: "deleted"}))
	_, err := f.db.SqlcClient.SoftDeleteProjectEnvironments(t.Context(), f.teamID)
	require.NoError(t, err)
	lookups := &failingDB{}
	f.api.snapshotCache = snapshotcache.NewSnapshotCache(&sqlcdb.Client{Queries: queries.New(lookups)}, f.api.redisClient)

	resp := f.put(t)
	assert.Equal(t, http.StatusNotFound, resp.Code, resp.Body.String())
	assert.Zero(t, lookups.reads.Load())
	assert.Empty(t, f.node.pauses)
	_, err = f.store.Get(t.Context(), f.teamID, f.sandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)
}

func TestPauseLeftItRunning_WhenTheTimeRanOutBeforeTheNodeWasAsked(t *testing.T) {
	t.Parallel()

	reason, passes, ok := pauseLeftItRunning(fmt.Errorf("%w: %w", orchestrator.ErrDiskRestartNotPaused, orchestrator.ErrDiskRestartTooLate))
	assert.True(t, ok)
	assert.True(t, passes)
	assert.Equal(t, "too little time was left for the restart", reason)
}

// The host's disk has the size and the guest's filesystem does not. No restart
// that did not finish it may make the API forget that.
func TestPutSandboxDisk_FailedRestartKeepsAnUnfinishedResize(t *testing.T) {
	t.Parallel()

	for name, node := range map[string]func(*restartingNode){
		"the start with the larger disk fails": func(n *restartingNode) { n.growErr = status.Error(codes.Internal, "no") },
		"the node ignores the size":            func(n *restartingNode) { n.ignoresGrow = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			node(f.node)
			unfinished := []sandbox.DiskResize{{SizeMB: 2048}}
			_, err := f.store.Update(t.Context(), f.teamID, f.sandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
				sbx.TotalDiskSizeMB, sbx.DiskResizes = 2048, unfinished

				return sbx, nil
			})
			require.NoError(t, err)

			resp := f.put(t)
			assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
			after := f.record(t)
			assert.NotEqual(t, f.before.ExecutionID, after.ExecutionID)
			assert.Equal(t, unfinished, after.DiskResizes)

			f.node.growErr, f.node.ignoresGrow = nil, false
			resp = f.put(t)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			assert.Empty(t, f.record(t).DiskResizes, "the repeat finishes it")
		})
	}
}

func TestPutSandboxDisk_RestartLeavesAnothersPauseAlone(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	pausing := make(chan struct{})
	f.node.pausing = func() {
		close(pausing)
		time.Sleep(200 * time.Millisecond)
	}
	other := make(chan *api.APIError, 1)
	go func() { other <- f.pauseByAnother(t.Context(), true) }()
	<-pausing
	_, apiErr := f.restart(t.Context(), f.before.ExecutionID)
	require.Nil(t, <-other)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusConflict, apiErr.Code)
	assert.Equal(t, orchestrator.ErrCodeSandboxNotRunning, apiErr.ErrorCode)
	assert.Len(t, f.node.pauses, 1)
	assert.Empty(t, f.node.starts, "the sandbox stays paused")
}

// A pause that found the restart's own under way asked for a sandbox that stays
// paused, and this one is about to run again.
func TestPutSandboxDisk_PauseThatJoinsTheRestartIsNotASuccess(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	joined := make(chan *api.APIError, 1)
	underWay := make(chan struct{})
	f.storage.joined = sync.OnceFunc(func() { close(underWay) })
	f.node.pausing = func() {
		go func() { joined <- f.pauseByAnother(t.Context(), false) }()
		<-underWay
	}
	resp := f.put(t)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	apiErr := <-joined
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
	assert.Contains(t, apiErr.ClientMsg, "please retry")
	assert.Len(t, f.node.pauses, 1)

	f.node.pausing = nil
	require.Nil(t, f.pauseByAnother(t.Context(), false), "the retry pauses the new run")
}

func (f diskRestartFixture) postPause(t *testing.T, team *authtypes.Team) *httptest.ResponseRecorder {
	t.Helper()

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+f.sandboxID+"/pause", nil)
	auth.SetTeamInfoForTest(t, c, team)
	f.api.PostSandboxesSandboxIDPause(c, f.sandboxID)
	c.Writer.WriteHeaderNow()

	return recorder
}

// Released SDKs take a pause 409 for a sandbox that is already paused, and send a
// pause again after a 503.
func TestPutSandboxDisk_PauseDuringTheRestartIsToldToRetry(t *testing.T) {
	t.Parallel()

	refused := func(t *testing.T, resp *httptest.ResponseRecorder) {
		t.Helper()

		assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
		assert.Contains(t, resp.Body.String(), "please retry")
	}

	t.Run("joining its pause", func(t *testing.T) {
		t.Parallel()

		f := newDiskRestartFixture(t)
		joined := make(chan *httptest.ResponseRecorder, 1)
		underWay := make(chan struct{})
		f.storage.joined = sync.OnceFunc(func() { close(underWay) })
		f.node.pausing = func() {
			go func() { joined <- f.postPause(t, f.team) }()
			<-underWay
		}
		resp := f.put(t)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		refused(t, <-joined)
	})

	t.Run("before each of its starts", func(t *testing.T) {
		t.Parallel()

		f := newDiskRestartFixture(t)
		f.node.growErr = status.Error(codes.Internal, "no")
		var answers []*httptest.ResponseRecorder
		f.beforeStarts(func(int) { answers = append(answers, f.postPause(t, f.team)) })
		f.put(t)
		require.Len(t, answers, 2)
		for _, resp := range answers {
			refused(t, resp)
			assert.Equal(t, "5", resp.Header().Get("Retry-After"))
		}
		assert.Len(t, f.node.pauses, 1)

		assert.Equal(t, http.StatusNoContent, f.postPause(t, f.team).Code, "the retry pauses the new run")
		assert.Len(t, f.node.pauses, 2)
		assert.Equal(t, http.StatusConflict, f.postPause(t, f.team).Code, "it is paused now")
	})

	t.Run("from another team it finds nothing", func(t *testing.T) {
		t.Parallel()

		f := newDiskRestartFixture(t)
		other := &authtypes.Team{Team: &dbtypes.Team{ID: uuid.New(), Slug: "other"}, Limits: f.team.Limits}
		var answer *httptest.ResponseRecorder
		f.beforeStarts(func(int) { answer = f.postPause(t, other) })
		f.put(t)
		require.NotNil(t, answer)
		assert.Equal(t, http.StatusNotFound, answer.Code, answer.Body.String())
	})

	t.Run("not once it left the sandbox paused", func(t *testing.T) {
		t.Parallel()

		f := newDiskRestartFixture(t)
		f.node.startErr = status.Error(codes.Internal, "no")
		f.put(t)
		assert.Equal(t, http.StatusConflict, f.postPause(t, f.team).Code)
	})
}

// markReads runs around the reads of a sandbox's restart mark, which only pauses do.
type markReads struct {
	count  atomic.Int32
	before func(read int32) error
	after  func(read int32)
}

func (h *markReads) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *markReads) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if name := cmd.Name(); (name != "get" && name != "exists") || !strings.Contains(fmt.Sprint(cmd.Args()...), "sandbox:restarting") {
			return next(ctx, cmd)
		}
		read := h.count.Add(1)
		if h.before != nil {
			if err := h.before(read); err != nil {
				cmd.SetErr(err)

				return err
			}
		}
		err := next(ctx, cmd)
		if h.after != nil {
			h.after(read)
		}

		return err
	}
}

func (h *markReads) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// The pause misses the record of the first restart and reads the mark only after that
// one ended. The second restart has the sandbox off the record when the pause looks again.
func TestPutSandboxDisk_PauseAcrossTwoRestartsIsToldToRetry(t *testing.T) {
	t.Parallel()

	for name, secondEnds := range map[string]bool{
		"the second one is under way at the last look": false,
		"the second one ended before the last look":    true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			reads := &markReads{}
			f := newDiskRestartFixture(t, reads)
			answer := make(chan *httptest.ResponseRecorder, 1)
			missed, firstEnded, firstRead := make(chan struct{}), make(chan struct{}), make(chan struct{})
			secondPaused, finishSecond, secondEnded := make(chan struct{}), make(chan struct{}), make(chan struct{})
			reads.before = func(read int32) error {
				switch {
				case read == 1:
					close(missed)
					<-firstEnded
				case read == 2 && secondEnds:
					close(finishSecond)
					<-secondEnded
				}

				return nil
			}
			reads.after = func(read int32) {
				if read == 1 {
					close(firstRead)
					<-secondPaused
				}
			}
			var paused *httptest.ResponseRecorder
			f.beforeStarts(func(start int) {
				if start == 1 {
					go func() { answer <- f.postPause(t, f.team) }()
					<-missed

					return
				}
				close(secondPaused)
				select {
				case <-finishSecond:
				case paused = <-answer:
				}
			})

			resp := f.put(t)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			close(firstEnded)
			<-firstRead
			resp = putDisk(t, f.api, f.team, f.sandboxID, `{"diskSizeMB":4096,"allowRestart":true}`)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			close(secondEnded)
			if paused == nil {
				paused = <-answer
			}
			assert.Equal(t, http.StatusServiceUnavailable, paused.Code, paused.Body.String())
			assert.Contains(t, paused.Body.String(), "please retry")
			assert.Len(t, f.node.pauses, 2, "only those of the restarts")
			assert.Equal(t, http.StatusNoContent, f.postPause(t, f.team).Code, "the retry pauses the new run")
		})
	}
}

func TestPostSandboxPause_RestartThatCannotBeReadIsToldToRetry(t *testing.T) {
	t.Parallel()

	for name, failOnce := range map[string]func(diskRestartFixture, *markReads){
		"the mark": func(_ diskRestartFixture, reads *markReads) {
			reads.before = func(read int32) error {
				if read == 1 {
					return errors.New("connection reset")
				}

				return nil
			}
		},
		"the record": func(f diskRestartFixture, _ *markReads) { f.storage.failGet.Store(true) },
		"the mark again": func(_ diskRestartFixture, reads *markReads) {
			reads.before = func(read int32) error {
				if read == 2 {
					return errors.New("connection reset")
				}

				return nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			reads := &markReads{}
			f := newDiskRestartFixture(t, reads)
			require.Equal(t, http.StatusNoContent, f.postPause(t, f.team).Code)
			failOnce(f, reads)
			resp := f.postPause(t, f.team)
			assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), "please retry")
			assert.Empty(t, resp.Header().Get("Should-Retry"))
			assert.Equal(t, http.StatusConflict, f.postPause(t, f.team).Code, "it is paused")
		})
	}
}

// lostBegins loses the answers of the first calls that set a restart mark.
type lostBegins struct {
	left atomic.Int32
}

func (h *lostBegins) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *lostBegins) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		args := fmt.Sprint(cmd.Args()...)
		if err != nil || !strings.Contains(args, "sandbox:restarting") || !strings.HasPrefix(cmd.Name(), "eval") || strings.Contains(args, "ended:") || h.left.Add(-1) < 0 {
			return err
		}
		err = errors.New("connection reset")
		cmd.SetErr(err)

		return err
	}
}

func (h *lostBegins) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestPutSandboxDisk_LostAnswerAboutItsOwnMarkIsNotAnotherRestart(t *testing.T) {
	t.Parallel()

	lost := &lostBegins{}
	f := newDiskRestartFixture(t, lost)
	lost.left.Store(1)
	resp := f.put(t)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	assert.Negative(t, lost.left.Load(), "an answer was lost")
}

func TestBeginDiskRestart_GivesUpItsMark(t *testing.T) {
	t.Parallel()

	lost := &lostBegins{}
	f := newDiskRestartFixture(t, lost)
	lost.left.Store(1000)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_, err := f.api.orchestrator.BeginDiskRestart(ctx, f.teamID, f.sandboxID, time.Now().Add(time.Minute))
	require.Error(t, err)
	require.Less(t, lost.left.Load(), int32(1000), "an answer was lost")
	mark, err := f.api.snapshotCache.LastRestart(t.Context(), f.teamID, f.sandboxID)
	require.NoError(t, err)
	assert.False(t, mark.UnderWay())
	assert.NotEmpty(t, mark)
}

func TestPutSandboxDisk_PauseOverTheRateLimit(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.api.pauseLimiter = newPauseLimiter(t, f.api.redisClient, map[string]int{"limit": 1, "period_s": 60})
	require.Nil(t, f.pauseByAnother(t.Context(), false))
	require.Nil(t, f.resumeByAnother(t.Context()))
	before := f.record(t)

	resp := f.put(t)
	assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
	assert.Contains(t, resp.Body.String(), errCodeDiskResizeRestartFailed)
	assert.Contains(t, resp.Body.String(), "paused too often in a short time. The sandbox runs on unchanged; send the resize again")
	assert.NotEmpty(t, resp.Header().Get("Retry-After"))
	assert.Equal(t, before.ExecutionID, f.record(t).ExecutionID)
	assert.Len(t, f.node.pauses, 1, "only the other request's")
}

// The last look at the mark begins in time, and its reply comes after the time is over.
func TestPostSandboxPause_LateReplyAboutARestartIsNotWaitedFor(t *testing.T) {
	t.Parallel()

	server, ok := redis_utils.SetupContainerInstance(t).(*redis.Client)
	require.True(t, ok)
	client, closeAll, err := factories.NewRedisClientWithDeadlines(t.Context(), factories.RedisConfig{RedisURL: server.Options().Addr})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, closeAll()) })
	f := newKillFixtureOn(t, client).withDiskRestarts(t)
	require.Equal(t, http.StatusNoContent, f.postPause(t, f.team).Code)

	var deadline time.Time
	f.storage.got = func(ctx context.Context) {
		deadline, ok = ctx.Deadline()
		if !assert.True(t, ok) {
			return
		}
		time.Sleep(time.Until(deadline) - 500*time.Millisecond)
		assert.NoError(t, server.Do(ctx, "CLIENT", "PAUSE", 2500, "ALL").Err())
	}
	resp := f.postPause(t, f.team)
	assert.Less(t, time.Since(deadline), time.Second)
	assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
	assert.Contains(t, resp.Body.String(), "please retry")

	f.storage.got = nil
	require.Eventually(t, func() bool { return server.Ping(t.Context()).Err() == nil }, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, http.StatusConflict, f.postPause(t, f.team).Code, "it is paused")
}

// Another request pauses and resumes the sandbox before the restart begins. That
// run is not the one whose node asked for the restart.
func TestPutSandboxDisk_RestartLeavesALaterRunAlone(t *testing.T) {
	t.Parallel()

	for name, limit := range map[string]any{"without a pause rate limit": nil, "with one": map[string]int{"limit": 5, "period_s": 60}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			if limit != nil {
				f.api.pauseLimiter = newPauseLimiter(t, f.api.redisClient, limit)
			}
			require.Nil(t, f.pauseByAnother(t.Context(), false))
			require.Nil(t, f.resumeByAnother(t.Context()))
			_, apiErr := f.restart(t.Context(), f.before.ExecutionID)
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusConflict, apiErr.Code)
			assert.Equal(t, orchestrator.ErrCodeStartInFlight, apiErr.ErrorCode)
			assert.Len(t, f.node.pauses, 1, "only the other request's")
			assert.Len(t, f.node.starts, 1, "only the other request's")
		})
	}
}

type readHook struct {
	pauseOrchestrator

	before func()
}

func (h *readHook) GetSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandbox.Sandbox, error) {
	if before := h.before; before != nil {
		h.before = nil
		before()
	}

	return h.pauseOrchestrator.GetSandbox(ctx, teamID, sandboxID)
}

func TestPutSandboxDisk_LaterRunBetweenTheAnswerAndTheRestart(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.api.pauseLimiter = newPauseLimiter(t, f.api.redisClient, map[string]int{"limit": 5, "period_s": 60})
	f.api.pauseBackendOverride = &readHook{pauseOrchestrator: f.api.orchestrator, before: func() {
		assert.Nil(t, f.pauseByAnother(t.Context(), false))
		assert.Nil(t, f.resumeByAnother(t.Context()))
	}}
	resp := f.put(t)
	assert.Equal(t, http.StatusConflict, resp.Code, resp.Body.String())
	assert.Len(t, f.node.pauses, 1, "only the other request's")
	assert.Len(t, f.node.starts, 1, "only the other request's")
}

// The disk grew between the node's answer and the restart: in the same run, or by
// another request's restart. Neither run is stopped again.
func TestPutSandboxDisk_RestartNotNeededAnyMore(t *testing.T) {
	t.Parallel()

	for name, grow := range map[string]func(*testing.T, diskRestartFixture){
		"grown in the same run": func(t *testing.T, f diskRestartFixture) {
			t.Helper()

			_, err := f.store.Update(t.Context(), f.teamID, f.sandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
				sbx.TotalDiskSizeMB = 4096

				return sbx, nil
			})
			require.NoError(t, err)
		},
		"grown by another restart": func(t *testing.T, f diskRestartFixture) {
			t.Helper()

			_, apiErr := f.api.growDiskWithRestart(t.Context(), f.team, f.sandboxID, f.before.ExecutionID, 4096)
			require.Nil(t, apiErr)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			grow(t, f)
			run, pauses, starts := f.record(t).ExecutionID, len(f.node.pauses), len(f.node.starts)
			resized, apiErr := f.restart(t.Context(), f.before.ExecutionID)
			require.Nil(t, apiErr)
			assert.Equal(t, api.SandboxDiskResize{DiskSizeMB: 4096}, resized)
			assert.Len(t, f.node.pauses, pauses)
			assert.Len(t, f.node.starts, starts)
			after := f.record(t)
			assert.Equal(t, run, after.ExecutionID)
			assert.Equal(t, sandbox.StateRunning, after.State)
			assert.WithinDuration(t, f.before.EndTime, after.EndTime, 10*time.Second)
		})
	}
}

// Between the restart's own pause and its start, other requests resume the
// sandbox and pause it again. That snapshot is theirs, whatever it holds.
func TestPutSandboxDisk_RestartLeavesALaterPauseAlone(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		attempt        int
		filesystemOnly bool
		grownMB        int64
	}{
		"with its memory":                               {attempt: 1},
		"without its memory":                            {attempt: 1, filesystemOnly: true},
		"with its memory and a larger disk":             {attempt: 1, grownMB: 4096},
		"before the plain resume, without its memory":   {attempt: 2, filesystemOnly: true},
		"before the plain resume, with its memory kept": {attempt: 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			f.node.growErr = status.Error(codes.Internal, "no")
			f.beforeStarts(func(attempt int) {
				if attempt != tt.attempt {
					return
				}
				assert.Nil(t, f.resumeByAnother(t.Context()))
				if tt.grownMB > 0 {
					_, err := f.store.Update(t.Context(), f.teamID, f.sandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
						sbx.TotalDiskSizeMB = tt.grownMB

						return sbx, nil
					})
					require.NoError(t, err)
				}
				assert.Nil(t, f.pauseByAnother(t.Context(), tt.filesystemOnly))
			})
			resp := f.put(t)
			assert.Equal(t, http.StatusConflict, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), orchestrator.ErrCodeSandboxNotRunning)
			assert.Len(t, f.node.starts, tt.attempt, "no start of the restart after the other request's")
			_, err := f.store.Get(t.Context(), f.teamID, f.sandboxID)
			require.ErrorIs(t, err, sandbox.ErrNotFound)
		})
	}
}

// Another request's start is under way when the restart falls back to a plain
// resume. The sandbox is neither the restart's nor known to be paused.
func TestPutSandboxDisk_RestartDoesNotJoinAnothersStart(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.node.growErr = status.Error(codes.Internal, "no")
	starting, proceed := make(chan struct{}), make(chan struct{})
	other := make(chan *api.APIError, 1)
	f.beforeStarts(func(attempt int) {
		if attempt != 2 {
			return
		}
		f.node.starting = func() {
			close(starting)
			<-proceed
		}
		go func() { other <- f.resumeByAnother(t.Context()) }()
		<-starting
	})
	resp := f.put(t)
	close(proceed)
	require.Nil(t, <-other)
	assert.Equal(t, http.StatusConflict, resp.Code, resp.Body.String())
	assert.Contains(t, resp.Body.String(), orchestrator.ErrCodeStartInFlight)
	assert.NotContains(t, resp.Body.String(), "paused")
	assert.Equal(t, sandbox.StateRunning, f.record(t).State)
}

// A start can fail for its caller and still leave a sandbox running.
func TestPutSandboxDisk_RestartSaysWhenItCannotTellTheState(t *testing.T) {
	t.Parallel()

	noAnswer := status.Error(codes.Internal, "no answer")
	for name, growErr := range map[string]error{"no answer": noAnswer, "no tools": startGrowRefusal(t, "no tools")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			f.node.failStarts(growErr, noAnswer)
			unknown := f.before
			unknown.ExecutionID = uuid.NewString()
			f.beforeStarts(func(attempt int) {
				if attempt == 2 {
					f.api.pauseBackendOverride = runningAgain{pauseOrchestrator: f.api.orchestrator, sbx: unknown}
				}
			})
			resp := f.put(t)
			assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), errCodeDiskResizeRestartFailed)
			assert.Contains(t, resp.Body.String(), "could not be confirmed")
			assert.NotContains(t, resp.Body.String(), "it is paused")
			assert.NotContains(t, resp.Body.String(), "was restarted")
		})
	}
}

type runningAgain struct {
	pauseOrchestrator

	sbx sandbox.Sandbox
}

func (r runningAgain) GetSandbox(context.Context, uuid.UUID, string) (sandbox.Sandbox, error) {
	return r.sbx, nil
}

// The timeout is the one in force when the pause begins, not when the node asked
// for the restart.
func TestPutSandboxDisk_RestartKeepsATimeoutSetBeforeItsPause(t *testing.T) {
	t.Parallel()

	for name, timeout := range map[string]time.Duration{"longer": 50 * time.Minute, "shorter": 5 * time.Minute} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRestartFixture(t)
			_, apiErr := f.api.orchestrator.KeepAliveFor(t.Context(), f.teamID, f.sandboxID, timeout, true)
			require.Nil(t, apiErr)
			before := f.record(t)
			require.WithinDuration(t, time.Now().Add(timeout), before.EndTime, time.Minute)
			_, apiErr = f.restart(t.Context(), f.before.ExecutionID)
			require.Nil(t, apiErr)
			assert.WithinDuration(t, before.EndTime, f.record(t).EndTime, 10*time.Second)
		})
	}
}

// The restart gives up the team's place for the time of the pause, and another
// sandbox can take it.
func TestPutSandboxDisk_RestartWhoseSlotIsTaken(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.team.Limits.SandboxConcurrency = 1
	f.beforeStarts(func(attempt int) {
		if attempt > 1 {
			return
		}
		other := f.before
		other.SandboxID, other.ExecutionID = "i"+id.Generate(), uuid.NewString()
		assert.NoError(t, f.store.Add(t.Context(), other, nil))
	})
	resp := f.put(t)
	assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
	assert.Contains(t, resp.Body.String(), "it is paused with its files kept")
	assert.Empty(t, f.node.starts)
	snapshot, err := f.api.snapshotCache.Get(t.Context(), f.sandboxID)
	require.NoError(t, err)
	assert.Equal(t, f.node.pauses[0].GetBuildId(), snapshot.EnvBuild.ID.String())
}

// The host's disk reached a larger size than this request's, and the guest's
// filesystem did not follow.
func TestPutSandboxDisk_SmallerRestartFinishesALargerResize(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	_, err := f.store.Update(t.Context(), f.teamID, f.sandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
		sbx.TotalDiskSizeMB, sbx.DiskResizes = 4096, []sandbox.DiskResize{{SizeMB: 4096}}

		return sbx, nil
	})
	require.NoError(t, err)

	f.node.ignoresGrow = true
	_, apiErr := f.restart(t.Context(), f.before.ExecutionID)
	require.NotNil(t, apiErr, "the filesystem is still the old one")
	assert.Equal(t, errCodeDiskResizeRestartFailed, apiErr.ErrorCode)

	f.node.ignoresGrow = false
	resized, apiErr := f.restart(t.Context(), f.record(t).ExecutionID)
	require.Nil(t, apiErr)
	assert.Equal(t, api.SandboxDiskResize{DiskSizeMB: 4096, Restarted: true}, resized)
	assert.Equal(t, int64(4096), f.node.starts[len(f.node.starts)-1].GetGrowDiskToMb())
	assert.Empty(t, f.record(t).DiskResizes)
}

func TestPutSandboxDisk_DeletedDuringItsRestart(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.beforeStarts(func(int) { assert.Nil(t, f.api.killSandbox(t.Context(), f.teamID, f.sandboxID)) })
	resp := f.put(t)
	assert.Equal(t, http.StatusNotFound, resp.Code, resp.Body.String())
	assert.Empty(t, f.node.starts)
}

func TestPutSandboxDisk_RestartNeedsTime(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), diskRestartMinRequestTime-time.Second)
	defer cancel()
	_, apiErr := f.restart(ctx, f.before.ExecutionID)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
	assert.Empty(t, f.node.pauses)
}

// A checkpoint holds the sandbox for longer than the restart waits.
func TestPutSandboxDisk_RestartWaitsBriefly(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	_, _, finish, err := f.store.StartRemoving(t.Context(), f.teamID, f.sandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionSnapshot})
	require.NoError(t, err)
	begun := time.Now()
	_, apiErr := f.restart(t.Context(), f.before.ExecutionID)
	assert.InDelta(t, diskRestartWaitTimeout.Seconds(), time.Since(begun).Seconds(), 3)
	finish(t.Context(), nil)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
	assert.Contains(t, apiErr.ClientMsg, "busy with another operation")
	assert.Empty(t, f.node.pauses)
	after := f.record(t)
	assert.Equal(t, sandbox.StateRunning, after.State)
	assert.Equal(t, f.before.ExecutionID, after.ExecutionID)
}

// The slowest restart: each start uses all its time, and then all it has to end in.
func TestRestartTimeouts_StayWithinTheBudget(t *testing.T) {
	t.Parallel()

	const end = orchestrator.DiskRestartStartEnd
	grown := 0
	for left := orchestrator.DiskRestartStartReserve; left <= diskRestartBudget; left += time.Second {
		after := left
		if timeout := grownStartTimeout(left); timeout > 0 {
			grown++
			after -= timeout + end
		}
		plain := plainResumeTimeout(after)
		assert.GreaterOrEqual(t, plain, 20*time.Second, "%s left", left)
		assert.LessOrEqual(t, plain+end, after, "%s left", left)
	}
	assert.NotZero(t, grown)
	assert.Equal(t, diskRestartStartTimeout, grownStartTimeout(diskRestartBudget))
}

// A restart can run for longer than the server gives other requests to answer.
func TestPutSandboxDisk_AnswerOfASlowRestartReachesTheCaller(t *testing.T) {
	t.Parallel()

	const writeTimeout = time.Second
	f := newDiskRestartFixture(t)
	f.node.pausing = func() { time.Sleep(writeTimeout + 500*time.Millisecond) }
	router := gin.New()
	router.PUT("/", func(c *gin.Context) {
		auth.SetTeamInfoForTest(t, c, f.team)
		f.api.PutSandboxesSandboxIDDisk(c, f.sandboxID)
	})
	server := httptest.NewUnstartedServer(router)
	server.Config.WriteTimeout = writeTimeout
	server.Start()
	defer server.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, server.URL, strings.NewReader(`{"diskSizeMB":2048,"allowRestart":true}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.JSONEq(t, `{"diskSizeMB":2048,"restarted":true}`, string(body))
}

// The caller leaves during the pause. The sandbox must not stay paused for it.
func TestPutSandboxDisk_RestartOutlivesItsCaller(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	f.node.pausing = cancel
	resized, apiErr := f.restart(ctx, f.before.ExecutionID)
	require.Nil(t, apiErr)
	assert.Equal(t, api.SandboxDiskResize{DiskSizeMB: 2048, Restarted: true}, resized)
	assert.Equal(t, int64(2048), f.record(t).TotalDiskSizeMB)

	pauses := len(f.node.pauses)
	_, apiErr = f.api.growDiskWithRestart(ctx, f.team, f.sandboxID, f.record(t).ExecutionID, 4096)
	require.NotNil(t, apiErr)
	assert.Len(t, f.node.pauses, pauses)
}

// Held in the start, which the pause's own registration with the drain no longer
// covers.
func TestPutSandboxDisk_RestartAndTheDrain(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	starting, proceed := make(chan struct{}), make(chan struct{})
	f.node.starting = func() {
		close(starting)
		<-proceed
	}
	answered := make(chan int, 1)
	go func() { answered <- f.put(t).Code }()
	<-starting

	drained := make(chan error, 1)
	go func() { drained <- f.api.orchestrator.Drain(t.Context()) }()
	select {
	case <-drained:
		require.Fail(t, "the drain returned while the sandbox was being restarted")
	case <-time.After(200 * time.Millisecond):
	}
	close(proceed)
	require.NoError(t, <-drained)
	assert.Equal(t, http.StatusOK, <-answered)
	assert.Equal(t, int64(2048), f.record(t).TotalDiskSizeMB)

	_, apiErr := f.api.growDiskWithRestart(t.Context(), f.team, f.sandboxID, f.record(t).ExecutionID, 4096)
	require.NotNil(t, apiErr)
	assert.ErrorIs(t, apiErr.Err, orchestrator.ErrDraining)
}

// The entry's writer read the snapshot before the restart's, and stalls. The
// restart does not begin, or a resume by another request could start from what
// that writer stores.
func TestPutSandboxDisk_RestartWaitsForTheCachedSnapshotFirst(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	require.Nil(t, f.pauseByAnother(t.Context(), false))
	require.Nil(t, f.resumeByAnother(t.Context()))
	older, err := f.api.snapshotCache.Get(t.Context(), f.sandboxID)
	require.NoError(t, err)
	run := f.record(t).ExecutionID

	stale, err := f.api.redisClient.Get(t.Context(), testSnapshotKeyPrefix+f.sandboxID).Bytes()
	require.NoError(t, err)
	lock := redis_utils.GetLockKey(testSnapshotKeyPrefix + f.sandboxID)
	require.NoError(t, f.api.redisClient.Set(t.Context(), lock, "a stalled writer", time.Minute).Err())
	begun := time.Now()
	_, apiErr := f.restart(t.Context(), run)
	require.NotNil(t, apiErr)
	assert.InDelta(t, diskRestartWaitTimeout.Seconds(), time.Since(begun).Seconds(), 3)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
	assert.Contains(t, apiErr.ClientMsg, "busy with another operation")
	assert.Len(t, f.node.pauses, 1, "only the other request's")
	assert.Equal(t, run, f.record(t).ExecutionID)
	assert.Equal(t, sandbox.StateRunning, f.record(t).State)

	go func() {
		time.Sleep(500 * time.Millisecond)
		f.api.redisClient.Set(t.Context(), testSnapshotKeyPrefix+f.sandboxID, stale, time.Minute)
		f.api.redisClient.Del(t.Context(), lock)
	}()
	f.beforeStarts(func(attempt int) {
		if attempt == 1 {
			assert.Nil(t, f.resumeByAnother(t.Context()))
		}
	})
	_, apiErr = f.restart(t.Context(), run)
	require.NotNil(t, apiErr, "the other request's resume came first")
	require.Len(t, f.node.pauses, 2)
	require.Len(t, f.node.starts, 2)
	resumed := f.node.starts[1].GetSandbox().GetBuildId()
	assert.Equal(t, f.node.pauses[1].GetBuildId(), resumed)
	assert.NotEqual(t, older.EnvBuild.ID.String(), resumed)
}

type failingCache struct {
	command atomic.Value
}

func (h *failingCache) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *failingCache) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *failingCache) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if len(cmd.Args()) > 1 && strings.Contains(fmt.Sprint(cmd.Args()[1]), testSnapshotKeyPrefix) && cmd.Name() == h.command.Load() {
			err := errors.New("no answer")
			cmd.SetErr(err)

			return err
		}

		return next(ctx, cmd)
	}
}

type stallingDB struct {
	queries.DBTX

	armed         atomic.Bool
	read, proceed chan struct{}
}

func (db *stallingDB) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	return stallingRow{Row: db.DBTX.QueryRow(ctx, query, args...), db: db}
}

type stallingRow struct {
	pgx.Row

	db *stallingDB
}

func (r stallingRow) Scan(dest ...any) error {
	err := r.Row.Scan(dest...)
	if r.db.armed.CompareAndSwap(true, false) {
		close(r.db.read)
		<-r.db.proceed
	}

	return err
}

func TestPutSandboxDisk_ResumeAfterTheCacheFailed(t *testing.T) {
	t.Parallel()

	newFixture := func(t *testing.T) (diskRestartFixture, *failingCache, string) {
		t.Helper()

		cache := &failingCache{}
		cache.command.Store("")
		f := newDiskRestartFixture(t, cache)
		require.Nil(t, f.pauseByAnother(t.Context(), false))
		require.Nil(t, f.resumeByAnother(t.Context()))
		_, err := f.api.snapshotCache.Get(t.Context(), f.sandboxID)
		require.NoError(t, err)

		return f, cache, f.record(t).ExecutionID
	}
	requireNewestResumed := func(t *testing.T, f diskRestartFixture) {
		t.Helper()

		require.Len(t, f.node.pauses, 2)
		require.Len(t, f.node.starts, 2)
		assert.Equal(t, f.node.pauses[1].GetBuildId(), f.node.starts[1].GetSandbox().GetBuildId())
	}

	t.Run("to remove the older snapshot", func(t *testing.T) {
		t.Parallel()

		f, cache, run := newFixture(t)
		cache.command.Store("del")
		_, apiErr := f.restart(t.Context(), run)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
		assert.Len(t, f.node.pauses, 1, "only the other request's")
		assert.Equal(t, run, f.record(t).ExecutionID)
		assert.Equal(t, sandbox.StateRunning, f.record(t).State)

		time.AfterFunc(500*time.Millisecond, func() { cache.command.Store("") })
		f.node.pausing = func() { cache.command.Store("del") }
		f.beforeStarts(func(attempt int) {
			if attempt == 1 {
				cache.command.Store("")
				assert.Nil(t, f.resumeByAnother(t.Context()))
			}
		})
		_, apiErr = f.restart(t.Context(), run)
		require.NotNil(t, apiErr, "the other request's resume came first")
		requireNewestResumed(t, f)
	})

	t.Run("with a read of the older snapshot under way", func(t *testing.T) {
		t.Parallel()

		f, _, run := newFixture(t)
		db := &stallingDB{DBTX: f.api.sqlcDB.Pool(), read: make(chan struct{}), proceed: make(chan struct{})}
		f.api.snapshotCache = snapshotcache.NewSnapshotCache(&sqlcdb.Client{Queries: queries.New(db)}, f.api.redisClient)
		read := make(chan error, 1)
		f.node.pausing = func() {
			// As if it had expired: only a miss reads the database.
			f.api.redisClient.Del(t.Context(), testSnapshotKeyPrefix+f.sandboxID)
			db.armed.Store(true)
			go func() {
				_, err := f.api.snapshotCache.Get(t.Context(), f.sandboxID)
				read <- err
			}()
			<-db.read
		}
		f.beforeStarts(func(attempt int) {
			if attempt == 1 {
				time.AfterFunc(500*time.Millisecond, func() { close(db.proceed) })
				assert.Nil(t, f.resumeByAnother(t.Context()))
			}
		})
		_, apiErr := f.restart(t.Context(), run)
		require.NotNil(t, apiErr, "the other request's resume came first")
		require.NoError(t, <-read)
		requireNewestResumed(t, f)
	})
}

// A pause that was cut off leaves a record that does not run and that nobody works
// on until the evictor removes it.
func TestRequests_OnARecordLeftPausing(t *testing.T) {
	t.Parallel()

	left := func(t *testing.T) diskRestartFixture {
		t.Helper()

		f := newDiskRestartFixture(t)
		require.Nil(t, f.pauseByAnother(t.Context(), false))
		require.Nil(t, f.resumeByAnother(t.Context()))
		_, _, finish, err := f.store.StartRemoving(t.Context(), f.teamID, f.sandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
		require.NoError(t, err)
		finish(t.Context(), errors.New("cut off"))
		require.Equal(t, sandbox.StatePausing, f.record(t).State)

		return f
	}
	post := func(t *testing.T, f diskRestartFixture, body string, handle func(c *gin.Context)) *httptest.ResponseRecorder {
		t.Helper()

		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		auth.SetTeamInfoForTest(t, c, f.team)
		handle(c)
		c.Writer.WriteHeaderNow()

		return recorder
	}

	resume := func(f diskRestartFixture, c *gin.Context) { f.api.PostSandboxesSandboxIDResume(c, f.sandboxID) }
	for name, tt := range map[string]struct {
		body   string
		handle func(f diskRestartFixture, c *gin.Context)
	}{
		"resume":                {body: `{"timeout":60}`, handle: resume},
		"resume without memory": {body: `{"timeout":60,"memory":false}`, handle: resume},
		"connect":               {body: `{"timeout":60}`, handle: func(f diskRestartFixture, c *gin.Context) { f.api.PostSandboxesSandboxIDConnect(c, f.sandboxID) }},
	} {
		t.Run(name+" is told when to retry", func(t *testing.T) {
			t.Parallel()

			f := left(t)
			started := len(f.node.starts)
			resp := post(t, f, tt.body, func(c *gin.Context) { tt.handle(f, c) })
			assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), "please retry in a few seconds")
			assert.Contains(t, resp.Body.String(), "10 minutes or more")
			assert.NotEqual(t, "false", resp.Header().Get(apierrors.ShouldRetryHeader))
			assert.Len(t, f.node.starts, started)
			assert.Equal(t, sandbox.StatePausing, f.record(t).State)
		})
	}

	t.Run("resize is refused", func(t *testing.T) {
		t.Parallel()

		f := left(t)
		paused, before := len(f.node.pauses), f.record(t)
		resp := f.put(t)
		assert.Equal(t, http.StatusConflict, resp.Code)
		assert.Contains(t, resp.Body.String(), orchestrator.ErrCodeSandboxNotRunning)
		assert.Len(t, f.node.pauses, paused)
		assert.Equal(t, before, f.record(t))
	})

	t.Run("pause reports no snapshot that nobody took", func(t *testing.T) {
		t.Parallel()

		f := left(t)
		paused := len(f.node.pauses)
		resp := f.postPause(t, f.team)
		assert.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
		assert.Len(t, f.node.pauses, paused)
		assert.Equal(t, sandbox.StatePausing, f.record(t).State)
	})

	t.Run("the detail shows it paused", func(t *testing.T) {
		t.Parallel()

		f := left(t)
		detail, apiErr := f.api.getSandbox(t.Context(), f.team, f.sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, sandboxes.StatePaused, detail.State)
	})

	t.Run("kill removes it with its snapshot", func(t *testing.T) {
		t.Parallel()

		f := left(t)
		require.Nil(t, f.api.killSandbox(t.Context(), f.teamID, f.sandboxID))
		_, err := f.store.Get(t.Context(), f.teamID, f.sandboxID)
		require.ErrorIs(t, err, sandbox.ErrNotFound)
		_, err = f.api.snapshotCache.Get(t.Context(), f.sandboxID)
		require.ErrorIs(t, err, snapshotcache.ErrSnapshotNotFound)
	})
}

func TestPutSandboxDisk_NotPausedWhileAnotherStartIsPending(t *testing.T) {
	t.Parallel()

	f := newDiskRestartFixture(t)
	f.node.startErr = status.Error(codes.Internal, "no")
	starting, proceed := make(chan struct{}), make(chan struct{})
	other := make(chan *api.APIError, 1)
	f.api.createBackendOverride = &startHook{sandboxCreator: f.api.orchestrator, after: func(attempt int) {
		if attempt != 2 {
			return
		}
		f.node.starting = func() {
			f.node.startErr = nil
			close(starting)
			<-proceed
		}
		go func() { other <- f.resumeByAnother(t.Context()) }()
		<-starting
	}}
	resp := f.put(t)
	close(proceed)
	require.Nil(t, <-other)
	assert.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
	assert.Contains(t, resp.Body.String(), "could not be confirmed")
	assert.NotContains(t, resp.Body.String(), "it is paused")
	assert.Equal(t, sandbox.StateRunning, f.record(t).State)
}

type stuckRedis struct {
	stuck string
	armed atomic.Bool
}

func (h *stuckRedis) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *stuckRedis) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !h.armed.Load() || !strings.Contains(fmt.Sprint(cmd.Args()...), h.stuck) {
			return next(ctx, cmd)
		}
		<-ctx.Done()
		cmd.SetErr(ctx.Err())

		return ctx.Err()
	}
}

func (h *stuckRedis) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestPutSandboxDisk_RestartEndsWhenTheStoreDoesNotAnswer(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		startErr error
		code     int
		message  string
	}{
		"after a start that worked": {code: http.StatusOK, message: `"restarted":true`},
		"after a start that failed": {startErr: status.Error(codes.Internal, "no"), code: http.StatusConflict, message: "is still in progress"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store := &stuckRedis{stuck: "reservations"}
			f := newDiskRestartFixture(t, store)
			f.node.startErr = tt.startErr
			f.node.starting = func() { store.armed.Store(true) }
			f.api.createBackendOverride = &startHook{sandboxCreator: f.api.orchestrator, after: func(int) { store.armed.Store(false) }}
			begun := time.Now()
			resp := f.put(t)
			took := time.Since(begun)
			assert.Equal(t, tt.code, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), tt.message)
			assert.NotContains(t, resp.Body.String(), "paused")
			assert.GreaterOrEqual(t, took, orchestrator.DiskRestartCompletionTimeout)
			assert.Less(t, took, orchestrator.DiskRestartCompletionTimeout+5*time.Second)
		})
	}
}
