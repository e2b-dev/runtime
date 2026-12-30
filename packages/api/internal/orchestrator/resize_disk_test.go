package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
)

const (
	resizeOldMB       = int64(1024)
	resizeNewMB       = int64(4096)
	resizeAllowanceMB = int64(8192)
	// resizeCeilingMB is the most a disk of resizeOldMB of content can have.
	resizeCeilingMB = resizeOldMB + resizeAllowanceMB
)

type resizingClient struct {
	pauseCapturingSandboxClient

	err      error
	during   func()
	requests []*orchestratorgrpc.SandboxResizeDiskRequest
	budget   time.Duration
	grownMB  *int64
	// sizeMB is the size the node reports when it is asked, nil for unknown.
	sizeMB *int64
}

func (c *resizingClient) DiskSize(context.Context, *orchestratorgrpc.SandboxDiskSizeRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxDiskSizeResponse, error) {
	return &orchestratorgrpc.SandboxDiskSizeResponse{DiskSizeMb: c.sizeMB}, nil
}

func (c *resizingClient) ResizeDisk(ctx context.Context, req *orchestratorgrpc.SandboxResizeDiskRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxResizeDiskResponse, error) {
	c.requests = append(c.requests, req)
	if deadline, ok := ctx.Deadline(); ok {
		c.budget = time.Until(deadline)
	}
	if c.during != nil {
		c.during()
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if c.err != nil {
		return nil, c.err
	}

	return &orchestratorgrpc.SandboxResizeDiskResponse{DiskSizeMb: c.grownMB}, nil
}

// resizeStorage is updateRejectionStorage whose record can change between the
// first read and the lock, and whose commit can fail.
type resizeStorage struct {
	updateRejectionStorage

	getErr     error
	lockedAs   *sandbox.Sandbox
	commitErr  error
	committing atomic.Bool
	// failCommit is the commit that fails with commitErr, counted from 1.
	failCommit, commits int
}

func (s *resizeStorage) Get(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandbox.Sandbox, error) {
	if s.getErr != nil {
		return sandbox.Sandbox{}, s.getErr
	}

	return s.updateRejectionStorage.Get(ctx, teamID, sandboxID)
}

func (s *resizeStorage) BeginUpdate(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandbox.Sandbox, sandboxtypes.UpdateToken, error) {
	if s.lockedAs != nil {
		s.sbx = *s.lockedAs
	}

	return s.updateRejectionStorage.BeginUpdate(ctx, teamID, sandboxID)
}

func (s *resizeStorage) CommitUpdate(ctx context.Context, teamID uuid.UUID, sandboxID string, token sandboxtypes.UpdateToken, updated sandbox.Sandbox) (sandbox.Sandbox, error) {
	s.committing.Store(true)
	if err := ctx.Err(); err != nil {
		return sandbox.Sandbox{}, err
	}
	if s.commits++; s.commits == s.failCommit {
		return sandbox.Sandbox{}, s.commitErr
	}

	return s.updateRejectionStorage.CommitUpdate(ctx, teamID, sandboxID, token, updated)
}

type resizeDiskFixture struct {
	o       *Orchestrator
	storage *resizeStorage
	client  *resizingClient
	limits  *types.TeamLimits
}

func newResizeDiskFixture(client *resizingClient) resizeDiskFixture {
	storage := &resizeStorage{updateRejectionStorage: updateRejectionStorage{sbx: sandbox.Sandbox{
		SandboxID: "resize", TeamID: uuid.New(), NodeID: "node-1", ExecutionID: uuid.NewString(), State: sandbox.StateRunning,
		StartTime: time.Now(), EndTime: time.Now().Add(time.Hour), MaxInstanceLength: time.Hour, TotalDiskSizeMB: resizeOldMB,
	}}}
	node := nodemanager.NewTestNode("node-1", api.NodeStatusReady, 0, 4)
	node.ClusterID = consts.LocalClusterID
	node.SetSandboxClient(client)
	o := &Orchestrator{
		sandboxStore: sandbox.NewStore(storage, nil, sandbox.Callbacks{}),
		nodes:        smap.New[*nodemanager.Node](),
	}
	o.registerNode(node)

	return resizeDiskFixture{o: o, storage: storage, client: client, limits: &types.TeamLimits{MaxFreeDiskSizeMb: resizeAllowanceMB}}
}

func (f resizeDiskFixture) resize(ctx context.Context, sizeMB int64) *api.APIError {
	_, apiErr := f.o.ResizeSandboxDisk(ctx, f.storage.sbx.TeamID, f.limits, f.storage.sbx.SandboxID, sizeMB)

	return apiErr
}

func TestResizeSandboxDisk_StoresTheNewSize(t *testing.T) {
	t.Parallel()

	f := newResizeDiskFixture(&resizingClient{})
	want := f.storage.sbx
	want.TotalDiskSizeMB = resizeCeilingMB
	want.DiskContentMB = resizeOldMB

	require.Nil(t, f.resize(t.Context(), resizeCeilingMB))
	assert.Equal(t, want, f.storage.sbx, "only the disk's fields change, and no resize is left on record")

	require.Len(t, f.client.requests, 1)
	req := f.client.requests[0]
	assert.Equal(t, want.SandboxID, req.GetSandboxId())
	assert.Equal(t, resizeCeilingMB, req.GetDiskSizeMb())
	assert.Equal(t, resizeOldMB, req.GetPreviousDiskSizeMb())
	assert.Positive(t, f.client.budget)
	assert.Less(t, f.client.budget, time.Minute, "the store lock lasts a minute")
}

func TestResizeSandboxDisk_RefusedBeforeTheNode(t *testing.T) {
	t.Parallel()

	withRecord := func(change func(*sandbox.Sandbox)) func(*resizeStorage) {
		return func(s *resizeStorage) { change(&s.sbx) }
	}
	underLock := func(change func(*sandbox.Sandbox)) func(*resizeStorage) {
		return func(s *resizeStorage) {
			locked := s.sbx
			change(&locked)
			s.lockedAs = &locked
		}
	}
	pausing := func(sbx *sandbox.Sandbox) { sbx.State = sandbox.StatePausing }
	grown := func(sbx *sandbox.Sandbox) { sbx.TotalDiskSizeMB = 6000 }

	for _, tt := range []struct {
		name          string
		sizeMB        int64
		storage       func(*resizeStorage)
		wantCode      int
		wantErrorCode string
	}{
		{name: "smaller", sizeMB: resizeOldMB - 1, wantCode: http.StatusBadRequest, wantErrorCode: "disk_size_not_larger"},
		{name: "above the ceiling", sizeMB: resizeCeilingMB + 1, wantCode: http.StatusBadRequest, wantErrorCode: "disk_size_above_limit"},
		{name: "pausing", sizeMB: resizeNewMB, storage: withRecord(pausing), wantCode: http.StatusConflict, wantErrorCode: "sandbox_not_running"},
		{name: "pausing at the same size", sizeMB: resizeOldMB, storage: withRecord(pausing), wantCode: http.StatusConflict, wantErrorCode: "sandbox_not_running"},
		{name: "pausing once locked", sizeMB: resizeNewMB, storage: underLock(pausing), wantCode: http.StatusConflict, wantErrorCode: "sandbox_not_running"},
		{name: "grown further once locked", sizeMB: resizeNewMB, storage: underLock(grown), wantCode: http.StatusBadRequest, wantErrorCode: "disk_size_not_larger"},
		{name: "unknown", sizeMB: resizeNewMB, storage: func(s *resizeStorage) { s.getErr = sandbox.ErrNotFound }, wantCode: http.StatusNotFound},
		{name: "store failure", sizeMB: resizeNewMB, storage: func(s *resizeStorage) { s.getErr = errors.New("boom") }, wantCode: http.StatusInternalServerError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newResizeDiskFixture(&resizingClient{})
			if tt.storage != nil {
				tt.storage(f.storage)
			}

			apiErr := f.resize(t.Context(), tt.sizeMB)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.wantCode, apiErr.Code)
			assert.Equal(t, tt.wantErrorCode, apiErr.ErrorCode)
			assert.Empty(t, f.client.requests)
			assert.False(t, f.storage.committing.Load())
		})
	}
}

func TestResizeSandboxDisk_SameSizeIsANoOp(t *testing.T) {
	t.Parallel()

	t.Run("above a lowered ceiling", func(t *testing.T) {
		t.Parallel()

		f := newResizeDiskFixture(&resizingClient{})
		f.limits.MaxFreeDiskSizeMb = resizeOldMB / 2

		apiErr := f.resize(t.Context(), resizeOldMB)
		require.Nil(t, apiErr)
		assert.Empty(t, f.client.requests)
	})

	t.Run("a concurrent resize reached it first", func(t *testing.T) {
		t.Parallel()

		f := newResizeDiskFixture(&resizingClient{})
		locked := f.storage.sbx
		locked.TotalDiskSizeMB = resizeNewMB
		f.storage.lockedAs = &locked

		apiErr := f.resize(t.Context(), resizeNewMB)
		require.Nil(t, apiErr)
		assert.Empty(t, f.client.requests)
	})
}

func TestResizeSandboxDisk_NodeFailureKeepsTheOldSize(t *testing.T) {
	t.Parallel()

	withDetail := func(code codes.Code, detail orchestratorgrpc.UserErrorCode) error {
		st, err := status.New(code, "refused").WithDetails(&orchestratorgrpc.UserError{Code: detail})
		require.NoError(t, err)

		return st.Err()
	}

	for _, tt := range []struct {
		name          string
		err           error
		wantCode      int
		wantErrorCode string
		wantRetryable apierrors.Retryability
		// inDoubt: the answer does not prove that nothing changed.
		inDoubt bool
	}{
		{name: "restart required", err: withDetail(codes.FailedPrecondition, orchestratorgrpc.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED), wantCode: http.StatusConflict, wantErrorCode: "disk_resize_restart_required", wantRetryable: apierrors.NoRetry},
		{name: "being snapshotted", err: withDetail(codes.ResourceExhausted, orchestratorgrpc.UserErrorCode_CHECKPOINT_IN_PROGRESS), wantCode: http.StatusServiceUnavailable},
		{name: "node full", err: status.Error(codes.ResourceExhausted, "full"), wantCode: http.StatusServiceUnavailable, wantErrorCode: "sandbox_capacity_unavailable", inDoubt: true},
		{name: "node without the operation", err: status.Error(codes.Unimplemented, "unknown method"), wantCode: http.StatusServiceUnavailable, wantErrorCode: "sandbox_feature_unsupported", wantRetryable: apierrors.NoRetry},
		{name: "stopping on the node", err: status.Error(codes.NotFound, "gone"), wantCode: http.StatusConflict, wantErrorCode: "sandbox_not_running", inDoubt: true},
		{name: "grow failed", err: status.Error(codes.Internal, "boom"), wantCode: http.StatusInternalServerError, inDoubt: true},
		{name: "out of time", err: status.Error(codes.DeadlineExceeded, "late"), wantCode: http.StatusInternalServerError, inDoubt: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newResizeDiskFixture(&resizingClient{err: tt.err})
			apiErr := f.resize(t.Context(), resizeNewMB)
			require.NotNil(t, apiErr)
			assert.Equal(t, tt.wantCode, apiErr.Code)
			assert.Equal(t, tt.wantErrorCode, apiErr.ErrorCode)
			assert.Equal(t, tt.wantRetryable, apiErr.Retryable)
			assert.NotContains(t, apiErr.ClientMsg, "node-1")
			assert.Len(t, f.client.requests, 1)
			assert.Equal(t, resizeOldMB, f.storage.sbx.TotalDiskSizeMB)
			assert.Equal(t, tt.inDoubt, len(f.storage.sbx.DiskResizes) > 0)
		})
	}
}

func TestResizeSandboxDisk_AppliedButNotStoredAsksForARetry(t *testing.T) {
	t.Parallel()

	f := newResizeDiskFixture(&resizingClient{})
	f.storage.commitErr, f.storage.failCommit = errors.New("lock lost"), 2
	f.client.sizeMB = new(resizeNewMB)

	apiErr := f.resize(t.Context(), resizeNewMB)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
	assert.Contains(t, apiErr.ClientMsg, "send the resize again")
	assert.Equal(t, resizeNewMB, f.storage.sbx.TotalDiskSizeMB, "the record is repaired from the node without a retry")

	// The guest may not have used the larger disk yet, so the retry is sent.
	apiErr = f.resize(t.Context(), resizeNewMB)
	require.Nil(t, apiErr)
	assert.Len(t, f.client.requests, 2)
	assert.Equal(t, resizeNewMB, f.storage.sbx.TotalDiskSizeMB)
	assert.Empty(t, f.storage.sbx.DiskResizes)
}

// The request that allowed a restart gets a 503 when it cannot have one. The disk
// that needs it is no fault of the API.
func TestReportDiskResizeError_OfARestartThatIsRequired(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		err  error
		want otelcodes.Code
	}{
		"a disk that needs a restart": {err: &DiskResizeRestartRequiredError{err: errors.New("mounted")}, want: otelcodes.Unset},
		"a fault":                     {err: errors.New("no"), want: otelcodes.Error},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			ctx, span := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("github.com/e2b-dev/infra/packages/api/internal/orchestrator").Start(t.Context(), "request")
			ReportDiskResizeError(ctx, "error resizing sandbox disk", &api.APIError{Code: http.StatusServiceUnavailable, Err: tt.err})
			span.End()

			require.Len(t, recorder.Ended(), 1)
			assert.Equal(t, tt.want, recorder.Ended()[0].Status().Code)
			assert.NotEmpty(t, recorder.Ended()[0].Events(), "it is reported all the same")
		})
	}
}

// A lock handed over late may expire before the node answers.
func TestResizeSandboxDisk_OldLockSendsNothing(t *testing.T) {
	t.Parallel()

	f := newResizeDiskFixture(&resizingClient{})
	r := &diskResize{o: f.o, id: "resize", limits: f.limits, sizeMB: resizeNewMB}
	recorded, err := r.record(f.storage.sbx)
	require.NoError(t, err)

	_, err = r.apply(t.Context(), recorded, time.Now().Add(-diskResizeLockTimeout-time.Second))
	require.ErrorIs(t, err, errDiskResizeLockOld)
	assert.Empty(t, f.client.requests)

	_, err = r.apply(t.Context(), recorded, time.Now())
	require.NoError(t, err)
	require.Len(t, f.client.requests, 1)
	assert.Equal(t, recorded.ExecutionID, f.client.requests[0].GetExecutionId())
}

// A resize refused before the node was asked leaves nothing in doubt.
func TestResizeSandboxDisk_RefusedForItsTimeLeavesNoEntry(t *testing.T) {
	t.Parallel()

	f := newResizeDiskFixture(&resizingClient{})
	r := &diskResize{o: f.o, id: "resize", limits: f.limits, sizeMB: resizeNewMB}
	recorded, err := r.record(f.storage.sbx)
	require.NoError(t, err)
	require.Len(t, recorded.DiskResizes, 1)

	ctx, cancel := context.WithTimeout(t.Context(), diskResizeNodeTimeout)
	defer cancel()
	after, err := r.apply(ctx, recorded, time.Now())
	require.NoError(t, err)
	require.NotNil(t, r.refused)
	assert.Equal(t, http.StatusServiceUnavailable, r.refused.Code)
	assert.Empty(t, after.DiskResizes)
	assert.Empty(t, f.client.requests)
}

func TestResizeSandboxDisk_NotSentUnlessItIsOnRecord(t *testing.T) {
	t.Parallel()

	f := newResizeDiskFixture(&resizingClient{})
	f.storage.commitErr, f.storage.failCommit = errors.New("store down"), 1

	apiErr := f.resize(t.Context(), resizeNewMB)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
	assert.Empty(t, f.client.requests)
}

// While an earlier resize is unresolved the recorded size proves nothing, so a
// request for that very size is not answered from the record.
func TestResizeSandboxDisk_SameSizeAsksTheNodeWhileInDoubt(t *testing.T) {
	t.Parallel()

	f := newResizeDiskFixture(&resizingClient{})
	f.storage.sbx.DiskContentMB = resizeOldMB
	f.storage.sbx.DiskResizes = []sandbox.DiskResize{{ID: "earlier", SizeMB: resizeNewMB}}

	apiErr := f.resize(t.Context(), resizeOldMB)
	require.Nil(t, apiErr)
	assert.Len(t, f.client.requests, 1)
	assert.Equal(t, []sandbox.DiskResize{{ID: "earlier", SizeMB: resizeNewMB}}, f.storage.sbx.DiskResizes, "the larger one may still have been applied")
}

// A refusal settles only the request it answers.
func TestResizeSandboxDisk_RefusalKeepsAnEarlierResizeOnRecord(t *testing.T) {
	t.Parallel()

	refusal, err := status.New(codes.FailedPrecondition, "refused").WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED})
	require.NoError(t, err)
	f := newResizeDiskFixture(&resizingClient{err: refusal.Err()})
	f.storage.sbx.DiskResizes = []sandbox.DiskResize{{ID: "earlier", SizeMB: resizeNewMB}}

	apiErr := f.resize(t.Context(), resizeNewMB)
	require.NotNil(t, apiErr)
	assert.Equal(t, []sandbox.DiskResize{{ID: "earlier", SizeMB: resizeNewMB}}, f.storage.sbx.DiskResizes)
}

func TestResizeSandboxDisk_CallerDisconnects(t *testing.T) {
	t.Parallel()

	t.Run("while the disk grows", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		f := newResizeDiskFixture(&resizingClient{during: cancel})

		apiErr := f.resize(ctx, resizeNewMB)
		require.Nil(t, apiErr)
		assert.Equal(t, resizeNewMB, f.storage.sbx.TotalDiskSizeMB)
	})

	t.Run("before the disk grows", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		f := newResizeDiskFixture(&resizingClient{})

		apiErr := f.resize(ctx, resizeNewMB)
		require.NotNil(t, apiErr)
		assert.Empty(t, f.client.requests)
		assert.Equal(t, resizeOldMB, f.storage.sbx.TotalDiskSizeMB)
	})
}

// The record is where a run's disk size is read from when it ends, so a pause's
// build row and the stopped event must carry the grown size, through a store
// that serializes it.
func TestResizeSandboxDisk_NewSizeReachesThePauseAndTheStoppedEvent(t *testing.T) {
	t.Parallel()

	paused, _, node, sbx := newPauseFixture(t, nil)
	client := &resizingClient{}
	node.ClusterID = consts.LocalClusterID
	node.SetSandboxClient(client)

	o := newCreateSandboxTestOrchestrator(t)
	o.sqlcDB, o.snapshotUpsertSem, o.snapshotCache = paused.sqlcDB, paused.snapshotUpsertSem, paused.snapshotCache
	o.registerNode(node)
	collector := &memoryRecordingCollector{}
	posthog, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)
	o.posthogClient, o.analytics = posthog, analyticscollector.NewAnalyticsWithClient(collector)

	sbx.NodeID, sbx.ExecutionID, sbx.State = "node-1", uuid.NewString(), sandbox.StateRunning
	sbx.EndTime, sbx.MaxInstanceLength, sbx.TotalDiskSizeMB = sbx.StartTime.Add(time.Hour), time.Hour, resizeOldMB
	require.NoError(t, o.sandboxStore.Add(t.Context(), sbx, nil))

	_, apiErr := o.ResizeSandboxDisk(t.Context(), sbx.TeamID, &types.TeamLimits{MaxFreeDiskSizeMb: resizeAllowanceMB}, sbx.SandboxID, resizeNewMB)
	require.Nil(t, apiErr)

	stored, err := o.sandboxStore.Get(t.Context(), sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, resizeNewMB, stored.TotalDiskSizeMB)
	assert.Equal(t, sbx.ExecutionID, stored.ExecutionID)
	assert.WithinDuration(t, sbx.EndTime, stored.EndTime, time.Millisecond)

	require.NoError(t, pauseError(o.pauseSandbox(t.Context(), node, &stored, sandbox.RemoveOpts{Action: sandbox.StateActionPause})))
	var buildRowMB *int64
	require.NoError(t, o.sqlcDB.TestsRawSQLQuery(t.Context(),
		`SELECT b.total_disk_size_mb FROM public.snapshots s
		 JOIN public.env_build_assignments eba ON eba.env_id = s.env_id
		 JOIN public.env_builds b ON b.id = eba.build_id
		 WHERE s.sandbox_id = $1 ORDER BY b.created_at DESC LIMIT 1`,
		func(rows pgx.Rows) error {
			if !rows.Next() {
				return errors.New("no snapshot build found")
			}

			return rows.Scan(&buildRowMB)
		}, sbx.SandboxID))
	require.NotNil(t, buildRowMB)
	assert.Equal(t, resizeNewMB, *buildRowMB)

	o.analyticsRemove(t.Context(), stored, sandbox.StateActionPause)
	require.NotNil(t, collector.stopped)
	assert.Equal(t, resizeNewMB, collector.stopped.GetDiskSizeMb())
}
