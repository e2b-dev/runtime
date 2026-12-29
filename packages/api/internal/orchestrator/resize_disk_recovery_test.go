package orchestrator

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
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
	listed := n.listed
	n.listed = nil
	n.mu.Unlock()
	if listed != nil {
		listed()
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

func (n *growingNode) Pause(context.Context, *orchestratorgrpc.SandboxPauseRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxPauseResponse, error) {
	n.called("pause")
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
}

func newDiskRunFixture(t *testing.T) diskRunFixture {
	t.Helper()

	f := newRefusalFixture(t, true, consts.LocalClusterID, nil)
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

	return diskRunFixture{refusalFixture: f, node: node, client: client, stopped: stopped}
}

func (f diskRunFixture) record(t *testing.T) sandbox.Sandbox {
	t.Helper()

	sbx, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)

	return sbx
}

func (f diskRunFixture) lastBuild(t *testing.T) queries.EnvBuild {
	t.Helper()

	snapshot, err := f.o.sqlcDB.GetLastSnapshot(t.Context(), f.sbx.SandboxID)
	require.NoError(t, err)
	require.NotNil(t, snapshot.EnvBuild.TotalDiskSizeMb)

	return snapshot.EnvBuild
}

func TestRepairDiskSize_LeavesALaterRunAlone(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.diskMB = resizeNewMB
	err := f.node.RepairDiskSize(t.Context(), f.o.sandboxStore, f.sbx.TeamID, f.sbx.SandboxID, "an earlier run")
	require.ErrorIs(t, err, sandbox.ErrExecutionMismatch)
	assert.Equal(t, resizeOldMB, f.record(t).TotalDiskSizeMB)
}
