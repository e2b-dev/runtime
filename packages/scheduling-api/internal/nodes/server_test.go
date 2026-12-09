package nodes_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	protovalidatemw "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	"github.com/e2b-dev/infra/packages/scheduling-api/internal/nodes"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

type fakeCluster struct {
	nodes    []clusters.Node
	unsynced bool
}

func (c fakeCluster) Nodes() []clusters.Node {
	return c.nodes
}

func (c fakeCluster) Synced() bool {
	return !c.unsynced
}

type fakePool map[uuid.UUID]fakeCluster

func (p fakePool) Get(id uuid.UUID) (fakeCluster, bool) {
	cluster, ok := p[id]

	return cluster, ok
}

func (p fakePool) Synced() bool {
	return true
}

type unsyncedPool struct {
	fakePool
}

func (unsyncedPool) Synced() bool {
	return false
}

type fakeInfo struct {
	infogrpc.InfoServiceClient

	err error

	mu       sync.Mutex
	requests []*infogrpc.ServiceStatusChangeRequest
}

func (f *fakeInfo) ServiceStatusOverride(_ context.Context, in *infogrpc.ServiceStatusChangeRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.requests = append(f.requests, in)
	if f.err != nil {
		return nil, f.err
	}

	return &emptypb.Empty{}, nil
}

func (f *fakeInfo) received() []*infogrpc.ServiceStatusChangeRequest {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.requests
}

func newNode(clusterID uuid.UUID, workloadID, discoveryNodeID, reportedNodeID string, info *fakeInfo) clusters.Node {
	return clusters.Node{
		Info: instances.Info{
			Status:          infogrpc.ServiceInfoStatus_Unhealthy,
			StatusChangedAt: time.Unix(1700000000, 0).UTC(),
			IsOrchestrator:  true,
		},
		ClusterID:   clusterID,
		WorkloadID:  workloadID,
		NodeID:      discoveryNodeID,
		ServiceInfo: &infogrpc.ServiceInfoResponse{NodeId: reportedNodeID, ServiceId: "service-" + reportedNodeID, ServiceStatus: infogrpc.ServiceInfoStatus_Healthy},
		InfoClient:  info,
	}
}

func newClient(t *testing.T, pool nodes.Pool[fakeCluster]) nodepb.NodeServiceClient {
	t.Helper()

	listener := bufconn.Listen(1 << 20)
	validator, err := protovalidate.New()
	require.NoError(t, err)
	server := grpc.NewServer(grpc.UnaryInterceptor(protovalidatemw.UnaryServerInterceptor(validator)))
	nodepb.RegisterNodeServiceServer(server, nodes.NewServer(pool))
	go func() {
		assert.NoError(t, server.Serve(listener))
	}()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	return nodepb.NewNodeServiceClient(conn)
}

func requireCode(t *testing.T, err error, code codes.Code) {
	t.Helper()

	require.Error(t, err)
	require.Equal(t, code, status.Code(err), err.Error())
}

func nodeIDs(resp *nodepb.ListNodesResponse) []string {
	ids := make([]string, 0, len(resp.GetNodes()))
	for _, node := range resp.GetNodes() {
		ids = append(ids, node.GetNodeId())
	}

	return ids
}

func TestListNodesListsOneCluster(t *testing.T) {
	t.Parallel()

	a, b := uuid.New(), uuid.New()
	client := newClient(t, fakePool{
		a: {nodes: []clusters.Node{newNode(a, "w-a1", "d-a1", "a1", nil), newNode(a, "w-a2", "d-a2", "a2", nil)}},
		b: {nodes: []clusters.Node{newNode(b, "w-b1", "d-b1", "b1", nil)}},
	})

	one, err := client.ListNodes(t.Context(), nodepb.ListNodesRequest_builder{ClusterId: new(b.String())}.Build())
	require.NoError(t, err)
	require.Len(t, one.GetNodes(), 1)
	node := one.GetNodes()[0]
	assert.Equal(t, b.String(), node.GetClusterId())
	assert.Equal(t, "w-b1", node.GetWorkloadId())
	assert.Equal(t, "b1", node.GetNodeId())
	assert.Equal(t, "d-b1", node.GetDiscoveryNodeId())
	assert.Equal(t, infogrpc.ServiceInfoStatus_Unhealthy, node.GetStatus())
	assert.Equal(t, time.Unix(1700000000, 0).UTC(), node.GetStatusChangedAt().AsTime())
	assert.True(t, proto.Equal(newNode(b, "w-b1", "d-b1", "b1", nil).ServiceInfo, node.GetServiceInfo()), "got %v", node.GetServiceInfo())

	unknown, err := client.ListNodes(t.Context(), nodepb.ListNodesRequest_builder{ClusterId: new(uuid.NewString())}.Build())
	require.NoError(t, err)
	assert.Empty(t, unknown.GetNodes())

	_, err = client.ListNodes(t.Context(), nodepb.ListNodesRequest_builder{ClusterId: new("not-a-uuid")}.Build())
	requireCode(t, err, codes.InvalidArgument)
}

func TestGetNodeMatchesTheReportedNodeID(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	client := newClient(t, fakePool{id: {nodes: []clusters.Node{newNode(id, "workload", "discovered", "reported", nil)}}})

	resp, err := client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: id.String(), NodeId: "reported"}.Build())
	require.NoError(t, err)
	assert.Equal(t, "reported", resp.GetNode().GetNodeId())
	assert.Equal(t, "workload", resp.GetNode().GetWorkloadId())

	for _, nodeID := range []string{"workload", "discovered"} {
		_, err := client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: id.String(), NodeId: nodeID}.Build())
		requireCode(t, err, codes.NotFound)
	}
}

func TestGetNodeRejectsAnUnknownClusterOrAnInvalidRequest(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	client := newClient(t, fakePool{id: {nodes: []clusters.Node{newNode(id, "workload", "discovered", "reported", nil)}}})

	_, err := client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: uuid.NewString(), NodeId: "reported"}.Build())
	requireCode(t, err, codes.NotFound)

	_, err = client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: "not-a-uuid", NodeId: "reported"}.Build())
	requireCode(t, err, codes.InvalidArgument)

	_, err = client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: id.String()}.Build())
	requireCode(t, err, codes.InvalidArgument)
}

func TestSetNodeStatusForwardsTheOverrideToTheNode(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	target, other := &fakeInfo{}, &fakeInfo{}
	client := newClient(t, fakePool{id: {nodes: []clusters.Node{
		newNode(id, "w-1", "d-1", "node-1", target),
		newNode(id, "w-2", "d-2", "node-2", other),
	}}})

	_, err := client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{
		ClusterId: id.String(),
		NodeId:    "node-1",
		Status:    new(infogrpc.ServiceInfoStatus_Standby),
		Owner:     "owner-1",
		Force:     true,
	}.Build())
	require.NoError(t, err)

	require.Len(t, target.received(), 1)
	assert.True(t, proto.Equal(&infogrpc.ServiceStatusChangeRequest{ServiceStatus: infogrpc.ServiceInfoStatus_Standby, Owner: "owner-1", Force: true}, target.received()[0]), "got %v", target.received()[0])
	assert.Empty(t, other.received())
}

func TestSetNodeStatusReturnsTheNodeErrorUnchanged(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	for _, code := range []codes.Code{codes.FailedPrecondition, codes.InvalidArgument, codes.Unavailable} {
		info := &fakeInfo{err: status.Error(code, "refused by the node")}
		client := newClient(t, fakePool{id: {nodes: []clusters.Node{newNode(id, "w-1", "d-1", "node-1", info)}}})

		_, err := client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: id.String(), NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Healthy)}.Build())

		requireCode(t, err, code)
		assert.Equal(t, "refused by the node", status.Convert(err).Message())
	}
}

func TestSetNodeStatusRejectsAnUnknownNode(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	info := &fakeInfo{}
	client := newClient(t, fakePool{id: {nodes: []clusters.Node{newNode(id, "w-1", "d-1", "node-1", info)}}})

	_, err := client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: id.String(), NodeId: "w-1", Status: new(infogrpc.ServiceInfoStatus_Healthy)}.Build())
	requireCode(t, err, codes.NotFound)

	_, err = client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: uuid.NewString(), NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Healthy)}.Build())
	requireCode(t, err, codes.NotFound)

	_, err = client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: "not-a-uuid", NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Healthy)}.Build())
	requireCode(t, err, codes.InvalidArgument)

	assert.Empty(t, info.received())
}

func TestSetNodeStatusRequiresAStatusANodeMaySet(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	info := &fakeInfo{}
	client := newClient(t, fakePool{id: {nodes: []clusters.Node{newNode(id, "w-1", "d-1", "node-1", info)}}})

	for _, requested := range []*infogrpc.ServiceInfoStatus{nil, new(infogrpc.ServiceInfoStatus_NotReady), new(infogrpc.ServiceInfoStatus_ShuttingDown)} {
		_, err := client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: id.String(), NodeId: "node-1", Status: requested}.Build())
		requireCode(t, err, codes.InvalidArgument)
	}

	assert.Empty(t, info.received())
}

func TestNodeLookupsSkipNodesWithoutTheOrchestratorRole(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	builderInfo, orchestratorInfo := &fakeInfo{}, &fakeInfo{}
	builder := newNode(id, "w-builder", "d-1", "node-1", builderInfo)
	builder.IsOrchestrator, builder.IsBuilder = false, true
	client := newClient(t, fakePool{id: {nodes: []clusters.Node{builder, newNode(id, "w-orchestrator", "d-1", "node-1", orchestratorInfo)}}})

	resp, err := client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: id.String(), NodeId: "node-1"}.Build())
	require.NoError(t, err)
	assert.Equal(t, "w-orchestrator", resp.GetNode().GetWorkloadId())

	_, err = client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: id.String(), NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Draining)}.Build())
	require.NoError(t, err)
	assert.Len(t, orchestratorInfo.received(), 1)
	assert.Empty(t, builderInfo.received())
}

func TestNodeLookupsRefuseAnAmbiguousNodeID(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	oldInfo, newInfo := &fakeInfo{}, &fakeInfo{}
	client := newClient(t, fakePool{id: {nodes: []clusters.Node{
		newNode(id, "w-old", "d-1", "node-1", oldInfo),
		newNode(id, "w-new", "d-1", "node-1", newInfo),
	}}})

	_, err := client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: id.String(), NodeId: "node-1"}.Build())
	requireCode(t, err, codes.FailedPrecondition)

	_, err = client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: id.String(), NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Draining)}.Build())
	requireCode(t, err, codes.FailedPrecondition)
	assert.Empty(t, oldInfo.received())
	assert.Empty(t, newInfo.received())
}

func TestNodeLookupsAreUnavailableBeforeTheClustersWereListed(t *testing.T) {
	t.Parallel()

	known, unknown := uuid.New(), uuid.NewString()
	info := &fakeInfo{}
	client := newClient(t, unsyncedPool{fakePool{known: {nodes: []clusters.Node{newNode(known, "w-1", "d-1", "node-1", info)}}}})

	_, err := client.ListNodes(t.Context(), nodepb.ListNodesRequest_builder{ClusterId: new(unknown)}.Build())
	requireCode(t, err, codes.Unavailable)
	_, err = client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: unknown, NodeId: "node-1"}.Build())
	requireCode(t, err, codes.Unavailable)
	_, err = client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: unknown, NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Draining)}.Build())
	requireCode(t, err, codes.Unavailable)

	resp, err := client.ListNodes(t.Context(), nodepb.ListNodesRequest_builder{ClusterId: new(known.String())}.Build())
	require.NoError(t, err)
	assert.Equal(t, []string{"node-1"}, nodeIDs(resp))
	_, err = client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: known.String(), NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Draining)}.Build())
	require.NoError(t, err)
	assert.Len(t, info.received(), 1)
}

func TestNodeLookupsAreUnavailableBeforeTheClusterNodesWereListed(t *testing.T) {
	t.Parallel()

	synced, pending := uuid.New(), uuid.New()
	info := &fakeInfo{}
	client := newClient(t, fakePool{
		synced:  {nodes: []clusters.Node{newNode(synced, "w-1", "d-1", "node-1", nil)}},
		pending: {nodes: []clusters.Node{newNode(pending, "w-2", "d-2", "node-2", info)}, unsynced: true},
	})

	_, err := client.ListNodes(t.Context(), nodepb.ListNodesRequest_builder{ClusterId: new(pending.String())}.Build())
	requireCode(t, err, codes.Unavailable)
	_, err = client.GetNode(t.Context(), nodepb.GetNodeRequest_builder{ClusterId: pending.String(), NodeId: "node-2"}.Build())
	requireCode(t, err, codes.Unavailable)
	_, err = client.SetNodeStatus(t.Context(), nodepb.SetNodeStatusRequest_builder{ClusterId: pending.String(), NodeId: "node-2", Status: new(infogrpc.ServiceInfoStatus_Draining)}.Build())
	requireCode(t, err, codes.Unavailable)
	assert.Empty(t, info.received())

	resp, err := client.ListNodes(t.Context(), nodepb.ListNodesRequest_builder{ClusterId: new(synced.String())}.Build())
	require.NoError(t, err)
	assert.Equal(t, []string{"node-1"}, nodeIDs(resp))
}
