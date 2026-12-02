package server_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func newNodeClient(t *testing.T, nodePool *clusters.Pool) nodepb.NodeServiceClient {
	t.Helper()

	return nodepb.NewNodeServiceClient(newConn(t, &fakeStorage{}, &fakeState{}, nodePool))
}

func TestNodeServiceIsServedWithNodeDiscovery(t *testing.T) {
	t.Parallel()
	client := newNodeClient(t, clusters.NewPool(telemetry.NewNoopClient(), nil, clusters.Config{}))

	listed, err := client.ListNodes(callContext(t), nodepb.ListNodesRequest_builder{ClusterId: new(uuid.NewString())}.Build())
	require.NoError(t, err)
	assert.Empty(t, listed.GetNodes())

	_, err = client.SetNodeStatus(callContext(t), nodepb.SetNodeStatusRequest_builder{ClusterId: uuid.NewString(), NodeId: "node-1"}.Build())
	assert.Equal(t, []string{"status"}, violationFields(t, err))
}

func TestListNodesRequiresAClusterID(t *testing.T) {
	t.Parallel()
	client := newNodeClient(t, clusters.NewPool(telemetry.NewNoopClient(), nil, clusters.Config{}))

	_, err := client.ListNodes(callContext(t), nodepb.ListNodesRequest_builder{}.Build())
	assert.Equal(t, []string{"cluster_id"}, violationFields(t, err))
}

func TestNodeServiceIsUnavailableWithoutNodeDiscovery(t *testing.T) {
	t.Parallel()
	client := newNodeClient(t, nil)
	clusterID := uuid.NewString()

	_, listErr := client.ListNodes(callContext(t), nodepb.ListNodesRequest_builder{ClusterId: new(clusterID)}.Build())
	_, getErr := client.GetNode(callContext(t), nodepb.GetNodeRequest_builder{ClusterId: clusterID, NodeId: "node-1"}.Build())
	_, setErr := client.SetNodeStatus(callContext(t), nodepb.SetNodeStatusRequest_builder{ClusterId: clusterID, NodeId: "node-1", Status: new(infogrpc.ServiceInfoStatus_Draining)}.Build())

	for _, err := range []error{listErr, getErr, setErr} {
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		assert.Equal(t, "node discovery is off", status.Convert(err).Message())
	}
}
