package clusters

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	edgeapi "github.com/e2b-dev/infra/packages/shared/pkg/http/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls/servicetest"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func clusterIDs(p *Pool) []uuid.UUID {
	ids := make([]uuid.UUID, 0)
	for _, cluster := range p.Clusters() {
		ids = append(ids, cluster.ID)
	}

	return ids
}

func syncClusters(t *testing.T, p *Pool) {
	t.Helper()

	require.NoError(t, p.clusters.Sync(callContext(t)))
}

func getCluster(t *testing.T, p *Pool, id uuid.UUID) *Cluster {
	t.Helper()

	cluster, ok := p.Get(id)
	require.True(t, ok)

	return cluster
}

func assertClosed(t *testing.T, cluster *Cluster) {
	t.Helper()

	conn, _, _, err := cluster.remote.Acquire(callContext(t), servicediscovery.Instance{WorkloadID: "w1"})
	assert.Nil(t, conn)
	assert.Error(t, err)
}

func instanceAt(t *testing.T, address string, workloadID, nodeID string) servicediscovery.Instance {
	t.Helper()

	host, port, err := net.SplitHostPort(address)
	require.NoError(t, err)
	portNumber, err := strconv.ParseUint(port, 10, 16)
	require.NoError(t, err)

	return servicediscovery.Instance{WorkloadID: workloadID, NodeID: nodeID, IPAddress: host, Port: uint16(portNumber)}
}

func TestPoolListsEveryUsableRegisteredClusterAndTheLocalCluster(t *testing.T) {
	t.Parallel()

	active, deleting, noEndpoint := uuid.New(), uuid.New(), uuid.New()
	deletingCluster := registered(deleting.String(), "127.0.0.1:1", "token-2")
	deletingCluster.DeletionRequestedAt = timestamppb.Now()
	registry := &fakeRegistry{}
	registry.set(
		registered(active.String(), "127.0.0.1:1", "token-1"),
		deletingCluster,
		registered("not-a-uuid", "127.0.0.1:1", "token-3"),
		registered(consts.LocalClusterID.String(), "127.0.0.1:1", "token-4"),
		registered(noEndpoint.String(), "", "token-5"),
		registered(active.String(), "127.0.0.1:2", "token-6"),
	)
	p := newTestPool(t, Config{LocalDiscovery: &fakeDiscoverer{}, LocalCreds: insecure.NewCredentials(), Registry: registry})

	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)

	assert.ElementsMatch(t, []uuid.UUID{consts.LocalClusterID, active, deleting}, clusterIDs(p))
	assert.Equal(t, "127.0.0.1:1", getCluster(t, p, active).record.endpoint)
	assert.Nil(t, getCluster(t, p, consts.LocalClusterID).remote)
}

func TestPoolReplacesAClusterWhoseEndpointTLSOrTokenChanged(t *testing.T) {
	t.Parallel()

	for name, outdate := range map[string]func(cluster *management.Cluster_builder){
		"endpoint": func(c *management.Cluster_builder) { c.Endpoint = "127.0.0.1:1" },
		"tls":      func(c *management.Cluster_builder) { c.EndpointTls = true },
		"token":    func(c *management.Cluster_builder) { c.Token = "token-1" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			id := uuid.New()
			current := registered(id.String(), startEdge(t), "token")
			outdated := current
			outdate(&outdated)
			registry := &fakeRegistry{}
			registry.set(outdated)
			p := newTestPool(t, Config{Registry: registry})
			require.NoError(t, p.Start(t.Context()))
			syncClusters(t, p)
			old := getCluster(t, p, id)

			registry.set(current)
			syncClusters(t, p)

			replacement := getCluster(t, p, id)
			assert.NotSame(t, old, replacement)
			assert.True(t, replacement.Synced())
			assertClosed(t, old)
		})
	}
}

func TestPoolKeepsAChangedClusterVisibleWhileItsReplacementListsItsNodes(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), startEdge(t), "token"))
	p := newTestPool(t, Config{Registry: registry})
	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)
	old := getCluster(t, p, id)
	require.NoError(t, old.nodes.Sync(callContext(t)))

	listing, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	endpoint := startEdgeWith(t, func() {
		once.Do(func() {
			close(listing)
			<-release
		})
	})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	registry.set(registered(id.String(), endpoint, "token"))
	synced := make(chan error, 1)
	go func() { synced <- p.clusters.Sync(callContext(t)) }()

	select {
	case <-listing:
	case <-callContext(t).Done():
		require.Fail(t, "the replacement never listed its nodes")
	}
	during := getCluster(t, p, id)
	assert.Same(t, old, during)
	assert.True(t, during.Synced())
	releaseOnce()
	require.NoError(t, <-synced)

	replacement := getCluster(t, p, id)
	assert.NotSame(t, old, replacement)
	assert.True(t, replacement.Synced())
}

func TestPoolKeepsAChangedClusterUntilItsReplacementListsItsNodes(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	endpoint := startEdge(t, edgeapi.ClusterOrchestratorNode{NodeID: "node-1", ServiceInstanceID: "w1", ServiceHost: "10.0.0.1:5008"})
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), endpoint, "token"))
	p := newTestPool(t, Config{Registry: registry})
	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)
	kept := getCluster(t, p, id)
	require.NoError(t, kept.nodes.Sync(callContext(t)))

	registry.set(registered(id.String(), "127.0.0.1:1", "token"))
	syncClusters(t, p)

	assert.Same(t, kept, getCluster(t, p, id))
	assert.True(t, kept.Synced())
	assert.Len(t, kept.Nodes(), 1)

	registry.set(registered(id.String(), startEdge(t), "token"))
	syncClusters(t, p)

	assert.NotSame(t, kept, getCluster(t, p, id))
	assertClosed(t, kept)
}

func TestPoolKeepsAClusterWhoseOtherFieldsChanged(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), "127.0.0.1:1", "token"))
	p := newTestPool(t, Config{Registry: registry})
	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)
	first := getCluster(t, p, id)

	renamed := registered(id.String(), "127.0.0.1:1", "token")
	renamed.Name = "renamed"
	renamed.Etag = "etag-2"
	renamed.SandboxProxyDomain = new("sandbox.example.com")
	renamed.DeletionRequestedAt = timestamppb.Now()
	registry.set(renamed)
	syncClusters(t, p)

	assert.Same(t, first, getCluster(t, p, id))
}

func TestPoolRemovesAClusterNoLongerRegistered(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), "127.0.0.1:1", "token"))
	p := newTestPool(t, Config{LocalDiscovery: &fakeDiscoverer{}, LocalCreds: insecure.NewCredentials(), Registry: registry})
	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)
	removed := getCluster(t, p, id)

	registry.set()
	syncClusters(t, p)

	assert.Equal(t, []uuid.UUID{consts.LocalClusterID}, clusterIDs(p))
	assertClosed(t, removed)
}

func TestPoolKeepsEveryClusterWhenTheRegistryFails(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), "127.0.0.1:1", "token"))
	p := newTestPool(t, Config{LocalDiscovery: &fakeDiscoverer{}, LocalCreds: insecure.NewCredentials(), Registry: registry})
	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)
	local, remote := getCluster(t, p, consts.LocalClusterID), getCluster(t, p, id)

	registry.fail(errors.New("registry unavailable"))
	require.ErrorContains(t, p.clusters.Sync(callContext(t)), "registry unavailable")

	assert.Same(t, local, getCluster(t, p, consts.LocalClusterID))
	assert.Same(t, remote, getCluster(t, p, id))
}

func TestPoolHasTheLocalClusterWhileTheRegistryFails(t *testing.T) {
	t.Parallel()

	registry := &fakeRegistry{}
	registry.fail(errors.New("registry unavailable"))
	p := newTestPool(t, Config{LocalDiscovery: &fakeDiscoverer{}, LocalCreds: insecure.NewCredentials(), Registry: registry})

	require.NoError(t, p.Start(t.Context()))
	require.Error(t, p.clusters.Sync(callContext(t)))

	assert.Equal(t, []uuid.UUID{consts.LocalClusterID}, clusterIDs(p))
}

func TestPoolWithoutLocalDiscoveryOrRegistryIsEmpty(t *testing.T) {
	t.Parallel()

	p := newTestPool(t, Config{})

	require.NoError(t, p.Start(t.Context()))

	assert.Empty(t, p.Clusters())
}

func TestPoolIsSyncedOnceTheRegistryListedTheClusters(t *testing.T) {
	t.Parallel()

	assert.True(t, newTestPool(t, Config{}).Synced())

	registry := &fakeRegistry{}
	registry.fail(errors.New("registry unavailable"))
	p := newTestPool(t, Config{Registry: registry})
	assert.False(t, p.Synced())

	require.Error(t, p.clusters.Sync(callContext(t)))
	assert.False(t, p.Synced())

	registry.set()
	syncClusters(t, p)
	assert.True(t, p.Synced())
}

func TestClusterIsSyncedOnceItsNodesWereListed(t *testing.T) {
	t.Parallel()

	cluster := newLocalCluster(telemetry.NewNoopClient(), &fakeDiscoverer{}, insecure.NewCredentials(), time.Hour)
	t.Cleanup(func() { assert.NoError(t, cluster.Close(context.WithoutCancel(t.Context()))) })
	assert.False(t, cluster.Synced())

	require.NoError(t, cluster.nodes.Sync(callContext(t)))
	assert.True(t, cluster.Synced())
}

func TestLocalClusterNodesAreDialedDirectlyWithTheGivenCredentials(t *testing.T) {
	t.Parallel()

	response := &infogrpc.ServiceInfoResponse{
		NodeId:        "reported-node",
		ServiceId:     "service-1",
		ServiceStatus: infogrpc.ServiceInfoStatus_Healthy,
		ServiceRoles:  []infogrpc.ServiceInfoRole{infogrpc.ServiceInfoRole_Orchestrator},
		MaxSandboxes:  40,
	}
	discovery := &fakeDiscoverer{}
	discovery.set(instanceAt(t, serveInfo(t, response), "workload-1", "node-1"))
	creds := servicetest.NewCredentials()
	p := newTestPool(t, Config{LocalDiscovery: discovery, LocalCreds: creds})

	require.NoError(t, p.Start(t.Context()))
	local := getCluster(t, p, consts.LocalClusterID)
	require.NoError(t, local.nodes.Sync(callContext(t)))

	nodes := local.Nodes()
	require.Len(t, nodes, 1)
	assert.Equal(t, consts.LocalClusterID, nodes[0].ClusterID)
	assert.Equal(t, "workload-1", nodes[0].WorkloadID)
	assert.Equal(t, "node-1", nodes[0].NodeID)
	assert.Equal(t, "service-1", nodes[0].ServiceInstanceID)
	assert.True(t, nodes[0].IsOrchestrator)
	assert.True(t, proto.Equal(response, nodes[0].ServiceInfo), "got %v", nodes[0].ServiceInfo)
	assert.Positive(t, creds.Handshakes())

	discovery.set()
	require.NoError(t, local.nodes.Sync(callContext(t)))

	assert.Empty(t, local.Nodes())
}

func TestRemoteClusterNodesCarryTheTokenAndTheirWorkloadID(t *testing.T) {
	t.Parallel()

	endpoint := startEdge(t,
		edgeapi.ClusterOrchestratorNode{NodeID: "node-1", ServiceInstanceID: "w1", ServiceHost: "10.0.0.1:5008"},
		edgeapi.ClusterOrchestratorNode{NodeID: "node-2", ServiceInstanceID: "w2", ServiceHost: "10.0.0.2:5008"},
	)
	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), endpoint, "token"))
	p := newTestPool(t, Config{Registry: registry})

	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)
	remote := getCluster(t, p, id)
	require.NoError(t, remote.nodes.Sync(callContext(t)))

	_, hasLocal := p.Get(consts.LocalClusterID)
	assert.False(t, hasLocal)
	got := map[string]string{}
	for _, node := range remote.Nodes() {
		assert.Equal(t, id, node.ClusterID)
		assert.Equal(t, "token", node.ServiceInfo.GetNodeId())
		reported, err := node.InfoClient.ServiceInfo(callContext(t), &emptypb.Empty{})
		require.NoError(t, err)
		assert.Equal(t, "token", reported.GetNodeId())
		got[node.NodeID] = node.ServiceInstanceID
	}
	assert.Equal(t, map[string]string{"node-1": "w1", "node-2": "w2"}, got)
}

func TestPoolCloseClosesEveryCluster(t *testing.T) {
	t.Parallel()

	endpoint := startEdge(t, edgeapi.ClusterOrchestratorNode{NodeID: "node-1", ServiceInstanceID: "w1", ServiceHost: "10.0.0.1:5008"})
	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), endpoint, "token"))
	discovery := &fakeDiscoverer{}
	discovery.set(instanceAt(t, serveInfo(t, &infogrpc.ServiceInfoResponse{}), "workload-1", "node-1"))
	p := newTestPool(t, Config{LocalDiscovery: discovery, LocalCreds: insecure.NewCredentials(), Registry: registry})
	require.NoError(t, p.Start(t.Context()))
	syncClusters(t, p)
	local, remote := getCluster(t, p, consts.LocalClusterID), getCluster(t, p, id)
	require.NoError(t, local.nodes.Sync(callContext(t)))
	require.NoError(t, remote.nodes.Sync(callContext(t)))
	localNode, ok := local.nodes.Get("workload-1")
	require.True(t, ok)

	p.Close(callContext(t))

	require.Error(t, localNode.Sync(callContext(t)))
	assertClosed(t, remote)
	assert.Error(t, p.Start(t.Context()))
}
