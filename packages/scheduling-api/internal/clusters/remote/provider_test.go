package remote

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/http/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func newProvider(t *testing.T, registry *fakeRegistry) *Provider {
	t.Helper()

	return NewProvider(telemetry.NewNoopClient(), nil, registry)
}

func listClusters(t *testing.T, provider *Provider) []clusters.Cluster {
	t.Helper()

	got, err := provider.Clusters(callContext(t))
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, cluster := range got {
			_ = cluster.Close()
		}
	})

	return got
}

func onlyCluster(t *testing.T, provider *Provider) clusters.Cluster {
	t.Helper()

	got := listClusters(t, provider)
	require.Len(t, got, 1)

	return got[0]
}

func TestClustersReturnsEveryUsableRegisteredCluster(t *testing.T) {
	t.Parallel()

	active, deleting, noEndpoint := uuid.New(), uuid.New(), uuid.New()
	deletingCluster := registered(deleting.String(), "edge-2:443", true, "token-2")
	deletingCluster.DeletionRequestedAt = timestamppb.Now()
	registry := &fakeRegistry{}
	registry.set(
		registered(active.String(), "edge-1:443", true, "token-1").Build(),
		deletingCluster.Build(),
		registered("not-a-uuid", "edge-3:443", true, "token-3").Build(),
		registered(noEndpoint.String(), "", true, "token-4").Build(),
		registered(active.String(), "edge-5:443", true, "token-5").Build(),
	)

	got := listClusters(t, newProvider(t, registry))

	ids := make([]uuid.UUID, 0, len(got))
	for _, cluster := range got {
		ids = append(ids, cluster.ID)
		assert.NotNil(t, cluster.Discovery)
		assert.NotNil(t, cluster.Dial)
		assert.NotNil(t, cluster.Close)
		assert.True(t, cluster.Proxied)
	}
	assert.Equal(t, []uuid.UUID{active, deleting}, ids)
}

func TestRevisionChangesWithEndpointTLSAndTokenOnly(t *testing.T) {
	t.Parallel()

	id := uuid.NewString()
	base := revisionOf(registered(id, "edge:443", true, "secret-token").Build())

	for name, changed := range map[string]management.Cluster_builder{
		"endpoint": registered(id, "edge-2:443", true, "secret-token"),
		"tls":      registered(id, "edge:443", false, "secret-token"),
		"token":    registered(id, "edge:443", true, "other-token"),
	} {
		assert.NotEqual(t, base, revisionOf(changed.Build()), name)
	}

	same := registered(id, "edge:443", true, "secret-token")
	same.Name = "renamed"
	same.Etag = "etag-2"
	same.SandboxProxyDomain = new("sandbox.example.com")
	same.AuthOrgId = new("org")
	same.DeletionRequestedAt = timestamppb.Now()
	assert.Equal(t, base, revisionOf(same.Build()))
	assert.NotContains(t, base, "secret-token")
}

func TestClustersReusesAnUnchangedCluster(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), "edge:443", true, "token").Build())
	provider := newProvider(t, registry)

	first := onlyCluster(t, provider)
	renamed := registered(id.String(), "edge:443", true, "token")
	renamed.Name = "renamed"
	registry.set(renamed.Build())
	second := onlyCluster(t, provider)

	assert.Equal(t, first.Revision, second.Revision)
	assert.Same(t, first.Discovery, second.Discovery)
}

func TestClustersReplacesAChangedClusterAndItsCloseReleasesTheOldConnections(t *testing.T) {
	t.Parallel()

	id, endpoint := uuid.New(), startEdgeProxy(t)
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), endpoint, false, "token-1").Build())
	provider := newProvider(t, registry)

	first := onlyCluster(t, provider)
	oldClient, err := first.Dial(callContext(t), servicediscovery.Instance{WorkloadID: "w1"})
	require.NoError(t, err)
	_, err = oldClient.ServiceInfo(callContext(t))
	require.NoError(t, err)

	registry.set(registered(id.String(), endpoint, false, "token-2").Build())
	second := onlyCluster(t, provider)

	assert.NotEqual(t, first.Revision, second.Revision)
	assert.NotSame(t, first.Discovery, second.Discovery)

	require.NoError(t, first.Close())
	assert.Equal(t, connectivity.Shutdown, oldClient.State())
	_, err = first.Dial(callContext(t), servicediscovery.Instance{WorkloadID: "w2"})
	require.Error(t, err)

	newClient, err := second.Dial(callContext(t), servicediscovery.Instance{WorkloadID: "w1"})
	require.NoError(t, err)
	got, err := newClient.ServiceInfo(callContext(t))
	require.NoError(t, err)
	assert.Equal(t, "token-2", got.GetServiceId())
}

func TestClustersForgetsARemovedCluster(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	registry := &fakeRegistry{}
	registry.set(registered(id.String(), "edge:443", true, "token").Build())
	provider := newProvider(t, registry)

	first := onlyCluster(t, provider)
	registry.set()
	assert.Empty(t, listClusters(t, provider))
	registry.set(registered(id.String(), "edge:443", true, "token").Build())
	again := onlyCluster(t, provider)

	assert.Equal(t, first.Revision, again.Revision)
	assert.NotSame(t, first.Discovery, again.Discovery)
}

func TestClustersReturnsTheRegistryError(t *testing.T) {
	t.Parallel()

	registry := &fakeRegistry{err: errors.New("registry unavailable")}

	got, err := newProvider(t, registry).Clusters(callContext(t))

	require.ErrorContains(t, err, "registry unavailable")
	assert.Nil(t, got)
}

func TestDiscoveryListsTheEdgeNodesWithTheToken(t *testing.T) {
	t.Parallel()

	edgeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/service-discovery" || r.Header.Get(consts.EdgeApiAuthHeader) != "token" {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(edge.ClusterServiceDiscovery{Orchestrators: []edge.ClusterOrchestratorNode{
			{NodeID: "node-1", ServiceInstanceID: "w1", ServiceHost: "10.0.0.1:5008"},
			{NodeID: "node-2", ServiceInstanceID: "w2", ServiceHost: "10.0.0.2:5008"},
		}}))
	}))
	t.Cleanup(edgeServer.Close)
	endpoint := strings.TrimPrefix(edgeServer.URL, "http://")
	id, wrongTokenID := uuid.New(), uuid.New()
	registry := &fakeRegistry{}
	registry.set(
		registered(id.String(), endpoint, false, "token").Build(),
		registered(wrongTokenID.String(), endpoint, false, "wrong").Build(),
	)

	got := listClusters(t, newProvider(t, registry))
	require.Len(t, got, 2)

	instances, err := got[0].Discovery.ListInstances(callContext(t))
	require.NoError(t, err)
	assert.Equal(t, []servicediscovery.Instance{
		{WorkloadID: "w1", NodeID: "node-1", IPAddress: "10.0.0.1", Backend: servicediscovery.BackendRemote},
		{WorkloadID: "w2", NodeID: "node-2", IPAddress: "10.0.0.2", Backend: servicediscovery.BackendRemote},
	}, instances)

	_, err = got[1].Discovery.ListInstances(callContext(t))
	assert.Error(t, err)
}

func TestDialedNodesCarryTheTokenAndTheirWorkloadID(t *testing.T) {
	t.Parallel()

	registry := &fakeRegistry{}
	registry.set(registered(uuid.NewString(), startEdgeProxy(t), false, "token").Build())
	cluster := onlyCluster(t, newProvider(t, registry))

	for _, workloadID := range []string{"w1", "w2"} {
		client, err := cluster.Dial(callContext(t), servicediscovery.Instance{WorkloadID: workloadID, IPAddress: "10.0.0.1"})
		require.NoError(t, err)

		got, err := client.ServiceInfo(callContext(t))
		require.NoError(t, err)
		assert.Equal(t, workloadID, got.GetNodeId())
		assert.Equal(t, "token", got.GetServiceId())
	}
}
