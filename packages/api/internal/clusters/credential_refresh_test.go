package clusters

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/connectivity"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
)

type recordList struct {
	mu      sync.Mutex
	records []Record
}

func (l *recordList) set(records ...Record) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = records
}

func (l *recordList) list(context.Context) ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.records), nil
}

func TestClusterSynchronizationRefreshesRemoteCredential(t *testing.T) {
	t.Parallel()
	var oldRequests, replacementRequests atomic.Int32
	edge := &edgeServer{instances: []string{"svc-a"}, grpcClients: map[string]struct{}{}, onDiscovery: func(r *http.Request) {
		switch r.Header.Get(consts.EdgeApiAuthHeader) {
		case "old-test-token":
			oldRequests.Add(1)
		case "replacement-test-token":
			replacementRequests.Add(1)
		}
	}}
	endpoint := edge.start(t)
	ctx, cancel := context.WithCancel(t.Context())
	records := &recordList{}
	pool := newLifecycleTestPool(cancel, records.list)
	t.Cleanup(func() { pool.Close(t.Context()) })
	record := Record{ID: uuid.New(), Endpoint: endpoint, Token: "old-test-token"}
	records.set(record)
	require.NoError(t, pool.clusters.Sync(ctx))
	old, ok := pool.GetClusterById(record.ID)
	require.True(t, ok)
	require.NoError(t, old.SyncInstances(ctx))
	require.Positive(t, oldRequests.Load())
	instance, ok := old.instances.Get("svc-a")
	require.True(t, ok, "the discovered instance joins over the shared connections")
	require.NoError(t, pool.clusters.Sync(ctx))
	unchanged, _ := pool.GetClusterById(old.ID)
	require.Same(t, old, unchanged)

	record.Token = "replacement-test-token"
	records.set(record)
	// One round retires the old cluster, closing the connections its
	// instances shared, and adds its replacement.
	require.NoError(t, pool.clusters.Sync(ctx))
	require.Equal(t, connectivity.Shutdown, instance.GetClient().Connection.GetState())
	replacement, ok := pool.GetClusterById(old.ID)
	require.True(t, ok)
	require.NotSame(t, old, replacement)
	require.NoError(t, replacement.SyncInstances(ctx))
	require.Positive(t, replacementRequests.Load())
}

// Local discovery does not use the database edge credential.
func TestRecordUnchangedKeepsTheLocalCluster(t *testing.T) {
	t.Parallel()

	require.True(t, recordUnchanged(Record{ID: consts.LocalClusterID, Token: "unused"}, &Cluster{ID: consts.LocalClusterID}))
}

// A cluster that moves to a new domain keeps its credential but changes its
// endpoint and sandbox domain; the pool replaces its clients with ones for
// the new endpoint, and sandboxes get the new domain.
func TestClusterSynchronizationFollowsAMovedEndpoint(t *testing.T) {
	t.Parallel()
	var oldRequests, movedRequests atomic.Int32
	serve := func(requests *atomic.Int32) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"orchestrators":[]}`))
		}))
		t.Cleanup(server.Close)

		return server
	}
	oldServer, movedServer := serve(&oldRequests), serve(&movedRequests)
	ctx, cancel := context.WithCancel(t.Context())
	records := &recordList{}
	pool := newLifecycleTestPool(cancel, records.list)
	t.Cleanup(func() { pool.Close(t.Context()) })
	oldDomain, movedDomain := "old.example.test", "moved.example.test"
	record := Record{ID: uuid.New(), Endpoint: strings.TrimPrefix(oldServer.URL, "http://"), Token: "test-token", SandboxProxyDomain: &oldDomain}
	records.set(record)
	require.NoError(t, pool.clusters.Sync(ctx))
	old, ok := pool.GetClusterById(record.ID)
	require.True(t, ok)
	require.NoError(t, old.SyncInstances(ctx))
	require.Positive(t, oldRequests.Load())

	record.Endpoint = strings.TrimPrefix(movedServer.URL, "http://")
	record.SandboxProxyDomain = &movedDomain
	records.set(record)
	require.NoError(t, pool.clusters.Sync(ctx))
	moved, ok := pool.GetClusterById(old.ID)
	require.True(t, ok)
	require.NotSame(t, old, moved)
	require.Equal(t, movedDomain, *moved.SandboxDomain)
	require.NoError(t, moved.SyncInstances(ctx))
	require.Positive(t, movedRequests.Load())
}
