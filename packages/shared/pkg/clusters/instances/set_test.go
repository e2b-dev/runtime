package instances

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

type staticDiscovery struct {
	servicediscovery.NoSync

	mu        sync.Mutex
	instances []servicediscovery.Instance
	err       error
}

func (d *staticDiscovery) set(instances ...servicediscovery.Instance) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.instances = instances
}

func (d *staticDiscovery) ListInstances(context.Context) ([]servicediscovery.Instance, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.instances, d.err
}

type closeCounter struct {
	mu     sync.Mutex
	closed map[string]int
}

func (c *closeCounter) count(workloadID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.closed[workloadID]
}

func (c *closeCounter) create(info *fakeInfoClient) CreateFunc[*Instance] {
	return func(_ context.Context, sd servicediscovery.Instance) (*Instance, error) {
		return From(uuid.Nil, sd, info, func() error {
			c.mu.Lock()
			defer c.mu.Unlock()

			if c.closed == nil {
				c.closed = map[string]int{}
			}
			c.closed[sd.WorkloadID]++

			return nil
		}), nil
	}
}

func newTestSet(t *testing.T, discovery servicediscovery.Discoverer, onInsert func()) (*Set[*Instance], *closeCounter) {
	t.Helper()

	closes := &closeCounter{}
	info := &fakeInfoClient{resp: &infogrpc.ServiceInfoResponse{ServiceStatus: infogrpc.ServiceInfoStatus_Healthy}}
	s := NewSet(uuid.New(), discovery, closes.create(info), onInsert)
	t.Cleanup(func() { s.Close(t.Context()) })

	return s, closes
}

func TestSet_ReplacesAProcessThatRestartedOnTheSameMachine(t *testing.T) {
	t.Parallel()

	s, _ := newTestSet(t, nil, nil)
	store := setStore[*Instance]{s}

	before := servicediscovery.Instance{WorkloadID: "alloc-1", NodeID: "node-a", IPAddress: "10.0.0.1"}
	store.PoolInsert(t.Context(), before)
	require.Len(t, s.Items(), 1)

	after := servicediscovery.Instance{WorkloadID: "alloc-2", NodeID: "node-a", IPAddress: "10.0.0.1"}
	assert.False(t, store.PoolExists(t.Context(), after))

	store.PoolInsert(t.Context(), after)

	dead, ok := s.Get("alloc-1")
	require.True(t, ok)
	live, ok := s.Get("alloc-2")
	require.True(t, ok)
	assert.False(t, store.SourceExists(t.Context(), []servicediscovery.Instance{after}, dead))
	assert.True(t, store.SourceExists(t.Context(), []servicediscovery.Instance{after}, live))
}

func TestSet_KeepsBothInstancesSharingAMachine(t *testing.T) {
	t.Parallel()

	s, _ := newTestSet(t, nil, nil)
	store := setStore[*Instance]{s}

	for _, i := range []servicediscovery.Instance{
		{WorkloadID: "alloc-1", NodeID: "node-a", IPAddress: "10.0.0.1"},
		{WorkloadID: "alloc-2", NodeID: "node-a", IPAddress: "10.0.0.2"},
	} {
		require.False(t, store.PoolExists(t.Context(), i))
		store.PoolInsert(t.Context(), i)
	}

	assert.Len(t, s.Items(), 2)
}

func TestSet_ReportsAJoinAfterTheInsert(t *testing.T) {
	t.Parallel()

	var joins atomic.Int32
	var s *Set[*Instance]
	s, _ = newTestSet(t, nil, func() {
		assert.NotEmpty(t, s.Items())
		joins.Add(1)
	})
	store := setStore[*Instance]{s}

	store.PoolInsert(t.Context(), servicediscovery.Instance{WorkloadID: "alloc-1", NodeID: "node-a"})
	require.Equal(t, int32(1), joins.Load())

	s.create = func(context.Context, servicediscovery.Instance) (*Instance, error) {
		return nil, errors.New("unreachable")
	}
	store.PoolInsert(t.Context(), servicediscovery.Instance{WorkloadID: "alloc-2", NodeID: "node-b"})
	assert.Equal(t, int32(1), joins.Load())
	assert.Len(t, s.Items(), 1)
}

func TestSet_SyncFollowsDiscovery(t *testing.T) {
	t.Parallel()

	discovery := &staticDiscovery{}
	s, closes := newTestSet(t, discovery, nil)

	discovery.set(
		servicediscovery.Instance{WorkloadID: "alloc-1", NodeID: "node-a"},
		servicediscovery.Instance{WorkloadID: "alloc-2", NodeID: "node-b"},
	)
	require.NoError(t, s.Sync(t.Context()))
	require.Len(t, s.Items(), 2)

	first, ok := s.Get("alloc-1")
	require.True(t, ok)
	assert.Equal(t, infogrpc.ServiceInfoStatus_Healthy, first.GetInfo().Status)
	second, ok := s.Get("alloc-2")
	require.True(t, ok)

	discovery.set(servicediscovery.Instance{WorkloadID: "alloc-2", NodeID: "node-b"})
	require.NoError(t, s.Sync(t.Context()))

	_, ok = s.Get("alloc-1")
	assert.False(t, ok)
	assert.Equal(t, 1, closes.count("alloc-1"))
	assert.Zero(t, closes.count("alloc-2"))

	still, ok := s.Get("alloc-2")
	require.True(t, ok)
	assert.Same(t, second, still)
	assert.Equal(t, "node-b", still.GetNodeID())
}

func TestSet_SyncReturnsTheDiscoveryError(t *testing.T) {
	t.Parallel()

	discovery := &staticDiscovery{err: errors.New("boom")}
	s, _ := newTestSet(t, discovery, nil)

	require.ErrorContains(t, s.Sync(t.Context()), "boom")
}

func TestSet_CloseClosesEveryInstance(t *testing.T) {
	t.Parallel()

	discovery := &staticDiscovery{}
	discovery.set(
		servicediscovery.Instance{WorkloadID: "alloc-1", NodeID: "node-a"},
		servicediscovery.Instance{WorkloadID: "alloc-2", NodeID: "node-b"},
	)
	closes := &closeCounter{}
	info := &fakeInfoClient{resp: &infogrpc.ServiceInfoResponse{}}
	s := NewSet(uuid.New(), discovery, closes.create(info), nil)
	require.NoError(t, s.Sync(t.Context()))

	s.Close(t.Context())

	assert.Equal(t, 1, closes.count("alloc-1"))
	assert.Equal(t, 1, closes.count("alloc-2"))
}

func TestSet_StartRunsTheInitialSync(t *testing.T) {
	t.Parallel()

	discovery := &staticDiscovery{}
	discovery.set(servicediscovery.Instance{WorkloadID: "alloc-1", NodeID: "node-a"})
	s, _ := newTestSet(t, discovery, nil)

	s.Start(t.Context(), time.Hour, time.Minute, true)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, ok := s.Get("alloc-1")
		assert.True(c, ok)
	}, time.Minute, time.Millisecond)
}
