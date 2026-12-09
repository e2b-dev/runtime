package servicediscovery

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUniqueAddresses_KeepsTheFirstInstanceOfEachAddress(t *testing.T) {
	t.Parallel()

	inner := &stubDiscovery{nodes: []Instance{
		{WorkloadID: "aaaaaaaa", NodeID: "node-a", IPAddress: "10.0.0.1", Port: 5008, Backend: BackendNomad},
		{WorkloadID: "alloc-1", NodeID: "node-a", IPAddress: "10.0.0.1", Port: 5008, Backend: BackendNomad},
		{WorkloadID: "alloc-2", NodeID: "node-a", IPAddress: "10.0.0.1", Port: 5009, Backend: BackendNomad},
		{WorkloadID: "alloc-3", NodeID: "node-a", IPAddress: "10.0.0.2", Port: 5008, Backend: BackendNomad},
	}}

	instances, err := NewUniqueAddresses(inner).ListInstances(t.Context())
	require.NoError(t, err)

	assert.Equal(t, []Instance{
		{WorkloadID: "aaaaaaaa", NodeID: "node-a", IPAddress: "10.0.0.1", Port: 5008, Backend: BackendNomad},
		{WorkloadID: "alloc-2", NodeID: "node-a", IPAddress: "10.0.0.1", Port: 5009, Backend: BackendNomad},
		{WorkloadID: "alloc-3", NodeID: "node-a", IPAddress: "10.0.0.2", Port: 5008, Backend: BackendNomad},
	}, instances)
}

func TestUniqueAddresses_PropagatesTheListingError(t *testing.T) {
	t.Parallel()

	listErr := errors.New("nomad unreachable")

	_, err := NewUniqueAddresses(&stubDiscovery{err: listErr}).ListInstances(t.Context())
	require.ErrorIs(t, err, listErr)
}

func TestUniqueAddresses_ForwardsTheLifecycle(t *testing.T) {
	t.Parallel()

	inner := &stubDiscovery{}
	d := NewUniqueAddresses(inner)
	d.Start(t.Context())
	d.Stop(t.Context())

	assert.True(t, inner.started)
	assert.True(t, inner.stopped)
}
