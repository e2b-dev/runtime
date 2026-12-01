package clusters

import (
	"context"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

// Cluster is what a ClusterProvider knows about one cluster: how to find its
// nodes and how to connect to them.
type Cluster struct {
	ID uuid.UUID
	// Revision changes whenever Discovery or Dial would need new connections.
	// A provider returns the same Cluster, resources included, while its
	// revision is unchanged. It holds no secrets.
	Revision  string
	Discovery servicediscovery.Discoverer
	Dial      DialFunc
	// Proxied is set when nodes are reached through a proxy that routes each
	// call by workload ID, so their addresses do not identify them.
	Proxied bool
	// Close releases what the provider created for this revision. The caller
	// calls it once it has closed every client from Dial and the cluster is no
	// longer returned with this revision. Nil when there is nothing to release.
	Close func() error
}

type ClusterProvider interface {
	// Clusters returns every current cluster. On error the caller keeps the
	// clusters it has.
	Clusters(ctx context.Context) ([]Cluster, error)
}
