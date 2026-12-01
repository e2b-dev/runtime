package clusters

import (
	"context"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

// remoteInstanceClient returns a client for one instance, on the least-used
// connection. The instance keeps that connection until its client is closed.
func remoteInstanceClient(ctx context.Context, remote *edge.Cluster, item servicediscovery.Instance) (*GRPCClient, error) {
	conn, release, auth, err := remote.Acquire(ctx, item)
	if err != nil {
		return nil, err
	}

	return newSharedGRPCClient(conn, edge.ConnectionTarget, release, auth), nil
}
