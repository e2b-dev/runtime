package remote

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// Provider lists the remote clusters registered in the cluster registry. Every
// registered cluster is returned, including one whose deletion is requested.
type Provider struct {
	tel          *telemetry.Client
	featureFlags *featureflags.Client
	registry     management.ClusterServiceClient

	mu       sync.Mutex
	clusters map[uuid.UUID]clusters.Cluster
}

var _ clusters.ClusterProvider = (*Provider)(nil)

func NewProvider(tel *telemetry.Client, featureFlags *featureflags.Client, registry management.ClusterServiceClient) *Provider {
	return &Provider{tel: tel, featureFlags: featureFlags, registry: registry, clusters: map[uuid.UUID]clusters.Cluster{}}
}

// Clusters returns the same Cluster for a cluster whose revision did not
// change. It never closes a Cluster: the caller closes one that it no longer
// gets with the same revision.
func (p *Provider) Clusters(ctx context.Context) ([]clusters.Cluster, error) {
	resp, err := p.registry.ListClusters(ctx, management.ListClustersRequest_builder{}.Build())
	if err != nil {
		return nil, fmt.Errorf("failed to list clusters from the registry: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	current := make(map[uuid.UUID]clusters.Cluster, len(resp.GetClusters()))
	out := make([]clusters.Cluster, 0, len(resp.GetClusters()))
	for _, registered := range resp.GetClusters() {
		id, err := uuid.Parse(registered.GetClusterId())
		if err != nil {
			logger.L().Warn(ctx, "Skipping registered cluster with an invalid ID", zap.String("cluster_id", registered.GetClusterId()), zap.Error(err))

			continue
		}
		if _, duplicate := current[id]; duplicate {
			logger.L().Warn(ctx, "Skipping duplicate registered cluster", logger.WithClusterID(id))

			continue
		}
		if registered.GetEndpoint() == "" {
			logger.L().Warn(ctx, "Skipping registered cluster without an endpoint", logger.WithClusterID(id))

			continue
		}

		cluster, ok := p.clusters[id]
		if revision := revisionOf(registered); !ok || cluster.Revision != revision {
			cluster, err = p.newCluster(id, revision, registered)
			if err != nil {
				logger.L().Error(ctx, "Skipping registered cluster", logger.WithClusterID(id), zap.Error(err))

				continue
			}
		}

		current[id] = cluster
		out = append(out, cluster)
	}
	p.clusters = current

	return out, nil
}

func revisionOf(registered *management.Cluster) string {
	return fmt.Sprintf("%s|%t|%x", registered.GetEndpoint(), registered.GetEndpointTls(), sha256.Sum256([]byte(registered.GetToken())))
}

func (p *Provider) newCluster(id uuid.UUID, revision string, registered *management.Cluster) (clusters.Cluster, error) {
	remote, err := edge.NewCluster(p.tel, id, registered.GetEndpoint(), registered.GetEndpointTls(), registered.GetToken(), featureflags.RemoteClusterConnectionLimits(p.featureFlags, id))
	if err != nil {
		return clusters.Cluster{}, err
	}

	return clusters.Cluster{
		ID:        id,
		Revision:  revision,
		Discovery: remote.Discovery,
		Dial: func(ctx context.Context, item servicediscovery.Instance) (*clusters.NodeClient, error) {
			conn, release, auth, err := remote.Acquire(ctx, item)
			if err != nil {
				return nil, err
			}

			return clusters.NewSharedNodeClient(conn, release, auth), nil
		},
		Close:   remote.Close,
		Proxied: true,
	}, nil
}
