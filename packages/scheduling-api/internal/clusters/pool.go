package clusters

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/credentials"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/pool"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// Config selects the clusters of a Pool. Each interval is also the timeout of
// its sync round.
type Config struct {
	// LocalDiscovery, when set, lists the nodes of the local cluster, which are
	// dialed directly with LocalCreds.
	LocalDiscovery     servicediscovery.Discoverer
	LocalCreds         credentials.TransportCredentials
	LocalNodesInterval time.Duration

	// Registry, when set, lists the remote clusters, whose nodes are reached
	// through each cluster's edge.
	Registry            management.ClusterServiceClient
	RemoteNodesInterval time.Duration
	ClustersInterval    time.Duration
}

// Pool is the local cluster and every cluster registered in the registry.
type Pool struct {
	tel          *telemetry.Client
	featureFlags *featureflags.Client
	config       Config

	clusters *pool.Pool[record, *Cluster]
}

// record is what a cluster is built from. A cluster whose record changed is
// replaced.
type record struct {
	id          uuid.UUID
	endpoint    string
	endpointTLS bool
	token       string
}

// NewPool returns an empty pool. Its clusters run until Close.
func NewPool(tel *telemetry.Client, featureFlags *featureflags.Client, config Config) *Pool {
	p := &Pool{tel: tel, featureFlags: featureFlags, config: config}
	p.clusters = pool.New(pool.Source[record, *Cluster]{
		List:      p.list,
		ID:        func(r record) uuid.UUID { return r.id },
		Unchanged: func(r record, c *Cluster) bool { return r == c.record },
		Build:     func(_ context.Context, r record) (*Cluster, error) { return p.build(r) },
		// A replacement lists its nodes before it is visible, so a cluster
		// that has synced once never reports not synced again.
		PrepareReplacement: func(ctx context.Context, c *Cluster) error { return c.syncNodes(ctx) },
	})

	return p
}

// Start adds the local cluster and starts listing the remote ones. It fails
// once the pool is closed.
func (p *Pool) Start(ctx context.Context) error {
	if p.config.LocalDiscovery != nil {
		local := newLocalCluster(p.tel, p.config.LocalDiscovery, p.config.LocalCreds, p.config.LocalNodesInterval)
		if err := p.clusters.Add(ctx, local.ID, local); err != nil {
			return fmt.Errorf("failed to add the local cluster: %w", err)
		}
	}

	if p.config.Registry != nil && !p.clusters.Start(ctx, p.config.ClustersInterval, p.config.ClustersInterval, true, nil) {
		return errors.New("the cluster pool is closed")
	}

	return nil
}

func (p *Pool) Close(ctx context.Context) {
	p.clusters.Close(ctx)
}

// Synced reports whether the remote clusters have been listed once. Without
// a registry there is nothing to list.
func (p *Pool) Synced() bool {
	return p.config.Registry == nil || p.clusters.Synced()
}

func (p *Pool) Get(id uuid.UUID) (*Cluster, bool) {
	return p.clusters.Get(id)
}

func (p *Pool) Clusters() []*Cluster {
	items := p.clusters.Items()
	clusters := make([]*Cluster, 0, len(items))
	for _, cluster := range items {
		clusters = append(clusters, cluster)
	}

	return clusters
}

func (p *Pool) build(r record) (*Cluster, error) {
	if r.id == consts.LocalClusterID {
		return newLocalCluster(p.tel, p.config.LocalDiscovery, p.config.LocalCreds, p.config.LocalNodesInterval), nil
	}

	return newRemoteCluster(p.tel, r, featureflags.RemoteClusterConnectionLimits(p.featureFlags, r.id), p.config.RemoteNodesInterval)
}

// list returns every registered cluster, including one whose deletion is
// requested, and the local cluster. On error the pool keeps every cluster.
func (p *Pool) list(ctx context.Context) ([]record, error) {
	resp, err := p.config.Registry.ListClusters(ctx, management.ListClustersRequest_builder{}.Build())
	if err != nil {
		return nil, fmt.Errorf("failed to list clusters from the registry: %w", err)
	}

	records := make([]record, 0, len(resp.GetClusters())+1)
	seen := make(map[uuid.UUID]struct{}, len(resp.GetClusters()))
	for _, registered := range resp.GetClusters() {
		id, err := uuid.Parse(registered.GetClusterId())
		if err != nil || id == consts.LocalClusterID {
			logger.L().Warn(ctx, "Skipping registered cluster with an invalid ID", zap.String("cluster_id", registered.GetClusterId()), zap.Error(err))

			continue
		}
		if _, duplicate := seen[id]; duplicate {
			logger.L().Warn(ctx, "Skipping duplicate registered cluster", logger.WithClusterID(id))

			continue
		}
		if registered.GetEndpoint() == "" {
			logger.L().Warn(ctx, "Skipping registered cluster without an endpoint", logger.WithClusterID(id))

			continue
		}
		seen[id] = struct{}{}

		records = append(records, record{
			id:          id,
			endpoint:    registered.GetEndpoint(),
			endpointTLS: registered.GetEndpointTls(),
			token:       registered.GetToken(),
		})
	}

	if p.config.LocalDiscovery != nil {
		records = append(records, record{id: consts.LocalClusterID})
	}

	return records, nil
}
