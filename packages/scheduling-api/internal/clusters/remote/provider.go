package remote

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net/http"
	"sync"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	edgeapi "github.com/e2b-dev/infra/packages/shared/pkg/http/edge"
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
	endpoint, endpointTLS, token := registered.GetEndpoint(), registered.GetEndpointTls(), registered.GetToken()

	scheme := "http"
	if endpointTLS {
		scheme = "https"
	}

	httpClient, err := edgeapi.NewClientWithResponses(scheme+"://"+endpoint, edgeapi.WithRequestEditorFn(func(_ context.Context, req *http.Request) error {
		req.Header.Set(consts.EdgeApiAuthHeader, token)

		return nil
	}))
	if err != nil {
		return clusters.Cluster{}, fmt.Errorf("failed to create edge client for %s: %w", endpoint, err)
	}

	limits := func(ctx context.Context) (int, int) {
		return featureflags.GetRemoteClusterConnectionLimits(ctx, p.featureFlags, featureflags.ClusterContext(id))
	}
	conns := edge.NewConnections(id, endpoint, func() []grpc.DialOption { return p.dialOptions(endpoint, endpointTLS) }, limits)

	return clusters.Cluster{
		ID:        id,
		Revision:  revision,
		Discovery: servicediscovery.NewRemote(httpClient),
		Dial: func(ctx context.Context, item servicediscovery.Instance) (*clusters.NodeClient, error) {
			conn, release, err := conns.Acquire(ctx)
			if err != nil {
				return nil, err
			}
			auth := edge.Authorization{Token: token, ServiceInstanceID: item.WorkloadID, TLS: endpointTLS}

			return clusters.NewSharedNodeClient(conn, release, grpc.PerRPCCredentials(auth)), nil
		},
		Close:   conns.Close,
		Proxied: true,
	}, nil
}

func (p *Provider) dialOptions(endpoint string, endpointTLS bool) []grpc.DialOption {
	if !endpointTLS {
		return clusters.DialOptions(p.tel, insecure.NewCredentials())
	}

	// AWS ALB terminates TLS with 1.2 by default.
	creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})

	return append(clusters.DialOptions(p.tel, creds), grpc.WithAuthority(endpoint))
}
