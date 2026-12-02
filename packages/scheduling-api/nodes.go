package main

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	"github.com/e2b-dev/infra/packages/scheduling-api/internal/config"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/env"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/kube"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/planes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	localNodesInterval  = 20 * time.Second
	remoteNodesInterval = 5 * time.Second
	clustersInterval    = 15 * time.Second
)

type nodeDiscovery struct {
	pool *clusters.Pool
	conn *grpc.ClientConn

	stopSummaries context.CancelFunc
	summariesDone chan struct{}
}

// newNodeDiscovery returns nil when neither the local cluster's discovery nor
// CLUSTER_SERVICE_GRPC_ADDRESS is set. Nothing runs until start.
func newNodeDiscovery(ctx context.Context, cfg config.Config, tel *telemetry.Client, featureFlags *featureflags.Client, proc *mtls.Process) (*nodeDiscovery, error) {
	provider := cfg.LocalDiscoveryProvider()
	if provider == "" && cfg.ClusterServiceGrpcAddress == "" {
		logger.L().Info(ctx, "Node discovery is off; set SERVICE_DISCOVERY_PROVIDER or K8S_NAMESPACE for the local cluster or CLUSTER_SERVICE_GRPC_ADDRESS for remote clusters")

		return nil, nil
	}

	orchestratorCreds, clusterServiceCreds, err := newNodeCredentials(proc, cfg) //nolint:contextcheck // NewClientCredentials takes no context.
	if err != nil {
		return nil, err
	}

	poolConfig := clusters.Config{
		LocalNodesInterval:  localNodesInterval,
		RemoteNodesInterval: remoteNodesInterval,
		ClustersInterval:    clustersInterval,
	}

	if provider != "" {
		discovery, err := newLocalDiscovery(ctx, cfg, kube.NewClient)
		if err != nil {
			return nil, fmt.Errorf("node discovery initialization failed: %w", err)
		}
		poolConfig.LocalDiscovery = discovery
		poolConfig.LocalCreds = orchestratorCreds
	}

	var conn *grpc.ClientConn
	if cfg.ClusterServiceGrpcAddress != "" {
		conn, err = sharedgrpc.NewReadinessBalancedClient(cfg.ClusterServiceGrpcAddress, clusterServiceCreds, management.ClusterService_ServiceDesc.ServiceName, "cluster service")
		if err != nil {
			return nil, err
		}
		poolConfig.Registry = management.NewClusterServiceClient(conn)
	}

	logger.L().Info(ctx, "Node discovery is on",
		zap.Bool("local_cluster", poolConfig.LocalDiscovery != nil),
		zap.String("provider", provider),
		zap.Bool("remote_clusters", poolConfig.Registry != nil))

	return &nodeDiscovery{pool: clusters.NewPool(tel, featureFlags, poolConfig), conn: conn}, nil
}

// newLocalDiscovery lists the local cluster's orchestrators and template
// builders as one set, each process once. The planes can list one process
// under two workload IDs, for example a Nomad node and the template-manager
// allocation on it, so the set is deduplicated by address too.
func newLocalDiscovery(ctx context.Context, cfg config.Config, newKube planes.KubeClientFactory) (servicediscovery.Discoverer, error) {
	sd, err := planes.New(ctx, cfg.LocalDiscovery(), newKube, cfg.LocalDiscoveryProvider())
	if err != nil {
		return nil, err
	}

	return servicediscovery.NewUniqueAddresses(servicediscovery.NewMerged(sd.Nodes, sd.TemplateBuilders)), nil
}

func (d *nodeDiscovery) start(ctx context.Context) error {
	if err := d.pool.Start(ctx); err != nil {
		return err
	}

	summaryCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	d.stopSummaries = cancel
	d.summariesDone = make(chan struct{})
	go func() {
		defer close(d.summariesDone)
		logNodeChanges(summaryCtx, d.pool, clustersInterval)
	}()

	return nil
}

func (d *nodeDiscovery) close(ctx context.Context) {
	if d.stopSummaries != nil {
		d.stopSummaries()
		<-d.summariesDone
	}
	d.pool.Close(ctx)
	if d.conn != nil {
		if err := d.conn.Close(); err != nil {
			logger.L().Error(ctx, "Failed to close the cluster service connection", zap.Error(err))
		}
	}
}

func logNodeChanges(ctx context.Context, pool *clusters.Pool, interval time.Duration) {
	summaries := newNodeSummaries(logger.L())
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		nodes := make(map[uuid.UUID][]clusters.Node)
		for _, cluster := range pool.Clusters() {
			nodes[cluster.ID] = cluster.Nodes()
		}
		summaries.observe(ctx, nodes)
	}
}

type nodeSummary struct {
	nodes         int
	statuses      map[string]int
	orchestrators int
	builders      int
	notHealthy    int
}

func (s nodeSummary) equal(other nodeSummary) bool {
	return s.nodes == other.nodes &&
		s.orchestrators == other.orchestrators &&
		s.builders == other.builders &&
		s.notHealthy == other.notHealthy &&
		maps.Equal(s.statuses, other.statuses)
}

type nodeSummaries struct {
	log  logger.Logger
	last map[uuid.UUID]nodeSummary
}

func newNodeSummaries(log logger.Logger) *nodeSummaries {
	return &nodeSummaries{log: log, last: make(map[uuid.UUID]nodeSummary)}
}

func (s *nodeSummaries) observe(ctx context.Context, nodes map[uuid.UUID][]clusters.Node) {
	for id, clusterNodes := range nodes {
		summary := summarize(clusterNodes)
		if last, ok := s.last[id]; ok && last.equal(summary) {
			continue
		}
		s.last[id] = summary
		s.log.Info(ctx, "Cluster nodes changed",
			logger.WithClusterID(id),
			zap.Bool("local", id == consts.LocalClusterID),
			zap.Int("nodes", summary.nodes),
			zap.Any("statuses", summary.statuses),
			zap.Int("orchestrators", summary.orchestrators),
			zap.Int("builders", summary.builders),
			zap.Int("not_healthy", summary.notHealthy))
	}
	for id := range s.last {
		if _, ok := nodes[id]; !ok {
			delete(s.last, id)
			s.log.Info(ctx, "Cluster removed", logger.WithClusterID(id))
		}
	}
}

func summarize(nodes []clusters.Node) nodeSummary {
	summary := nodeSummary{nodes: len(nodes), statuses: make(map[string]int)}
	for _, node := range nodes {
		summary.statuses[node.Status.String()]++
		if node.Status != infogrpc.ServiceInfoStatus_Healthy {
			summary.notHealthy++
		}
		if node.IsOrchestrator {
			summary.orchestrators++
		}
		if node.IsBuilder {
			summary.builders++
		}
	}

	return summary
}

// newNodeCredentials builds the orchestrator hop for the local cluster and
// the cluster service hop for the remote clusters, each only when its part is
// on. Remote nodes are dialed through each cluster's edge, not on the
// orchestrator hop.
func newNodeCredentials(proc *mtls.Process, cfg config.Config) (orchestrator, clusterService credentials.TransportCredentials, err error) {
	if cfg.LocalDiscoveryProvider() != "" {
		hop, err := proc.Hop("orchestrator", "", cfg.Orchestrator)
		if err != nil {
			return nil, nil, fmt.Errorf("orchestrator TLS initialization failed: %w", err)
		}
		orchestrator = mtls.NewClientCredentials(hop)
	}
	if cfg.ClusterServiceGrpcAddress != "" {
		clusterService, err = mtls.ClusterServiceCredentials(proc, cfg.ClusterService, cfg.ClusterServiceGrpcAddress, env.IsLocal())
		if err != nil {
			return nil, nil, fmt.Errorf("cluster service TLS initialization failed: %w", err)
		}
	}

	return orchestrator, clusterService, nil
}
