package clusters

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/credentials"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/db/client"
	clickhouse "github.com/e2b-dev/infra/packages/clickhouse/pkg"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/pool"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	clustersgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/logs/loki"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	clustersSyncInterval = 15 * time.Second
	clusterSyncTimeout   = 5 * time.Second
)

// Record is a remote cluster as the cluster service stores it.
type Record struct {
	ID                 uuid.UUID
	Endpoint           string
	EndpointTls        bool
	Token              string
	SecretStoreToken   string
	SandboxProxyDomain *string
	AuthOrgID          *string
}

type Pool struct {
	clusters *pool.Pool[Record, *Cluster]
	source   clusterSource
	cancel   context.CancelFunc

	startupReady     chan struct{}
	startupReadyOnce sync.Once

	// localInstances carries one token per batch of joins to the local
	// cluster's registry.
	localInstances chan struct{}
}

func localClusterConfig() *Record {
	return &Record{
		ID:                 consts.LocalClusterID,
		EndpointTls:        false,
		SandboxProxyDomain: nil,
	}
}

func NewPool(
	ctx context.Context,
	tel *telemetry.Client,
	db *client.Client,
	clusterService clustersgrpc.ClusterServiceClient,
	localDiscovery servicediscovery.Discoverer,
	queryMetricsProvider clickhouse.Clickhouse,
	queryLogsProvider *loki.LokiQueryProvider,
	sandboxLogsReader ClickhouseLogsReader,
	featureFlags *featureflags.Client,
	config cfg.Config,
	localCreds credentials.TransportCredentials,
) (*Pool, error) {
	poolCtx, cancel := context.WithCancel(ctx)
	source := clusterSource{
		config:               config,
		db:                   db,
		clusterService:       clusterService,
		tel:                  tel,
		local:                localClusterConfig(),
		localDiscovery:       localDiscovery,
		queryLogsProvider:    queryLogsProvider,
		queryMetricsProvider: queryMetricsProvider,
		sandboxLogsReader:    sandboxLogsReader,
		featureFlags:         featureFlags,
		localCreds:           localCreds,
	}
	p := newPool(cancel, source, source.list)

	startup := &startupSource{list: source.list, local: source.local}
	coordinator := newStartupCoordinator(
		func(inventoryCtx context.Context) ([]Record, error) {
			return p.initialInventory(inventoryCtx, startup.inventory)
		},
		p.startInitialRemoteCluster,
		p.finishStartup,
	)
	go coordinator.Start(poolCtx)

	return p, nil
}

func newPool(cancel context.CancelFunc, source clusterSource, list func(context.Context) ([]Record, error)) *Pool {
	p := &Pool{
		source:         source,
		cancel:         cancel,
		startupReady:   make(chan struct{}),
		localInstances: make(chan struct{}, 1),
	}
	p.source.onLocalInstance = p.notifyLocalInstance
	p.clusters = pool.New(pool.Source[Record, *Cluster]{
		List:      list,
		ID:        func(record Record) uuid.UUID { return record.ID },
		Unchanged: recordUnchanged,
		Build: func(_ context.Context, record Record) (*Cluster, error) {
			return p.source.newCluster(record)
		},
	})

	return p
}

func (p *Pool) GetClusterById(id uuid.UUID) (*Cluster, bool) {
	return p.clusters.Get(id)
}

func (p *Pool) GetClusters() map[string]*Cluster {
	return p.clusters.Items()
}

// LocalInstanceJoined delivers a token after an instance joins the local
// cluster's registry. Tokens coalesce, so one receive can stand for several
// joins, and a token sent before anyone receives waits for the first receiver.
func (p *Pool) LocalInstanceJoined() <-chan struct{} {
	return p.localInstances
}

func (p *Pool) notifyLocalInstance() {
	select {
	case p.localInstances <- struct{}{}:
	default:
	}
}

// StartupReady closes after the first successful inventory and every remote
// target in that inventory has applied a snapshot or exhausted startup retries.
func (p *Pool) StartupReady() <-chan struct{} {
	return p.startupReady
}

func (p *Pool) Close(ctx context.Context) {
	p.clusters.Close(ctx)
	p.cancel()
}

type clusterSource struct {
	db                   *client.Client
	tel                  *telemetry.Client
	local                *Record
	localDiscovery       servicediscovery.Discoverer
	queryMetricsProvider clickhouse.Clickhouse
	queryLogsProvider    *loki.LokiQueryProvider
	sandboxLogsReader    ClickhouseLogsReader
	featureFlags         *featureflags.Client
	config               cfg.Config
	localCreds           credentials.TransportCredentials
	onLocalInstance      func()

	// clusterService is nil when none is configured, which leaves the local
	// cluster as the only one.
	clusterService clustersgrpc.ClusterServiceClient
}

func (d clusterSource) list(ctx context.Context) ([]Record, error) {
	entries := make([]Record, 0)
	if d.clusterService != nil {
		remote, err := assignedRemoteClusters(ctx, d.db, d.clusterService)
		if err != nil {
			return nil, err
		}
		entries = append(entries, remote...)
	}

	// Append local cluster if provided
	if d.local != nil {
		entries = append(entries, *d.local)
	}

	return entries, nil
}

// recordUnchanged reports whether p still serves item. A replacement
// deployment keeps its cluster ID but rotates the edge credential, and a
// cluster that moves domain changes its endpoint and sandbox domain; the pool
// then replaces the cluster, retiring its old clients.
func recordUnchanged(item Record, p *Cluster) bool {
	sameDomain := (item.SandboxProxyDomain == nil) == (p.SandboxDomain == nil) &&
		(item.SandboxProxyDomain == nil || *item.SandboxProxyDomain == *p.SandboxDomain)

	return item.ID == consts.LocalClusterID || (item.Token == p.edgeToken && item.SecretStoreToken == p.secretStoreToken && item.Endpoint == p.endpoint &&
		item.EndpointTls == p.endpointTLS && sameDomain)
}

func (d clusterSource) newCluster(cluster Record) (*Cluster, error) {
	if cluster.ID == consts.LocalClusterID {
		return newLocalCluster(d.tel, d.localDiscovery, d.queryMetricsProvider, d.queryLogsProvider, d.sandboxLogsReader, d.featureFlags, d.config, d.localCreds, d.onLocalInstance), nil
	}

	return newRemoteCluster(d.tel, d.featureFlags, cluster)
}

func (p *Pool) initialInventory(ctx context.Context, list func(context.Context) ([]Record, error)) ([]Record, error) {
	clusters, err := list(ctx)
	if err != nil {
		return nil, err
	}

	targets := make([]Record, 0, len(clusters))
	for _, cluster := range clusters {
		if cluster.ID != consts.LocalClusterID {
			targets = append(targets, cluster)

			continue
		}

		local, localErr := p.source.newCluster(cluster)
		if localErr != nil {
			return nil, localErr
		}
		if err := p.clusters.Add(ctx, local.ID, local); err != nil {
			return nil, err
		}
	}

	return targets, nil
}

func (p *Pool) startInitialRemoteCluster(ctx context.Context, cluster Record) error {
	c, err := p.source.newCluster(cluster)
	if err != nil {
		return err
	}

	if err := c.SyncInstances(ctx); err != nil {
		_ = c.Close(ctx)

		return err
	}

	// The snapshot is already applied, so the periodic loop starts at its first
	// scheduled tick rather than repeating discovery now.
	c.initialSync = syncOnNextTick
	if err := p.clusters.Add(ctx, c.ID, c); err != nil {
		_ = c.Close(ctx)

		return err
	}

	return nil
}

func (p *Pool) finishStartup(ctx context.Context) {
	p.startupReadyOnce.Do(func() {
		p.clusters.Start(ctx, clustersSyncInterval, clusterSyncTimeout, false, func() { close(p.startupReady) })
	})
}

// errClusterList marks a cluster list the cluster service failed to answer.
var errClusterList = errors.New("the cluster service did not list the clusters")

// assignedRemoteClusters lists the stored clusters a team references: a
// cluster no team uses has nothing for the pool to schedule.
func assignedRemoteClusters(ctx context.Context, db *client.Client, clusterService clustersgrpc.ClusterServiceClient) ([]Record, error) {
	assigned, err := db.ListAssignedClusterIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("list assigned cluster IDs: %w", err)
	}
	if len(assigned) == 0 {
		return nil, nil
	}
	isAssigned := make(map[uuid.UUID]struct{}, len(assigned))
	for _, id := range assigned {
		isAssigned[id] = struct{}{}
	}

	resp, err := clusterService.ListClusters(ctx, clustersgrpc.ListClustersRequest_builder{}.Build())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errClusterList, err)
	}

	records := make([]Record, 0, len(assigned))
	for _, cluster := range resp.GetClusters() {
		id, err := uuid.Parse(cluster.GetClusterId())
		if err != nil {
			return nil, fmt.Errorf("parse cluster ID %q: %w", cluster.GetClusterId(), err)
		}
		if _, ok := isAssigned[id]; !ok {
			continue
		}
		records = append(records, recordFromCluster(id, cluster))
	}

	return records, nil
}

func recordFromCluster(id uuid.UUID, cluster *clustersgrpc.Cluster) Record {
	record := Record{
		ID:               id,
		Endpoint:         cluster.GetEndpoint(),
		EndpointTls:      cluster.GetEndpointTls(),
		Token:            cluster.GetToken(),
		SecretStoreToken: cluster.GetSecretStoreToken(),
	}
	if cluster.HasSandboxProxyDomain() {
		record.SandboxProxyDomain = new(cluster.GetSandboxProxyDomain())
	}
	if cluster.HasAuthOrgId() {
		record.AuthOrgID = new(cluster.GetAuthOrgId())
	}

	return record
}
