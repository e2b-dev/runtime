package clusters

import (
	"context"
	"strconv"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	clickhouse "github.com/e2b-dev/infra/packages/clickhouse/pkg"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/pool"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/secretsstore/management"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/machineinfo"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

// NewTestPool builds a Pool pre-populated with the given clusters, for use in
// tests that need cluster lookups (e.g. GetClusterById) without spinning up a
// full synchronization loop.
func NewTestPool(clusters ...*Cluster) *Pool {
	m := make(map[uuid.UUID]*Cluster, len(clusters))
	for _, c := range clusters {
		m[c.ID] = c
	}

	return &Pool{clusters: pool.NewStatic[Record](m), localInstances: make(chan struct{}, 1)}
}

// NewTestCluster builds a minimal Cluster carrying just an ID and sandbox
// domain, for tests. Other collaborators (instances, synchronization,
// resources) are left nil.
func NewTestCluster(id uuid.UUID, sandboxDomain *string) *Cluster {
	return &Cluster{
		ID:            id,
		SandboxDomain: sandboxDomain,
	}
}

// NewTestMetricsCluster builds a Cluster whose resources read sandbox metrics
// from metrics as the local cluster does, for tests.
func NewTestMetricsCluster(id uuid.UUID, metrics clickhouse.SandboxQueriesProvider) *Cluster {
	return &Cluster{ID: id, resources: newLocalClusterResourceProvider(metrics, nil, nil, nil, nil, cfg.Config{})}
}

// NewTestClusterWithResources builds a Cluster whose logs and metrics come
// from resources, for tests.
func NewTestClusterWithResources(id uuid.UUID, resources ClusterResource) *Cluster {
	return &Cluster{ID: id, resources: resources}
}

func NewTestSecretStoreCluster(record Record, client management.SecretManagementServiceClient) *Cluster {
	return &Cluster{ID: record.ID, endpoint: record.Endpoint, endpointTLS: record.EndpointTls, secretStoreToken: record.SecretStoreToken, secretsManagement: client}
}

// NewTestSharedGRPCClient builds a client that issues its calls on conn the
// way a remote cluster's instances do, for tests: closing it retires the
// client and leaves conn open.
func NewTestSharedGRPCClient(conn *grpc.ClientConn) *GRPCClient {
	return newSharedGRPCClient(conn, "test", func() {})
}

// TestBuilder describes a template builder for NewTestBuilderCluster. An empty
// NodeID defaults to the builder's index; the zero Status is healthy.
type TestBuilder struct {
	Version string
	Machine machineinfo.MachineInfo
	Client  *GRPCClient
	NodeID  string
	Status  infogrpc.ServiceInfoStatus
}

// NewTestBuilderCluster builds a Cluster whose pool holds the given builders,
// for tests of builder selection.
func NewTestBuilderCluster(id uuid.UUID, builders ...TestBuilder) *Cluster {
	members := make([]*Instance, 0, len(builders))
	for i, b := range builders {
		key := b.NodeID
		if key == "" {
			key = strconv.Itoa(i)
		}
		members = append(members, newTestInstance(context.Background(), id, servicediscovery.Instance{WorkloadID: key, NodeID: key}, b.Client, &infogrpc.ServiceInfoResponse{
			ServiceVersion: b.Version,
			ServiceStatus:  b.Status,
			ServiceRoles:   []infogrpc.ServiceInfoRole{infogrpc.ServiceInfoRole_TemplateBuilder},
			MachineInfo: &infogrpc.MachineInfo{
				CpuArchitecture: b.Machine.CPUArchitecture,
				CpuFamily:       b.Machine.CPUFamily,
				CpuModel:        b.Machine.CPUModel,
				CpuModelName:    b.Machine.CPUModelName,
				CpuFlags:        b.Machine.CPUFlags,
			},
		}))
	}

	return &Cluster{ID: id, instances: newTestInstanceSet(id, members...)}
}

// newTestInstanceSet builds a set holding members, for tests. It never
// starts its sync loop.
func newTestInstanceSet(clusterID uuid.UUID, members ...*Instance) *instanceSet {
	byID := make(map[string]*Instance, len(members))
	discovered := make([]servicediscovery.Instance, 0, len(members))
	for _, m := range members {
		byID[m.WorkloadID()] = m
		discovered = append(discovered, servicediscovery.Instance{WorkloadID: m.WorkloadID(), NodeID: m.NodeID})
	}

	set := instances.NewSet(clusterID, listInstancesFunc{list: func(context.Context) ([]servicediscovery.Instance, error) {
		return discovered, nil
	}}, func(_ context.Context, sd servicediscovery.Instance) (*Instance, error) {
		return byID[sd.WorkloadID], nil
	}, nil)
	_ = set.Sync(context.Background())

	return set
}

// listInstancesFunc is a query-style discoverer: it answers every call
// directly, so it takes the shared no-op lifecycle half of the interface.
type listInstancesFunc struct {
	servicediscovery.NoSync

	list func(ctx context.Context) ([]servicediscovery.Instance, error)
}

func (f listInstancesFunc) ListInstances(ctx context.Context) ([]servicediscovery.Instance, error) {
	return f.list(ctx)
}

// newTestInstance builds an Instance whose one sync returned report, for tests.
func newTestInstance(ctx context.Context, clusterID uuid.UUID, sd servicediscovery.Instance, client *GRPCClient, report *infogrpc.ServiceInfoResponse) *Instance {
	core := instances.From(clusterID, sd, staticInfoClient{report: report}, func() error { return nil })
	_ = core.Sync(ctx)

	return &Instance{Instance: core, client: client}
}

type staticInfoClient struct {
	infogrpc.InfoServiceClient

	report *infogrpc.ServiceInfoResponse
}

func (c staticInfoClient) ServiceInfo(context.Context, *emptypb.Empty, ...grpc.CallOption) (*infogrpc.ServiceInfoResponse, error) {
	return c.report, nil
}
