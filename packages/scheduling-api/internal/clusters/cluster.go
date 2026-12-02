package clusters

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// Cluster is one cluster and its nodes, kept in step with its discovery.
type Cluster struct {
	ID uuid.UUID

	record   record
	nodes    *instances.Set[*instances.Instance]
	interval time.Duration

	// remote is nil for the local cluster, whose nodes each hold their own
	// connection.
	remote *edge.Cluster
}

// Node is a snapshot of one node of a cluster.
type Node struct {
	instances.Info

	ClusterID   uuid.UUID
	WorkloadID  string
	NodeID      string
	ServiceInfo *infogrpc.ServiceInfoResponse
	InfoClient  infogrpc.InfoServiceClient
}

func newLocalCluster(tel *telemetry.Client, discovery servicediscovery.Discoverer, creds credentials.TransportCredentials, interval time.Duration) *Cluster {
	id := consts.LocalClusterID
	create := func(ctx context.Context, sd servicediscovery.Instance) (*instances.Instance, error) {
		conn, err := grpc.NewClient(sd.Address(), instances.DialOptions(tel, creds)...)
		if err != nil {
			return nil, fmt.Errorf("failed to create node client for %s: %w", sd.Address(), err)
		}

		return instances.New(ctx, id, sd, infogrpc.NewInfoServiceClient(conn), conn.Close)
	}

	return &Cluster{
		ID:       id,
		record:   record{id: id},
		nodes:    instances.NewSet(id, discovery, create, nil),
		interval: interval,
	}
}

func newRemoteCluster(tel *telemetry.Client, r record, limits edge.Limits, interval time.Duration) (*Cluster, error) {
	remote, err := edge.NewCluster(tel, r.id, r.endpoint, r.endpointTLS, r.token, limits)
	if err != nil {
		return nil, err
	}

	return &Cluster{
		ID:       r.id,
		record:   r,
		nodes:    instances.NewSet(r.id, remote.Discovery, remoteNode(r.id, remote), nil),
		interval: interval,
		remote:   remote,
	}, nil
}

func remoteNode(clusterID uuid.UUID, remote *edge.Cluster) instances.CreateFunc[*instances.Instance] {
	return func(ctx context.Context, sd servicediscovery.Instance) (*instances.Instance, error) {
		conn, release, auth, err := remote.Acquire(ctx, sd)
		if err != nil {
			return nil, err
		}

		info := authorizedInfo{client: infogrpc.NewInfoServiceClient(conn), auth: auth}

		return instances.New(ctx, clusterID, sd, info, func() error {
			release()

			return nil
		})
	}
}

// authorizedInfo adds the edge authorization to every call.
type authorizedInfo struct {
	client infogrpc.InfoServiceClient
	auth   grpc.CallOption
}

func (a authorizedInfo) ServiceInfo(ctx context.Context, in *emptypb.Empty, opts ...grpc.CallOption) (*infogrpc.ServiceInfoResponse, error) {
	return a.client.ServiceInfo(ctx, in, append(opts, a.auth)...)
}

func (a authorizedInfo) ServiceStatusOverride(ctx context.Context, in *infogrpc.ServiceStatusChangeRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	return a.client.ServiceStatusOverride(ctx, in, append(opts, a.auth)...)
}

func (c *Cluster) Start(ctx context.Context) {
	c.nodes.Start(ctx, c.interval, c.interval, true)
}

func (c *Cluster) syncNodes(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.interval)
	defer cancel()

	return c.nodes.Sync(ctx)
}

func (c *Cluster) Close(ctx context.Context) error {
	c.nodes.Close(ctx)
	if c.remote != nil {
		return c.remote.Close()
	}

	return nil
}

// Synced reports whether the cluster's nodes have been listed once.
func (c *Cluster) Synced() bool {
	return c.nodes.Synced()
}

func (c *Cluster) Nodes() []Node {
	items := c.nodes.Items()
	nodes := make([]Node, 0, len(items))
	for _, instance := range items {
		info, serviceInfo := instance.Snapshot()
		nodes = append(nodes, Node{
			ClusterID:   c.ID,
			WorkloadID:  instance.WorkloadID(),
			NodeID:      instance.NodeID,
			Info:        info,
			ServiceInfo: serviceInfo,
			InfoClient:  instance.InfoClient(),
		})
	}

	return nodes
}
