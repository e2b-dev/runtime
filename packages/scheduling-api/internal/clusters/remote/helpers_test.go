package remote

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

type fakeRegistry struct {
	management.ClusterServiceClient

	mu       sync.Mutex
	clusters []*management.Cluster
	err      error
}

func (f *fakeRegistry) ListClusters(context.Context, *management.ListClustersRequest, ...grpc.CallOption) (*management.ListClustersResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return nil, f.err
	}

	return management.ListClustersResponse_builder{Clusters: f.clusters}.Build(), nil
}

func (f *fakeRegistry) set(clusters ...*management.Cluster) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.clusters = clusters
}

func registered(id, endpoint string, endpointTLS bool, token string) management.Cluster_builder {
	return management.Cluster_builder{ClusterId: id, Name: "cluster", Endpoint: endpoint, EndpointTls: endpointTLS, Token: token}
}

type edgeProxy struct {
	infogrpc.UnimplementedInfoServiceServer
}

func (edgeProxy) ServiceInfo(ctx context.Context, _ *emptypb.Empty) (*infogrpc.ServiceInfoResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	return &infogrpc.ServiceInfoResponse{
		NodeId:    strings.Join(md.Get(consts.EdgeRpcServiceInstanceIDHeader), ","),
		ServiceId: strings.Join(md.Get(consts.EdgeRpcAuthHeader), ","),
	}, nil
}

func startEdgeProxy(t *testing.T) string {
	t.Helper()

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	infogrpc.RegisterInfoServiceServer(server, edgeProxy{})
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	return lis.Addr().String()
}

func callContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	return ctx
}
