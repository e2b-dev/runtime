package clusters

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	edgeapi "github.com/e2b-dev/infra/packages/shared/pkg/http/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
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

func (f *fakeRegistry) set(clusters ...management.Cluster_builder) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.clusters, f.err = nil, nil
	for _, cluster := range clusters {
		f.clusters = append(f.clusters, cluster.Build())
	}
}

func (f *fakeRegistry) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.err = err
}

func registered(id, endpoint, token string) management.Cluster_builder {
	return management.Cluster_builder{ClusterId: id, Name: "cluster", Endpoint: endpoint, Token: token}
}

type fakeDiscoverer struct {
	servicediscovery.NoSync

	mu        sync.Mutex
	instances []servicediscovery.Instance
}

func (d *fakeDiscoverer) ListInstances(context.Context) ([]servicediscovery.Instance, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]servicediscovery.Instance(nil), d.instances...), nil
}

func (d *fakeDiscoverer) set(instances ...servicediscovery.Instance) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.instances = instances
}

type staticInfoServer struct {
	infogrpc.UnimplementedInfoServiceServer

	response *infogrpc.ServiceInfoResponse
}

func (s staticInfoServer) ServiceInfo(context.Context, *emptypb.Empty) (*infogrpc.ServiceInfoResponse, error) {
	return s.response, nil
}

func serveInfo(t *testing.T, response *infogrpc.ServiceInfoResponse) string {
	t.Helper()

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	infogrpc.RegisterInfoServiceServer(server, staticInfoServer{response: response})
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	return lis.Addr().String()
}

type edgeEchoServer struct {
	infogrpc.UnimplementedInfoServiceServer
}

func (edgeEchoServer) ServiceInfo(ctx context.Context, _ *emptypb.Empty) (*infogrpc.ServiceInfoResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	return &infogrpc.ServiceInfoResponse{
		ServiceId: strings.Join(md.Get(consts.EdgeRpcServiceInstanceIDHeader), ","),
		NodeId:    strings.Join(md.Get(consts.EdgeRpcAuthHeader), ","),
	}, nil
}

func startEdge(t *testing.T, nodes ...edgeapi.ClusterOrchestratorNode) string {
	t.Helper()

	return startEdgeWith(t, func() {}, nodes...)
}

func startEdgeWith(t *testing.T, onDiscovery func(), nodes ...edgeapi.ClusterOrchestratorNode) string {
	t.Helper()

	grpcServer := grpc.NewServer()
	infogrpc.RegisterInfoServiceServer(grpcServer, edgeEchoServer{})
	t.Cleanup(grpcServer.Stop)

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			grpcServer.ServeHTTP(w, r)

			return
		}
		if r.URL.Path != "/v1/service-discovery" || r.Header.Get(consts.EdgeApiAuthHeader) != "token" {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}
		onDiscovery()
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(edgeapi.ClusterServiceDiscovery{Orchestrators: nodes}))
	}))
	server.Config.Protocols = &http.Protocols{}
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)

	return strings.TrimPrefix(server.URL, "http://")
}

func newTestPool(t *testing.T, config Config) *Pool {
	t.Helper()

	config.LocalNodesInterval, config.RemoteNodesInterval, config.ClustersInterval = time.Hour, time.Hour, time.Hour
	p := NewPool(telemetry.NewNoopClient(), nil, config)
	t.Cleanup(func() { p.Close(context.WithoutCancel(t.Context())) })

	return p
}

func callContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)

	return ctx
}
