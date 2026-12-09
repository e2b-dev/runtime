package edge

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	edgeapi "github.com/e2b-dev/infra/packages/shared/pkg/http/edge"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

type metadataEchoServer struct {
	infogrpc.UnimplementedInfoServiceServer
}

func (metadataEchoServer) ServiceInfo(ctx context.Context, _ *emptypb.Empty) (*infogrpc.ServiceInfoResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	return &infogrpc.ServiceInfoResponse{
		ServiceId: strings.Join(md.Get(consts.EdgeRpcServiceInstanceIDHeader), ","),
		NodeId:    strings.Join(md.Get(consts.EdgeRpcAuthHeader), ","),
	}, nil
}

func fixedLimits(context.Context) (int, int) { return 1, 2 }

func newTestCluster(t *testing.T, endpoint string, endpointTLS bool, token string) *Cluster {
	t.Helper()

	cluster, err := NewCluster(telemetry.NewNoopClient(), uuid.New(), endpoint, endpointTLS, token, fixedLimits)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cluster.Close() })

	return cluster
}

func TestCluster_DiscoveryAuthenticatesWithTheToken(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/service-discovery" || r.Header.Get(consts.EdgeApiAuthHeader) != "token" {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(edgeapi.ClusterServiceDiscovery{Orchestrators: []edgeapi.ClusterOrchestratorNode{
			{NodeID: "node-1", ServiceInstanceID: "w1", ServiceHost: "10.0.0.1:5008"},
		}}))
	}))
	t.Cleanup(server.Close)
	endpoint := strings.TrimPrefix(server.URL, "http://")

	got, err := newTestCluster(t, endpoint, false, "token").Discovery.ListInstances(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []servicediscovery.Instance{
		{WorkloadID: "w1", NodeID: "node-1", IPAddress: "10.0.0.1", Backend: servicediscovery.BackendRemote},
	}, got)

	_, err = newTestCluster(t, endpoint, false, "wrong").Discovery.ListInstances(t.Context())
	require.Error(t, err)
}

func TestCluster_AcquireRoutesByWorkloadIDWithTheToken(t *testing.T) {
	t.Parallel()

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	infogrpc.RegisterInfoServiceServer(server, metadataEchoServer{})
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	cluster := newTestCluster(t, lis.Addr().String(), false, "token")

	for _, workloadID := range []string{"w1", "w2", "w3"} {
		conn, release, auth, err := cluster.Acquire(t.Context(), servicediscovery.Instance{WorkloadID: workloadID, NodeID: "node-" + workloadID})
		require.NoError(t, err)
		t.Cleanup(release)

		info, err := infogrpc.NewInfoServiceClient(conn).ServiceInfo(t.Context(), &emptypb.Empty{}, auth)
		require.NoError(t, err)
		assert.Equal(t, workloadID, info.GetServiceId())
		assert.Equal(t, "token", info.GetNodeId())
	}
}

func TestCluster_TLSEndpointNamesTheEndpointHostWithTLS12OrLater(t *testing.T) {
	t.Parallel()

	hellos := make(chan *tls.ClientHelloInfo, 1)
	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	tlsLis := tls.NewListener(lis, &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			select {
			case hellos <- hello:
			default:
			}

			return nil, errors.New("handshake captured")
		},
	})
	server := grpc.NewServer()
	go func() { _ = server.Serve(tlsLis) }()
	t.Cleanup(server.Stop)

	_, port, err := net.SplitHostPort(lis.Addr().String())
	require.NoError(t, err)
	cluster := newTestCluster(t, net.JoinHostPort("localhost", port), true, "token")

	conn, release, auth, err := cluster.Acquire(t.Context(), servicediscovery.Instance{WorkloadID: "w1"})
	require.NoError(t, err)
	t.Cleanup(release)

	_, err = infogrpc.NewInfoServiceClient(conn).ServiceInfo(t.Context(), &emptypb.Empty{}, auth)
	require.Error(t, err)

	hello := <-hellos
	assert.Equal(t, "localhost", hello.ServerName)
	assert.NotEmpty(t, hello.SupportedVersions)
	for _, version := range hello.SupportedVersions {
		assert.GreaterOrEqual(t, version, uint16(tls.VersionTLS12))
	}
}
