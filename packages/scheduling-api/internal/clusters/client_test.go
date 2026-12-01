package clusters

import (
	"context"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls/servicetest"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func TestServiceInfoRoundTripsThroughTheCallerCredentials(t *testing.T) {
	t.Parallel()

	want := &infogrpc.ServiceInfoResponse{
		NodeId:        "node-1",
		ServiceId:     "service-1",
		ServiceStatus: infogrpc.ServiceInfoStatus_Healthy,
		ServiceRoles:  []infogrpc.ServiceInfoRole{infogrpc.ServiceInfoRole_Orchestrator},
	}
	creds := servicetest.NewCredentials()
	client, err := NewNodeClient(telemetry.NewNoopClient(), serveInfo(t, want), creds)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	got, err := client.ServiceInfo(callContext(t))
	require.NoError(t, err)

	assert.True(t, proto.Equal(want, got), "got %v", got)
	assert.Positive(t, creds.Handshakes())
	assert.Equal(t, connectivity.Ready, client.State())
}

func TestDialerConnectsToTheInstanceAddressWithTheGivenCredentials(t *testing.T) {
	t.Parallel()

	host, port, err := net.SplitHostPort(serveInfo(t, &infogrpc.ServiceInfoResponse{NodeId: "node-1"}))
	require.NoError(t, err)
	portNumber, err := strconv.ParseUint(port, 10, 16)
	require.NoError(t, err)
	creds := servicetest.NewCredentials()

	client, err := Dialer(telemetry.NewNoopClient(), creds)(callContext(t), servicediscovery.Instance{IPAddress: host, Port: uint16(portNumber)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	got, err := client.ServiceInfo(callContext(t))
	require.NoError(t, err)

	assert.Equal(t, "node-1", got.GetNodeId())
	assert.Positive(t, creds.Handshakes())
}

func TestNewNodeClientDoesNotDialUntilTheFirstCall(t *testing.T) {
	t.Parallel()

	creds := servicetest.NewCredentials()
	client, err := NewNodeClient(telemetry.NewNoopClient(), "127.0.0.1:1", creds)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	assert.Equal(t, connectivity.Idle, client.State())
	assert.Zero(t, creds.Handshakes())
}

func TestCloseShutsDownTheConnection(t *testing.T) {
	t.Parallel()

	client, err := NewNodeClient(telemetry.NewNoopClient(), serveInfo(t, &infogrpc.ServiceInfoResponse{}), servicetest.NewCredentials())
	require.NoError(t, err)

	_, err = client.ServiceInfo(callContext(t))
	require.NoError(t, err)

	require.NoError(t, client.Close())
	assert.Equal(t, connectivity.Shutdown, client.State())

	_, err = client.ServiceInfo(callContext(t))
	assert.Equal(t, codes.Canceled, status.Code(err))
}

type metadataInfoServer struct {
	infogrpc.UnimplementedInfoServiceServer
}

func (metadataInfoServer) ServiceInfo(ctx context.Context, _ *emptypb.Empty) (*infogrpc.ServiceInfoResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	return &infogrpc.ServiceInfoResponse{NodeId: strings.Join(md.Get("x-node"), ",")}, nil
}

func sharedConn(t *testing.T) *grpc.ClientConn {
	t.Helper()

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	infogrpc.RegisterInfoServiceServer(server, metadataInfoServer{})
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func TestSharedNodeClientAddsItsCallOptionsToEveryCall(t *testing.T) {
	t.Parallel()

	conn := sharedConn(t)
	first := NewSharedNodeClient(conn, func() {}, grpc.PerRPCCredentials(nodeHeader("node-1")))
	second := NewSharedNodeClient(conn, func() {}, grpc.PerRPCCredentials(nodeHeader("node-2")))

	for range 2 {
		got, err := first.ServiceInfo(callContext(t))
		require.NoError(t, err)
		assert.Equal(t, "node-1", got.GetNodeId())

		got, err = second.ServiceInfo(callContext(t))
		require.NoError(t, err)
		assert.Equal(t, "node-2", got.GetNodeId())
	}
	assert.Equal(t, connectivity.Ready, first.State())

	require.NoError(t, conn.Close())
	assert.Equal(t, connectivity.Shutdown, second.State())
}

func TestSharedNodeClientCloseReleasesOnceAndKeepsTheConnection(t *testing.T) {
	t.Parallel()

	conn := sharedConn(t)
	released := 0
	client := NewSharedNodeClient(conn, func() { released++ }, grpc.PerRPCCredentials(nodeHeader("node-1")))
	other := NewSharedNodeClient(conn, func() {}, grpc.PerRPCCredentials(nodeHeader("node-2")))

	_, err := client.ServiceInfo(callContext(t))
	require.NoError(t, err)

	require.NoError(t, client.Close())
	require.NoError(t, client.Close())

	assert.Equal(t, 1, released)
	assert.NotEqual(t, connectivity.Shutdown, conn.GetState())
	got, err := other.ServiceInfo(callContext(t))
	require.NoError(t, err)
	assert.Equal(t, "node-2", got.GetNodeId())
}

type nodeHeader string

func (h nodeHeader) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"x-node": string(h)}, nil
}

func (nodeHeader) RequireTransportSecurity() bool {
	return false
}
