package apiserver

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func startInternalHealth(t *testing.T) (*grpc.Server, *internalHealthServer, string) {
	t.Helper()

	server := e2bgrpc.NewGRPCServer(telemetry.NewNoopClient())
	internalHealth := registerInternalHealth(server)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	return server, internalHealth, listener.Addr().String()
}

func healthClient(t *testing.T, addr string) healthv1.HealthClient {
	t.Helper()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return healthv1.NewHealthClient(conn)
}

func assertReadiness(t *testing.T, health healthv1.HealthClient, want healthv1.HealthCheckResponse_ServingStatus) {
	t.Helper()

	for _, service := range []string{internalReadinessService, "sandbox.reservation-ownership.v1"} {
		resp, err := health.Check(t.Context(), &healthv1.HealthCheckRequest{Service: service})
		require.NoError(t, err, service)
		assert.Equal(t, want, resp.GetStatus(), service)
	}
}

func TestInternalHealthReadinessFollowsStartupAndDrain(t *testing.T) {
	t.Parallel()

	_, internalHealth, addr := startInternalHealth(t)
	health := healthClient(t, addr)

	assertReadiness(t, health, healthv1.HealthCheckResponse_NOT_SERVING)

	balanced, err := e2bgrpc.NewReadinessBalancedClient(addr, insecure.NewCredentials(), internalReadinessService, "api")
	require.NoError(t, err)
	t.Cleanup(func() { _ = balanced.Close() })
	balancedHealth := healthv1.NewHealthClient(balanced)
	_, err = balancedHealth.Check(t.Context(), &healthv1.HealthCheckRequest{})
	require.Equal(t, codes.Unavailable, status.Code(err), "the readiness-balanced client must not route before startup finishes")

	internalHealth.SetReady()
	assertReadiness(t, health, healthv1.HealthCheckResponse_SERVING)
	_, err = balancedHealth.Check(t.Context(), &healthv1.HealthCheckRequest{}, grpc.WaitForReady(true))
	require.NoError(t, err, "the readiness-balanced client must route to a ready replica")

	internalHealth.Shutdown()
	internalHealth.SetReady()
	assertReadiness(t, health, healthv1.HealthCheckResponse_NOT_SERVING)
	assert.Eventually(t, func() bool {
		_, err := balancedHealth.Check(t.Context(), &healthv1.HealthCheckRequest{})

		return status.Code(err) == codes.Unavailable
	}, 5*time.Second, 10*time.Millisecond, "the readiness-balanced client must stop routing to a drained replica")
}

func TestInternalHealthStopWatchesLetsGracefulStopFinish(t *testing.T) {
	t.Parallel()

	server, internalHealth, addr := startInternalHealth(t)
	health := healthClient(t, addr)
	internalHealth.SetReady()

	watch, err := health.Watch(t.Context(), &healthv1.HealthCheckRequest{Service: internalReadinessService})
	require.NoError(t, err)
	first, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, healthv1.HealthCheckResponse_SERVING, first.GetStatus())

	internalHealth.Shutdown()
	drained, err := watch.Recv()
	require.NoError(t, err)
	assert.Equal(t, healthv1.HealthCheckResponse_NOT_SERVING, drained.GetStatus())

	internalHealth.StopWatches()
	_, err = watch.Recv()
	require.Equal(t, codes.Canceled, status.Code(err))

	start := time.Now()
	require.True(t, e2bgrpc.GracefulStopWithTimeout(server, 5*time.Second), "an open watch must not hold the graceful stop")
	assert.Less(t, time.Since(start), time.Second)
}
