package apiserver

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

// internalReadinessService is the health service a readiness-balanced client
// of the internal gRPC port watches. It is NOT_SERVING until startup finishes
// and again from the start of shutdown.
const internalReadinessService = "readiness"

type internalHealthServer struct {
	healthv1.UnimplementedHealthServer

	server      *health.Server
	watchesDone context.Context //nolint:containedctx // Ends every open Watch stream.
	stopWatches context.CancelFunc
}

func registerInternalHealth(server *grpc.Server) *internalHealthServer {
	watchesDone, stopWatches := context.WithCancel(context.Background())
	h := &internalHealthServer{
		server:      health.NewServer(),
		watchesDone: watchesDone,
		stopWatches: stopWatches,
	}
	h.server.SetServingStatus(internalReadinessService, healthv1.HealthCheckResponse_NOT_SERVING)
	h.server.SetServingStatus(sandboxtypes.ReservationOwnershipHealthService, healthv1.HealthCheckResponse_NOT_SERVING)
	healthv1.RegisterHealthServer(server, h)

	return h
}

// SetReady has no effect after Shutdown.
func (h *internalHealthServer) SetReady() {
	h.server.SetServingStatus(internalReadinessService, healthv1.HealthCheckResponse_SERVING)
	h.server.SetServingStatus(sandboxtypes.ReservationOwnershipHealthService, healthv1.HealthCheckResponse_SERVING)
}

// Shutdown turns every service NOT_SERVING for good. Open Watch streams stay
// open so that they receive the change.
func (h *internalHealthServer) Shutdown() {
	h.server.Shutdown()
}

// StopWatches ends every open and future Watch stream. Call it before a
// graceful stop, which otherwise waits for those streams.
func (h *internalHealthServer) StopWatches() {
	h.stopWatches()
}

func (h *internalHealthServer) Check(ctx context.Context, req *healthv1.HealthCheckRequest) (*healthv1.HealthCheckResponse, error) {
	return h.server.Check(ctx, req)
}

func (h *internalHealthServer) List(ctx context.Context, req *healthv1.HealthListRequest) (*healthv1.HealthListResponse, error) {
	return h.server.List(ctx, req)
}

func (h *internalHealthServer) Watch(req *healthv1.HealthCheckRequest, stream healthv1.Health_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stopAfter := context.AfterFunc(h.watchesDone, cancel)
	defer stopAfter()

	return h.server.Watch(req, &stoppableWatchStream{Health_WatchServer: stream, ctx: ctx})
}

type stoppableWatchStream struct {
	healthv1.Health_WatchServer

	ctx context.Context //nolint:containedctx // Replaces the stream's context.
}

func (s *stoppableWatchStream) Context() context.Context {
	return s.ctx
}
