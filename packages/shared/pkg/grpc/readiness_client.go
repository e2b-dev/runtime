package grpc

import (
	"encoding/json"
	"fmt"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/health" // Registers the client side of healthCheckConfig.
)

// NewReadinessBalancedClient dials nothing: grpc.NewClient only prepares the
// connection, so a backend that is down or not yet deployed cannot keep the API
// from starting. The hop is private and in-cluster; it dials through creds,
// plaintext while its mutual TLS mode is off, and carries no other credential.
// A call that may have reached the backend is never replayed by the transport.
// gRPC may still transparently retry a call that it knows never reached the
// server's application code.
//
// address is a gRPC target used as given. A plain "host:port" goes through
// the default DNS resolver. With a headless Service name every ready backend
// address becomes its own connection. The client resolves again whenever a
// connection closes, so a backend that rotates its connections by age lets it
// find replicas added later. backend names the backend in errors.
func NewReadinessBalancedClient(address string, creds credentials.TransportCredentials, readinessService, backend string) (*grpc.ClientConn, error) {
	// Calls are spread over every resolved backend address, and only to a
	// backend whose readiness health service reports SERVING. A backend without
	// the health service is still picked: gRPC treats its UNIMPLEMENTED answer
	// as healthy. grpc-go takes a default service config only as JSON.
	serviceConfig, err := json.Marshal(map[string]any{
		"loadBalancingConfig": []map[string]any{{"round_robin": struct{}{}}},
		"healthCheckConfig":   map[string]string{"serviceName": readinessService},
	})
	if err != nil {
		return nil, fmt.Errorf("encoding the %s service config: %w", backend, err)
	}

	conn, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(creds),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		// Turns off configured retries, whatever any service config says.
		grpc.WithDisableRetry(),
		// Keeps this caller's balancing and readiness policy: a resolver
		// cannot supply a service config that replaces it.
		grpc.WithDisableServiceConfig(),
		grpc.WithDefaultServiceConfig(string(serviceConfig)),
	)
	if err != nil {
		return nil, fmt.Errorf("creating the %s client: %w", backend, err)
	}

	return conn, nil
}
