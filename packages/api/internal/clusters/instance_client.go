package clusters

import (
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func createClient(tel *telemetry.Client, endpoint string, creds credentials.TransportCredentials) (*GRPCClient, error) {
	conn, err := grpc.NewClient(endpoint, instances.DialOptions(tel, creds)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create client client: %w", err)
	}

	return NewGRPCClient(conn, "cluster-orchestrator"), nil
}
