package handlers

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	sharedgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	statepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/state"
)

func newSchedulingClient(address string, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	return sharedgrpc.NewReadinessBalancedClient(address, creds, statepb.StateService_ServiceDesc.ServiceName, "scheduling-api")
}

// newNodeService is nil with the local discovery provider: it keys the local
// node by its discovery ID, not the ID the node reports, which is what
// scheduling-api returns.
func newNodeService(conn *grpc.ClientConn, provider string) nodepb.NodeServiceClient {
	if conn == nil || provider == cfg.ServiceDiscoveryProviderLocal {
		return nil
	}

	return nodepb.NewNodeServiceClient(conn)
}
