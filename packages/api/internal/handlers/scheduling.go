package handlers

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	sharedgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	statepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/state"
)

func newSchedulingClient(address string, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	return sharedgrpc.NewReadinessBalancedClient(address, creds, statepb.StateService_ServiceDesc.ServiceName, "scheduling-api")
}
