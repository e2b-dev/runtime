package utils

import (
	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
)

func UnwrapGRPCError(err error) error {
	return e2bgrpc.UnwrapError(err)
}
