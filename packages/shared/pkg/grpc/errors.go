package grpc

import (
	"fmt"

	"google.golang.org/grpc/status"
)

// UnwrapError formats a gRPC status error as "[Code] message" and returns any
// other error unchanged.
func UnwrapError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return err
	}

	return fmt.Errorf("[%s] %s", st.Code(), st.Message())
}
