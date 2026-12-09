//go:build !linux

package vsock

import (
	"errors"
	"net"
)

// Listen always fails here; envd serves TCP only.
func Listen(uint32) (net.Listener, error) {
	return nil, errors.New("vsock listener not supported on this OS")
}
