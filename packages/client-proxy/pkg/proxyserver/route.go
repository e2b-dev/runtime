package proxyserver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"

	catalog "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-catalog"
)

var (
	// ErrSandboxNotFound is Runtime.LookupSandbox's answer for a sandbox the
	// catalog has no route for.
	ErrSandboxNotFound = errors.New("sandbox not found")
	// ErrSandboxRouteUnavailable is Runtime.LookupSandbox's answer for a
	// sandbox whose catalog record names no usable route.
	ErrSandboxRouteUnavailable = errors.New("sandbox route unavailable")
)

// SandboxRoute is where a sandbox's traffic goes.
type SandboxRoute struct {
	// Address is the host and port the traffic is sent to.
	Address string
	// ExecutionID is set only when Address is a Router's ingress endpoint:
	// the traffic then goes over Runtime.RouterTransport and asserts this
	// execution to the Router.
	ExecutionID string
}

// lookupSandbox returns the catalog lookup Runtime.LookupSandbox exposes. It
// routes like the proxy's own catalog hit, without the paused-sandbox resume.
func lookupSandbox(sandboxes catalog.SandboxesCatalog, orchestratorProxyPort uint16) func(ctx context.Context, sandboxID string) (SandboxRoute, error) {
	return func(ctx context.Context, sandboxID string) (SandboxRoute, error) {
		info, err := sandboxes.GetSandbox(ctx, sandboxID)
		if errors.Is(err, catalog.ErrSandboxNotFound) {
			return SandboxRoute{}, ErrSandboxNotFound
		}
		if err != nil {
			return SandboxRoute{}, fmt.Errorf("failed to get sandbox from catalog: %w", err)
		}

		return sandboxRoute(info, orchestratorProxyPort)
	}
}

func sandboxRoute(info *catalog.SandboxInfo, orchestratorProxyPort uint16) (SandboxRoute, error) {
	if placement := info.NetworkPlacement; placement != nil {
		switch placement.NetworkMode {
		case catalog.NetworkModeEgressRouter:
		case catalog.NetworkModeFullRouter:
			if info.ExecutionID == "" {
				return SandboxRoute{}, fmt.Errorf("%w: full-router placement without its execution", ErrSandboxRouteUnavailable)
			}
			if placement.IngressAddress == "" || placement.IngressPort == 0 || placement.IngressPort > math.MaxUint16 {
				return SandboxRoute{}, fmt.Errorf("%w: full-router placement without its Router's ingress", ErrSandboxRouteUnavailable)
			}

			return SandboxRoute{
				Address:     net.JoinHostPort(placement.IngressAddress, strconv.FormatUint(uint64(placement.IngressPort), 10)),
				ExecutionID: info.ExecutionID,
			}, nil
		default:
			return SandboxRoute{}, fmt.Errorf("%w: unsupported network mode %q", ErrSandboxRouteUnavailable, placement.NetworkMode)
		}
	}

	nodeIP := strings.TrimSpace(info.OrchestratorIP)
	if nodeIP == "" {
		return SandboxRoute{}, ErrSandboxRouteUnavailable
	}

	return SandboxRoute{Address: net.JoinHostPort(nodeIP, strconv.Itoa(int(orchestratorProxyPort)))}, nil
}
