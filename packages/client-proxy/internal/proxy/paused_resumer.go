package proxy

import (
	"context"

	catalog "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-catalog"
)

// SandboxResumer is the one call the resume flights share with the resumer
// they wrap.
type SandboxResumer interface {
	// Resume attempts to resume/start the sandbox and returns its route on
	// success: the orchestrator IP and, for a routed network, the placement
	// of the execution the API answered for. Callers share the result and
	// must not modify it.
	Resume(ctx context.Context, sandboxId string, sandboxPort uint64, trafficAccessToken string, envdAccessToken string) (*catalog.SandboxInfo, error)
}

// PausedSandboxResumer is the resumer main wires and initialises: Init
// observes the connection it holds. The proxy takes only SandboxResumer.
type PausedSandboxResumer interface {
	Init(ctx context.Context)
	SandboxResumer
}

type routeOnlyKey struct{}

// withRouteOnly marks a resume that only routes a sandbox already running, or
// running once the transition under way ends, and never starts one; a
// sandbox that would need a resume answers NotFound.
func withRouteOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, routeOnlyKey{}, true)
}

func isRouteOnly(ctx context.Context) bool {
	routeOnly, _ := ctx.Value(routeOnlyKey{}).(bool)

	return routeOnly
}
