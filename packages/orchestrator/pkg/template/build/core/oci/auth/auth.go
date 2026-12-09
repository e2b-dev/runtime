package auth

import (
	"context"
	"net/http"

	"github.com/google/go-containerregistry/pkg/v1/remote"

	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
)

// RegistryAuthProvider is an interface for different registry authentication providers
type RegistryAuthProvider interface {
	// GetAuthOption returns the remote.Option for authentication
	GetAuthOption(ctx context.Context) (remote.Option, error)
}

// NewAuthProvider is a factory function that creates the appropriate auth provider.
// When httpClient is non-nil, auth providers that make outbound HTTP calls (AWS ECR)
// route them through it.
func NewAuthProvider(registry *templatemanager.FromImageRegistry, httpClient *http.Client) RegistryAuthProvider {
	if registry == nil {
		return nil
	}

	switch auth := registry.GetType().(type) {
	case *templatemanager.FromImageRegistry_Aws:
		return NewAWSAuthProvider(auth.Aws, httpClient)
	case *templatemanager.FromImageRegistry_Gcp:
		return NewGCPAuthProvider(auth.Gcp)
	case *templatemanager.FromImageRegistry_General:
		return NewGeneralAuthProvider(auth.General)
	default:
		return nil
	}
}
