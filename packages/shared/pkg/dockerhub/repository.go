package dockerhub

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"

	"github.com/e2b-dev/infra/packages/shared/pkg/env"
)

type RemoteRepositoryProvider string

// ErrRepositoryAccessDenied identifies failures of the platform's registry credentials.
var ErrRepositoryAccessDenied = errors.New("configured image proxy is unavailable")

const (
	GCPStorageProvider   RemoteRepositoryProvider = "GCP_REMOTE_REPOSITORY"
	AWSStorageProvider   RemoteRepositoryProvider = "AWS_ECR"
	AzureStorageProvider RemoteRepositoryProvider = "AZURE_ACR"
	LocalStorageProvider RemoteRepositoryProvider = "Local"

	DefaultRegistryProvider RemoteRepositoryProvider = GCPStorageProvider

	storageProviderEnv         = "DOCKERHUB_REMOTE_REPOSITORY_PROVIDER"
	storageRemoteRepositoryURL = "DOCKERHUB_REMOTE_REPOSITORY_URL"

	setupTimeout = 10 * time.Second
)

type RemoteRepository interface {
	GetImage(ctx context.Context, tag string, platform containerregistry.Platform) (containerregistry.Image, error)
	Close() error
}

type repoOptions struct {
	transport http.RoundTripper
}

// Option configures a RemoteRepository.
type Option func(*repoOptions)

// WithTransport sets the HTTP RoundTripper used for registry and blob pulls.
func WithTransport(rt http.RoundTripper) Option {
	return func(o *repoOptions) { o.transport = rt }
}

func applyRepoOptions(opts []Option) repoOptions {
	var cfg repoOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return cfg
}

func GetRemoteRepository(ctx context.Context, opts ...Option) (RemoteRepository, error) {
	provider := RemoteRepositoryProvider(env.GetEnv(storageProviderEnv, string(DefaultRegistryProvider)))

	dockerRemoteRepositoryURL := env.GetEnv(storageRemoteRepositoryURL, "")
	if dockerRemoteRepositoryURL == "" {
		return NewNoopRemoteRepository(opts...), nil
	}

	setupCtx, setupCtxCancel := context.WithTimeout(ctx, setupTimeout)
	defer setupCtxCancel()

	switch provider {
	case AWSStorageProvider:
		return NewAWSRemoteRepository(setupCtx, dockerRemoteRepositoryURL, opts...)
	case GCPStorageProvider:
		return NewGCPRemoteRepository(setupCtx, dockerRemoteRepositoryURL, opts...)
	case AzureStorageProvider:
		return NewAzureRemoteRepository(setupCtx, dockerRemoteRepositoryURL, opts...)
	case LocalStorageProvider:
		return NewNoopRemoteRepository(opts...), nil
	}

	return nil, fmt.Errorf("unknown dockerhub remote repository provider: %s", provider)
}

// wrapPullError marks a response with one of the deniedStatuses from the
// configured repository as a failure of the platform's credentials, not of the
// user's image reference.
func wrapPullError(err error, deniedStatuses ...int) error {
	if registryErr, ok := errors.AsType[*transport.Error](err); ok && slices.Contains(deniedStatuses, registryErr.StatusCode) {
		return fmt.Errorf("%w: %w", ErrRepositoryAccessDenied, err)
	}

	return fmt.Errorf("error pulling image: %w", err)
}

// platformAuthenticator marks a failed token request as a failure of the
// platform's credentials, unless the pull was canceled first.
type platformAuthenticator struct {
	auth authn.Authenticator
}

func withPlatformAuth(auth authn.Authenticator) authn.Authenticator {
	// The registry client treats authn.Anonymous by identity.
	if auth == authn.Anonymous {
		return auth
	}

	return &platformAuthenticator{auth: auth}
}

func (a *platformAuthenticator) Authorization() (*authn.AuthConfig, error) {
	return a.AuthorizationContext(context.Background())
}

func (a *platformAuthenticator) AuthorizationContext(ctx context.Context) (*authn.AuthConfig, error) {
	cfg, err := authn.Authorization(ctx, a.auth)
	if err != nil && ctx.Err() == nil {
		return nil, fmt.Errorf("%w: %w", ErrRepositoryAccessDenied, err)
	}

	return cfg, err
}

func removeRegistryFromTag(tag string) (string, error) {
	ref, err := name.ParseReference(tag)
	if err != nil {
		return "", fmt.Errorf("invalid image reference: %w", err)
	}

	registry := ref.Context().RegistryStr()
	withoutRegistry := strings.TrimPrefix(ref.Name(), registry)
	withoutRegistry = strings.TrimPrefix(withoutRegistry, "/")

	return withoutRegistry, nil
}
