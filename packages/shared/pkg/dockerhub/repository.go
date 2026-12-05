package dockerhub

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"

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
