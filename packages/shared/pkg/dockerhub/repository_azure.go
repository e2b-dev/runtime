package dockerhub

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	"github.com/e2b-dev/infra/packages/shared/pkg/acr"
	"github.com/e2b-dev/infra/packages/shared/pkg/azure"
)

type AzureRemoteRepository struct {
	repositoryURL string
	authToken     *acr.Authenticator
	transport     http.RoundTripper
}

func NewAzureRemoteRepository(_ context.Context, repositoryURL string, opts ...Option) (*AzureRemoteRepository, error) {
	// Explicit scheme check: the name package parses "https://host/repo" into
	// registry "https:" without error, even under strict validation.
	if strings.Contains(repositoryURL, "://") {
		return nil, fmt.Errorf("invalid Azure remote repository URL %q: want registry.host/repository without a scheme", repositoryURL)
	}

	repo, err := name.NewRepository(repositoryURL, name.StrictValidation)
	if err != nil {
		return nil, fmt.Errorf("invalid Azure remote repository URL %q (want registry.host/repository): %w", repositoryURL, err)
	}

	credential, err := azure.DefaultCredential()
	if err != nil {
		return nil, err
	}

	authenticator, err := acr.NewAuthenticator(repo.RegistryStr(), credential, nil)
	if err != nil {
		return nil, err
	}

	cfg := applyRepoOptions(opts)

	return &AzureRemoteRepository{
		repositoryURL: repositoryURL,
		authToken:     authenticator,
		transport:     cfg.transport,
	}, nil
}

func (g *AzureRemoteRepository) GetImage(ctx context.Context, tag string, platform containerregistry.Platform) (containerregistry.Image, error) {
	tagWithoutRegistry, err := removeRegistryFromTag(tag)
	if err != nil {
		return nil, fmt.Errorf("error removing registry from tag: %w", err)
	}

	ref, err := name.ParseReference(g.repositoryURL + "/" + tagWithoutRegistry)
	if err != nil {
		return nil, fmt.Errorf("invalid image reference: %w", err)
	}

	remoteOpts := []remote.Option{
		remote.WithContext(ctx),
		remote.WithAuth(withPlatformAuth(g.authToken)),
		remote.WithPlatform(platform),
	}
	if g.transport != nil {
		remoteOpts = append(remoteOpts, remote.WithTransport(g.transport))
	}

	img, err := remote.Image(ref, remoteOpts...)
	if acr.IsUnauthorized(err) {
		// The cached ACR token can go dead mid-TTL (role rotated); retry once with a fresh one.
		g.authToken.Invalidate()
		img, err = remote.Image(ref, remoteOpts...)
	}
	if err != nil {
		// How the ACR cache answers an image missing upstream is not verified, and
		// ECR's cache answers it with 403, so only a 401 is the platform's.
		return nil, wrapPullError(err, http.StatusUnauthorized)
	}

	return img, nil
}

func (g *AzureRemoteRepository) Close() error {
	return nil
}
