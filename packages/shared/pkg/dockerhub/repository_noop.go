package dockerhub

import (
	"context"
	"fmt"
	"net/http"

	"github.com/google/go-containerregistry/pkg/name"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

type NoopRemoteRepository struct {
	transport http.RoundTripper
}

func NewNoopRemoteRepository(opts ...Option) *NoopRemoteRepository {
	cfg := applyRepoOptions(opts)

	return &NoopRemoteRepository{transport: cfg.transport}
}

func (n *NoopRemoteRepository) GetImage(ctx context.Context, tag string, platform containerregistry.Platform) (containerregistry.Image, error) {
	ref, err := name.ParseReference(tag)
	if err != nil {
		return nil, fmt.Errorf("invalid image reference: %w", err)
	}

	remoteOpts := []remote.Option{
		remote.WithContext(ctx),
		remote.WithPlatform(platform),
	}
	if n.transport != nil {
		remoteOpts = append(remoteOpts, remote.WithTransport(n.transport))
	}

	img, err := remote.Image(ref, remoteOpts...)
	if err != nil {
		return nil, fmt.Errorf("error pulling image: %w", err)
	}

	return img, nil
}

func (n *NoopRemoteRepository) Close() error {
	return nil
}
