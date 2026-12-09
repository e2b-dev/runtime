package sandbox

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/keys"
)

const sandboxTrafficPrefix = "sandbox-traffic"

type AccessTokenGenerator struct {
	hasher *keys.HMACSha256Hashing
}

func NewAccessTokenGenerator(seedKey string) (*AccessTokenGenerator, error) {
	if seedKey == "" {
		return nil, errors.New("seed key is not set")
	}

	return &AccessTokenGenerator{
		hasher: keys.NewHMACSHA256Hashing([]byte(seedKey)),
	}, nil
}

func (g *AccessTokenGenerator) GenerateEnvdAccessToken(id api.SandboxID) (string, error) {
	return g.hasher.Hash([]byte(id))
}

func (g *AccessTokenGenerator) GenerateTrafficAccessToken(id api.SandboxID) (string, error) {
	key := fmt.Sprintf("%s-%s", sandboxTrafficPrefix, id)

	return g.hasher.Hash([]byte(key))
}

// TrafficAccessTokenFor returns the traffic access token of a sandbox whose
// ingress disallows public access, and "" when public access is allowed or
// unset.
func (g *AccessTokenGenerator) TrafficAccessTokenFor(id api.SandboxID, allowPublicAccess *bool) (string, *api.APIError) {
	if allowPublicAccess == nil || *allowPublicAccess {
		return "", nil
	}
	token, err := g.GenerateTrafficAccessToken(id)
	if err != nil {
		return "", trafficAccessTokenError(id, err)
	}

	return token, nil
}

func trafficAccessTokenError(id api.SandboxID, err error) *api.APIError {
	return &api.APIError{
		Code:      http.StatusInternalServerError,
		ClientMsg: "Failed to create traffic access token",
		Err:       fmt.Errorf("failed to create traffic access token for sandbox %s: %w", id, err),
		Retryable: apierrors.CanRetry,
	}
}
