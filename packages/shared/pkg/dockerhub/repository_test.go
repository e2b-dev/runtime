package dockerhub

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	azpolicy "github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/google/go-containerregistry/pkg/authn"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/acr"
)

func TestRemoveRegistryFromTag(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		tag     string
		want    string
		wantErr bool
	}{
		{
			name:    "tag with registry prefix",
			tag:     "docker.io/library/ubuntu:latest",
			want:    "library/ubuntu:latest",
			wantErr: false,
		},
		{
			name:    "tag without registry",
			tag:     "ubuntu:latest",
			want:    "library/ubuntu:latest",
			wantErr: false,
		},
		{
			name:    "tag without registry",
			tag:     "index.docker.io/ubuntu:latest",
			want:    "library/ubuntu:latest",
			wantErr: false,
		},
		{
			name:    "tag with custom registry",
			tag:     "gcr.io/my-project/my-image:v1.0.0",
			want:    "my-project/my-image:v1.0.0",
			wantErr: false,
		},
		{
			name:    "tag with port in registry",
			tag:     "localhost:5000/my-image:latest",
			want:    "my-image:latest",
			wantErr: false,
		},
		{
			name:    "invalid tag format",
			tag:     ":::invalid",
			want:    "",
			wantErr: true,
		},
		{
			name:    "empty tag",
			tag:     "",
			want:    "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := removeRegistryFromTag(tt.tag)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNoopRemoteRepositoryUsesTransport(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("proxy transport hit")
	repo := NewNoopRemoteRepository(WithTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, sentinel
	})))

	_, err := repo.GetImage(t.Context(), "ubuntu:24.04", containerregistry.Platform{OS: "linux", Architecture: "amd64"})
	require.ErrorIs(t, err, sentinel)
}

var errTestToken = errors.New("token endpoint refused the platform identity")

type failingAzureCredential struct{}

func (failingAzureCredential) GetToken(context.Context, azpolicy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{}, errTestToken
}

type failingAuthenticator struct{}

func (failingAuthenticator) Authorization() (*authn.AuthConfig, error) {
	return nil, errTestToken
}

func TestRepositoryTokenFailure(t *testing.T) {
	t.Parallel()

	providers := map[string]func(t *testing.T, repositoryURL string) RemoteRepository{
		"gcp": func(_ *testing.T, repositoryURL string) RemoteRepository {
			return &GCPRemoteRepository{repositoryURL: repositoryURL, authToken: &gcpRefreshAuthenticator{auth: failingAuthenticator{}}}
		},
		"azure": func(t *testing.T, repositoryURL string) RemoteRepository {
			t.Helper()
			authenticator, err := acr.NewAuthenticator(strings.Split(repositoryURL, "/")[0], failingAzureCredential{}, nil)
			require.NoError(t, err)

			return &AzureRemoteRepository{repositoryURL: repositoryURL, authToken: authenticator}
		},
	}

	for provider, newRepository := range providers {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()

			// The registry asks for credentials, so the pull needs a token first.
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
				w.WriteHeader(http.StatusUnauthorized)
			}))
			t.Cleanup(server.Close)

			repository := newRepository(t, strings.TrimPrefix(server.URL, "http://")+"/docker-hub")
			_, err := repository.GetImage(t.Context(), "ubuntu:24.04", containerregistry.Platform{OS: "linux", Architecture: "amd64"})
			require.ErrorIs(t, err, ErrRepositoryAccessDenied)
			require.ErrorIs(t, err, errTestToken)
		})
	}
}

// contextAuthenticator fails its token request, or stops with the caller's
// context error once that context is canceled.
type contextAuthenticator struct{ failingAuthenticator }

func (contextAuthenticator) AuthorizationContext(ctx context.Context) (*authn.AuthConfig, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return nil, errTestToken
}

func TestPlatformAuthenticator(t *testing.T) {
	t.Parallel()

	auth := withPlatformAuth(contextAuthenticator{})

	_, err := authn.Authorization(t.Context(), auth)
	require.ErrorIs(t, err, ErrRepositoryAccessDenied)
	require.ErrorIs(t, err, errTestToken)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = authn.Authorization(ctx, auth)
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, ErrRepositoryAccessDenied, "a canceled pull is not a credential failure")
}
