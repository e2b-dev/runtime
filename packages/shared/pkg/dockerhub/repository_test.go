package dockerhub

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	azpolicy "github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/containers/azcontainerregistry"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	"github.com/google/go-containerregistry/pkg/authn"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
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

var testPlatform = containerregistry.Platform{OS: "linux", Architecture: "amd64"}

// newTestECRClient returns an ECR client whose GetAuthorizationToken calls get
// the given status and JSON body.
func newTestECRClient(t *testing.T, status int, body string) *ecr.Client {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	return ecr.New(ecr.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(server.URL),
		Credentials:  aws.AnonymousCredentials{},
		Retryer:      aws.NopRetryer{},
	})
}

type testAzureCredential struct{}

func (testAzureCredential) GetToken(context.Context, azpolicy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "aad-access-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

// newTestACRAuthenticator returns an ACR authenticator whose token exchange always succeeds.
func newTestACRAuthenticator(t *testing.T) *acr.Authenticator {
	t.Helper()

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"refresh_token":"acr-refresh-token"}`))
	}))
	t.Cleanup(server.Close)

	authenticator, err := acr.NewAuthenticator(
		strings.TrimPrefix(server.URL, "https://"),
		testAzureCredential{},
		&azcontainerregistry.AuthenticationClientOptions{ClientOptions: azcore.ClientOptions{Transport: server.Client()}},
	)
	require.NoError(t, err)

	return authenticator
}

func TestRepositoryAccessDenied(t *testing.T) {
	t.Parallel()

	ecrToken := base64.StdEncoding.EncodeToString([]byte("AWS:test-password"))
	providers := map[string]struct {
		newRepository  func(t *testing.T, repositoryURL string) RemoteRepository
		deniedStatuses []int
	}{
		"gcp": {
			newRepository: func(_ *testing.T, repositoryURL string) RemoteRepository {
				return &GCPRemoteRepository{repositoryURL: repositoryURL, authToken: authn.Anonymous}
			},
			deniedStatuses: []int{http.StatusUnauthorized, http.StatusForbidden},
		},
		"aws": {
			newRepository: func(t *testing.T, repositoryURL string) RemoteRepository {
				t.Helper()
				client := newTestECRClient(t, http.StatusOK, `{"authorizationData":[{"authorizationToken":"`+ecrToken+`"}]}`)

				return &AWSRemoteRepository{repositoryURL: repositoryURL, client: client}
			},
			// ECR's pull-through cache answers 403 for an image missing upstream.
			deniedStatuses: []int{http.StatusUnauthorized},
		},
		"azure": {
			newRepository: func(t *testing.T, repositoryURL string) RemoteRepository {
				t.Helper()

				return &AzureRemoteRepository{repositoryURL: repositoryURL, authToken: newTestACRAuthenticator(t)}
			},
			deniedStatuses: []int{http.StatusUnauthorized},
		},
	}

	for provider, tc := range providers {
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
			t.Run(fmt.Sprintf("%s/%d", provider, status), func(t *testing.T) {
				t.Parallel()

				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v2/" {
						w.WriteHeader(http.StatusOK)

						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					_, _ = w.Write([]byte(`{"errors":[{"code":"DENIED","message":"repository unavailable"}]}`))
				}))
				t.Cleanup(server.Close)

				repository := tc.newRepository(t, strings.TrimPrefix(server.URL, "http://")+"/docker-hub")
				_, err := repository.GetImage(t.Context(), "ubuntu:24.04", testPlatform)
				require.Error(t, err)
				assert.Equal(t, slices.Contains(tc.deniedStatuses, status), errors.Is(err, ErrRepositoryAccessDenied))
				registryErr, ok := errors.AsType[*transport.Error](err)
				require.True(t, ok)
				assert.Equal(t, status, registryErr.StatusCode)
			})
		}
	}
}

func TestAWSRepositoryTokenFailure(t *testing.T) {
	t.Parallel()

	repository := &AWSRemoteRepository{
		// Never reached: the pull stops at the token.
		repositoryURL: "127.0.0.1:1/docker-hub",
		client:        newTestECRClient(t, http.StatusBadRequest, `{"__type":"AccessDeniedException","message":"not authorized to perform: ecr:GetAuthorizationToken"}`),
	}

	_, err := repository.GetImage(t.Context(), "ubuntu:24.04", testPlatform)
	require.ErrorIs(t, err, ErrRepositoryAccessDenied)
	require.ErrorContains(t, err, "ecr:GetAuthorizationToken")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = repository.GetImage(ctx, "ubuntu:24.04", testPlatform)
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, ErrRepositoryAccessDenied, "a canceled build is not a credential failure")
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
