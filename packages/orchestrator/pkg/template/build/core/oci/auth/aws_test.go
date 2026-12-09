package auth

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
)

//nolint:paralleltest // sets AWS_* env vars to verify host AWS config and IMDS are ignored
func TestAWSAuthProviderIgnoresHostConfig(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", srv.URL)
	t.Setenv("AWS_ENDPOINT_URL", srv.URL)

	emptyRegion := NewAWSAuthProvider(&templatemanager.AWSRegistry{
		AwsAccessKeyId:     "AKIAIOSFODNN7EXAMPLE",
		AwsSecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}, nil)
	_, err := emptyRegion.GetAuthOption(t.Context())
	require.Error(t, err)
	assert.Zero(t, hits.Load())
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAWSAuthProviderUsesHTTPClient(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("proxy transport hit")
	var seenHost string
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			seenHost = r.URL.Hostname()

			return nil, sentinel
		}),
	}

	provider := NewAWSAuthProvider(&templatemanager.AWSRegistry{
		AwsRegion:          "us-west-2",
		AwsAccessKeyId:     "AKIAIOSFODNN7EXAMPLE",
		AwsSecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}, client)

	_, err := provider.GetAuthOption(t.Context())
	require.ErrorIs(t, err, sentinel)
	assert.Equal(t, "api.ecr.us-west-2.amazonaws.com", seenHost)
}
