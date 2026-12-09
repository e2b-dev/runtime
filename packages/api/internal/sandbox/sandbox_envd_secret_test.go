package sandbox

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
)

func TestTrafficAccessTokenFor(t *testing.T) {
	t.Parallel()

	tokens, err := NewAccessTokenGenerator("seed")
	require.NoError(t, err)
	private, err := tokens.GenerateTrafficAccessToken("isandbox")
	require.NoError(t, err)
	require.NotEmpty(t, private)

	for _, tt := range []struct {
		name              string
		allowPublicAccess *bool
		want              string
	}{
		{name: "unset public access has no token", allowPublicAccess: nil, want: ""},
		{name: "allowed public access has no token", allowPublicAccess: new(true), want: ""},
		{name: "disallowed public access has the sandbox token", allowPublicAccess: new(false), want: private},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, apiErr := tokens.TrafficAccessTokenFor("isandbox", tt.allowPublicAccess)
			require.Nil(t, apiErr)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestTrafficAccessTokenError(t *testing.T) {
	t.Parallel()

	cause := errors.New("hash failed")
	apiErr := trafficAccessTokenError("isandbox", cause)
	assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
	assert.Equal(t, "Failed to create traffic access token", apiErr.ClientMsg)
	require.ErrorIs(t, apiErr.Err, cause)
	assert.Equal(t, "failed to create traffic access token for sandbox isandbox: hash failed", apiErr.Err.Error())
	assert.Equal(t, apierrors.CanRetry, apiErr.Retryable)
}
