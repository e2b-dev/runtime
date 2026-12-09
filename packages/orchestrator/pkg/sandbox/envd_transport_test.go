//go:build linux

package sandbox

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dialEnvd picks the sandbox from the request's context, so a pooled
// connection could reach the wrong sandbox: the transport must not pool.
func TestEnvdTransportDoesNotPoolConnections(t *testing.T) {
	t.Parallel()

	assert.True(t, envdHTTPTransport.DisableKeepAlives)
}

func TestEnvdTransportRefusesOversizedHeaders(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Big", strings.Repeat("a", envdHeaderMaxBytes+1))
	}))
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err := sandboxHttpClient.Do(req)
	if err == nil {
		resp.Body.Close()
	}
	require.Error(t, err)
}
