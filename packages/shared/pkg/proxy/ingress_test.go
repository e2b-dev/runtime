package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/proxy/pool"
)

const ingressTestSandboxID = "im9r2ycjiy2534qsdy1oo"

func ingressLookup(host string, config *orchestrator.SandboxNetworkIngressConfig) func(string, uint64) (IngressTarget, error) {
	return func(string, uint64) (IngressTarget, error) {
		return IngressTarget{
			Config: config,
			Destination: pool.Destination{
				Url:           &url.URL{Host: host},
				RequestLogger: logger.NewNopLogger(),
				ConnectionKey: host,
			},
		}, nil
	}
}

func TestResolveIngressTrafficAccessToken(t *testing.T) {
	t.Parallel()

	token := "secret"
	private := &orchestrator.SandboxNetworkIngressConfig{TrafficAccessToken: &token}
	public := &orchestrator.SandboxNetworkIngressConfig{}

	for _, tc := range []struct {
		name        string
		config      *orchestrator.SandboxNetworkIngressConfig
		port        uint64
		supplied    string
		wantMissing bool
		wantInvalid bool
		wantHeader  string
	}{
		{name: "private missing token", config: private, port: 8080, wantMissing: true},
		{name: "private wrong token", config: private, port: 8080, supplied: "wrong", wantInvalid: true},
		{name: "private valid token is stripped", config: private, port: 8080, supplied: token, wantHeader: ""},
		{name: "private envd keeps header", config: private, port: uint64(consts.DefaultEnvdServerPort), supplied: token, wantHeader: token},
		{name: "public keeps header", config: public, port: 8080, supplied: "anything", wantHeader: "anything"},
		{name: "nil config keeps header", port: 8080, supplied: "anything", wantHeader: "anything"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://example/", nil)
			r.Host = fmt.Sprintf("%d-%s.e2b.app", tc.port, ingressTestSandboxID)
			r.Header.Set("X-Custom", "kept")
			if tc.supplied != "" {
				r.Header.Set("E2b-Traffic-Access-Token", tc.supplied)
			}

			d, err := ResolveIngress(r, ingressLookup("127.0.0.1", tc.config))

			if tc.wantMissing || tc.wantInvalid {
				require.Error(t, err)
				var e *TrafficAccessTokenError
				require.ErrorAs(t, err, &e)
				assert.Equal(t, tc.wantMissing, e.Missing)
				assert.Equal(t, http.StatusForbidden, errorStatus(t, r, err))

				return
			}

			require.NoError(t, err)
			require.NotNil(t, d)
			assert.Equal(t, tc.wantHeader, r.Header.Get("E2b-Traffic-Access-Token"))
			assert.Equal(t, "kept", r.Header.Get("X-Custom"))
		})
	}
}

func errorStatus(t *testing.T, r *http.Request, err error) int {
	t.Helper()

	recorder := httptest.NewRecorder()
	resolver := func(*http.Request) (*pool.Destination, error) { return nil, err }
	handler(pool.New(1, 1, 0, false), resolver, nil, options{}).ServeHTTP(recorder, r)

	return recorder.Code
}

func TestProxyStripsTrafficAccessTokenBeforeGuest(t *testing.T) {
	t.Parallel()

	token := "secret"
	for _, tc := range []struct {
		name      string
		config    *orchestrator.SandboxNetworkIngressConfig
		wantToken string
	}{
		{name: "private", config: &orchestrator.SandboxNetworkIngressConfig{TrafficAccessToken: &token}, wantToken: ""},
		{name: "public", config: &orchestrator.SandboxNetworkIngressConfig{}, wantToken: token},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			received := make(chan http.Header, 1)
			guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received <- r.Header.Clone()
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(guest.Close)
			guestURL, err := url.Parse(guest.URL)
			require.NoError(t, err)

			port, _ := startProxy(t, func(r *http.Request) (*pool.Destination, error) {
				return ResolveIngress(r, ingressLookup(guestURL.Host, tc.config))
			})

			resp, err := httpGetWithHeaders(t, "http://127.0.0.1:"+strconv.Itoa(port)+"/", http.Header{
				headerSandboxID:            {ingressTestSandboxID},
				headerSandboxPort:          {"8080"},
				"E2b-Traffic-Access-Token": {token},
				"X-Custom":                 {"kept"},
			})
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusNoContent, resp.StatusCode)

			h := <-received
			assert.Equal(t, tc.wantToken, h.Get("E2b-Traffic-Access-Token"))
			assert.Equal(t, "kept", h.Get("X-Custom"))
		})
	}
}
