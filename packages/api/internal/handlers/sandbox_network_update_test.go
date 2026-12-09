package handlers

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

// An update with a DNS server that is not an IP address is refused before the
// sandbox is touched.
func TestPutSandboxNetwork_InvalidDnsServer(t *testing.T) {
	t.Parallel()

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/sandboxes/sbx-dns/network",
		strings.NewReader(`{"allowOut":["example.com"],"denyOut":["0.0.0.0/0"],"dnsServers":["dns.example.com"]}`))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team: &dbtypes.Team{ID: uuid.New(), Slug: "test-team"},
	})

	store := &APIStore{}
	store.PutSandboxesSandboxIDNetwork(ginCtx, "sbx-dns")
	ginCtx.Writer.WriteHeaderNow()

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	assert.Contains(t, recorder.Body.String(), "invalid DNS server dns.example.com: must be an IPv4 address")
}

func TestPutSandboxNetworkRejectsMisplacedEgressProxyPlaceholders(t *testing.T) {
	t.Parallel()

	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.BYOPProxyEnabledFlag.Key()).VariationForAll(true))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(t.Context())) })
	store := &APIStore{featureFlags: flags}

	marker := fakeRandomizedPlaceholder("byop")
	const validAddress = `"address":"proxy.example.com:1080"`
	for name, proxy := range map[string]string{
		"address":    `"address":"` + marker + `"`,
		"username":   validAddress + `,"username":"` + marker + `"`,
		"password":   validAddress + `,"username":"user","password":"` + marker + `"`,
		"serverName": validAddress + `,"tls":{"enabled":true,"serverName":"` + marker + `"}`,
		"caCert":     validAddress + `,"tls":{"enabled":true,"caCert":"` + marker + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			recorder := httptest.NewRecorder()
			ginCtx, _ := gin.CreateTestContext(recorder)
			ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/sandboxes/sbx-proxy/network",
				strings.NewReader(`{"egressProxy":{`+proxy+`}}`))
			ginCtx.Request.Header.Set("Content-Type", "application/json")
			auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
				Team: &dbtypes.Team{ID: uuid.New(), Slug: "test-team"},
			})

			store.PutSandboxesSandboxIDNetwork(ginCtx, "sbx-proxy")
			ginCtx.Writer.WriteHeaderNow()

			require.Equal(t, http.StatusBadRequest, recorder.Code)
			assert.JSONEq(t, `{"code":400,"message":"egressProxy cannot contain a randomized secret placeholder"}`, recorder.Body.String())
			assert.NotContains(t, ginCtx.Errors.String(), marker)
		})
	}
}
