package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldlog"
	middleware "github.com/oapi-codegen/gin-middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	handlersmocks "github.com/e2b-dev/infra/packages/api/internal/handlers/mocks"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	sandbox_network "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-network"
	"github.com/e2b-dev/infra/packages/shared/pkg/volumefilter"
)

func TestBuildAutoResumeConfig(t *testing.T) {
	t.Parallel()

	configPtr := func(v bool) *api.SandboxAutoResumeConfig {
		return &api.SandboxAutoResumeConfig{Enabled: v}
	}

	tests := []struct {
		name       string
		in         *api.SandboxAutoResumeConfig
		wantNil    bool
		wantPolicy dbtypes.SandboxAutoResumePolicy
	}{
		{
			name:    "nil config returns nil",
			in:      nil,
			wantNil: true,
		},
		{
			name:       "true maps to any policy",
			in:         configPtr(true),
			wantPolicy: dbtypes.SandboxAutoResumeAny,
		},
		{
			name:       "false maps to off policy",
			in:         configPtr(false),
			wantPolicy: dbtypes.SandboxAutoResumeOff,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := buildAutoResumeConfig(tt.in)

			if tt.wantNil {
				require.Nil(t, got)

				return
			}

			require.NotNil(t, got)
			require.Equal(t, tt.wantPolicy, got.Policy)
		})
	}
}

func TestBuildSandboxIam(t *testing.T) {
	t.Parallel()

	tokens := func(defs api.SandboxIamTokens) *api.SandboxIam { return &api.SandboxIam{Tokens: &defs} }
	valid := api.SandboxIamToken{Audience: "sts.amazonaws.com", TokenType: "JWT-SVID"}

	tooMany := api.SandboxIamTokens{}
	for i := range maxIamTokens + 1 {
		tooMany[fmt.Sprintf("t%d", i)] = valid
	}

	tests := []struct {
		name    string
		iam     *api.SandboxIam
		want    *dbtypes.SandboxIam
		wantErr bool
	}{
		{name: "nil iam is disabled", iam: nil},
		{name: "nil tokens is disabled", iam: &api.SandboxIam{}},
		{name: "empty tokens is disabled", iam: tokens(api.SandboxIamTokens{})},
		{
			name: "valid token is preserved exactly",
			iam:  tokens(api.SandboxIamTokens{"aws": valid}),
			want: &dbtypes.SandboxIam{Tokens: map[string]dbtypes.SandboxIamToken{"aws": {Audience: "sts.amazonaws.com", TokenType: "JWT-SVID"}}},
		},
		{
			name:    "empty name is rejected",
			iam:     tokens(api.SandboxIamTokens{"": valid}),
			wantErr: true,
		},
		{
			name:    "empty audience is rejected",
			iam:     tokens(api.SandboxIamTokens{"aws": {Audience: "", TokenType: "JWT-SVID"}}),
			wantErr: true,
		},
		{
			name:    "unsupported token type is rejected",
			iam:     tokens(api.SandboxIamTokens{"aws": {Audience: "sts.amazonaws.com", TokenType: "OIDC"}}),
			wantErr: true,
		},
		{
			name:    "too many tokens is rejected",
			iam:     tokens(tooMany),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, apiErr := buildSandboxIam(tt.iam)
			if tt.wantErr {
				require.NotNil(t, apiErr)
				assert.Equal(t, http.StatusBadRequest, apiErr.Code)
				assert.Nil(t, got)

				return
			}

			require.Nil(t, apiErr)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateNetworkConfig(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		network    *api.SandboxNetworkConfig
		wantErr    bool
		wantCode   int
		wantErrMsg string
	}{
		{
			name:    "nil network config is valid",
			network: nil,
			wantErr: false,
		},
		{
			name:    "empty network config is valid",
			network: &api.SandboxNetworkConfig{},
			wantErr: false,
		},
		{
			name: "valid HTTPS ports",
			network: &api.SandboxNetworkConfig{
				HttpsPorts: &[]uint32{443, 8443},
			},
			wantErr: false,
		},
		{
			name: "too many HTTPS ports",
			network: &api.SandboxNetworkConfig{
				HttpsPorts: func() *[]uint32 {
					ports := make([]uint32, maxHTTPSPorts+1)
					for i := range ports {
						ports[i] = uint32(i + 1)
					}

					return &ports
				}(),
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: fmt.Sprintf("HTTPS ports can have at most %d entries.", maxHTTPSPorts),
		},
		{
			name: "duplicate HTTPS port is invalid",
			network: &api.SandboxNetworkConfig{
				HttpsPorts: &[]uint32{443, 443},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "HTTPS port 443 is specified more than once.",
		},
		{
			name: "zero HTTPS port is invalid",
			network: &api.SandboxNetworkConfig{
				HttpsPorts: &[]uint32{0},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "HTTPS port must be between 1 and 65535: 0",
		},
		{
			name: "out-of-range HTTPS port is invalid",
			network: &api.SandboxNetworkConfig{
				HttpsPorts: &[]uint32{65536},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "HTTPS port must be between 1 and 65535: 65536",
		},
		{
			name: "envd HTTPS port is invalid",
			network: &api.SandboxNetworkConfig{
				HttpsPorts: &[]uint32{uint32(consts.DefaultEnvdServerPort)},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: fmt.Sprintf("HTTPS backend routing is not supported for reserved port %d", consts.DefaultEnvdServerPort),
		},
		{
			name: "valid deny_out with CIDR",
			network: &api.SandboxNetworkConfig{
				DenyOut: &[]string{"10.0.0.0/8"},
			},
			wantErr: false,
		},
		{
			name: "invalid deny_out entry",
			network: &api.SandboxNetworkConfig{
				DenyOut: &[]string{"not-a-cidr"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "invalid denied CIDR not-a-cidr",
		},
		// Domain validation tests
		{
			name: "allow_out with domain requires deny_out block-all",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"example.com"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: ErrMsgDomainsRequireBlockAll,
		},
		{
			name: "allow_out with domain and block-all deny_out is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"example.com"},
				DenyOut:  &[]string{sandbox_network.AllInternetTrafficCIDR},
			},
			wantErr: false,
		},
		{
			name: "allow_out with domain and partial deny_out is invalid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"example.com"},
				DenyOut:  &[]string{"10.0.0.0/8"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: ErrMsgDomainsRequireBlockAll,
		},
		{
			name: "allow_out with wildcard domain requires deny_out block-all",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"*.example.com"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: ErrMsgDomainsRequireBlockAll,
		},
		{
			name: "allow_out with wildcard domain and block-all deny_out is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"*.example.com"},
				DenyOut:  &[]string{sandbox_network.AllInternetTrafficCIDR},
			},
			wantErr: false,
		},
		// CIDR validation tests
		{
			name: "allow_out with CIDR without deny_out is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.0.0.0/8"},
			},
			wantErr: false,
		},
		{
			name: "allow_out with CIDR and deny_out block-all is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.0.0.0/8"},
				DenyOut:  &[]string{sandbox_network.AllInternetTrafficCIDR},
			},
			wantErr: false,
		},
		{
			name: "allow_out with IP without deny_out is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"8.8.8.8"},
			},
			wantErr: false,
		},
		{
			name: "allow_out with IP and deny_out block-all is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"8.8.8.8"},
				DenyOut:  &[]string{sandbox_network.AllInternetTrafficCIDR},
			},
			wantErr: false,
		},
		// CIDR intersection validation tests
		{
			name: "allow_out CIDR not covered by deny_out CIDR is valid (no intersection check)",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.0.0.0/8"},
				DenyOut:  &[]string{"192.168.0.0/16"}, // No intersection, but still valid
			},
			wantErr: false,
		},
		{
			name: "allow_out CIDR covered by intersecting deny_out CIDR is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.1.0.0/16"},
				DenyOut:  &[]string{"10.0.0.0/8"}, // Deny covers allow
			},
			wantErr: false,
		},
		{
			name: "allow_out CIDR covers deny_out CIDR is valid (intersection exists)",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.0.0.0/8"},
				DenyOut:  &[]string{"10.1.0.0/16"}, // Allow covers deny - still valid intersection
			},
			wantErr: false,
		},
		{
			name: "allow_out IP covered by deny_out CIDR is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.1.2.3"},
				DenyOut:  &[]string{"10.0.0.0/8"},
			},
			wantErr: false,
		},
		{
			name: "allow_out IP not covered by deny_out CIDR is valid (no intersection check)",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"8.8.8.8"},
				DenyOut:  &[]string{"10.0.0.0/8"},
			},
			wantErr: false,
		},
		{
			name: "multiple allow_out CIDRs partial deny_out coverage is valid (no intersection check)",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.0.0.0/8", "192.168.0.0/16"},
				DenyOut:  &[]string{"10.0.0.0/8"}, // Only covers first, but still valid
			},
			wantErr: false,
		},
		{
			name: "multiple allow_out CIDRs covered by multiple deny_out CIDRs is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"10.0.0.0/8", "192.168.0.0/16"},
				DenyOut:  &[]string{"10.0.0.0/8", "192.168.0.0/16"},
			},
			wantErr: false,
		},
		// Mixed domain and CIDR tests
		{
			name: "allow_out with domain and CIDR without deny_out block-all is invalid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"example.com", "8.8.8.8"},
				DenyOut:  &[]string{"10.0.0.0/8"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: ErrMsgDomainsRequireBlockAll,
		},
		{
			name: "allow_out with domain and CIDR with deny_out block-all is valid",
			network: &api.SandboxNetworkConfig{
				AllowOut: &[]string{"example.com", "8.8.8.8"},
				DenyOut:  &[]string{sandbox_network.AllInternetTrafficCIDR},
			},
			wantErr: false,
		},
		// DNS server validation tests
		{
			name: "empty dns_servers is valid",
			network: &api.SandboxNetworkConfig{
				DnsServers: &[]string{},
			},
			wantErr: false,
		},
		{
			name: "IPv4 dns_servers are valid",
			network: &api.SandboxNetworkConfig{
				DnsServers: &[]string{"1.1.1.1", "9.9.9.9"},
			},
			wantErr: false,
		},
		{
			name: "more than 10 dns_servers is invalid",
			network: &api.SandboxNetworkConfig{
				DnsServers: &[]string{"1.1.1.1", "1.1.1.2", "1.1.1.3", "1.1.1.4", "1.1.1.5", "1.1.1.6", "1.1.1.7", "1.1.1.8", "1.1.1.9", "1.1.1.10", "1.1.1.11"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "DNS servers can have at most 10 entries.",
		},
		{
			name: "hostname in dns_servers is invalid",
			network: &api.SandboxNetworkConfig{
				DnsServers: &[]string{"1.1.1.1", "dns.example.com"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "invalid DNS server dns.example.com: must be an IPv4 address",
		},
		{
			name: "CIDR in dns_servers is invalid",
			network: &api.SandboxNetworkConfig{
				DnsServers: &[]string{"1.1.1.1/32"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "invalid DNS server 1.1.1.1/32: must be an IPv4 address",
		},
		{
			name: "unspecified address in dns_servers is invalid",
			network: &api.SandboxNetworkConfig{
				DnsServers: &[]string{"0.0.0.0"},
			},
			wantErr:    true,
			wantCode:   http.StatusBadRequest,
			wantErrMsg: "invalid DNS server 0.0.0.0: must be an IPv4 address",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockFF := handlersmocks.NewMockFeatureFlagsClient(t)
			err := validateNetworkConfig(t.Context(), mockFF, uuid.Nil, "", networkRuleLimits{MaxDomains: 10, MaxHeaderValueLen: 2048}, tt.network)

			if tt.wantErr {
				if !assert.NotNil(t, err) {
					return
				}

				assert.Equal(t, tt.wantCode, err.Code)
				assert.Equal(t, tt.wantErrMsg, err.ClientMsg)
			} else {
				assert.Nil(t, err)
			}
		})
	}
}

func TestDBNetworkConfigToAPIHTTPSPorts(t *testing.T) {
	t.Parallel()

	httpsPorts := []uint32{443, 8443}
	result := mapDBNetworkToSandboxNetworkConfig(&dbtypes.SandboxNetworkConfig{
		Ingress: &dbtypes.SandboxNetworkIngressConfig{HTTPSPorts: httpsPorts},
	})

	require.NotNil(t, result)
	require.NotNil(t, result.HttpsPorts)
	assert.Equal(t, httpsPorts, *result.HttpsPorts)
}

func TestOrchestrator_convertVolumeMounts(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)

	t.Run("InvalidVolumeMountsError.Error() returns expected string", func(t *testing.T) {
		t.Parallel()

		err := InvalidVolumeMountsError{[]InvalidMount{
			{0, "reason1"},
			{2, "reason2"},
		}}
		expected := "invalid mounts:\n\t- volume mount #0: reason1\n\t- volume mount #2: reason2"
		assert.Equal(t, expected, err.Error())
	})

	testCases := map[string]struct {
		expectFeatureFlag bool
		expectResources   bool
		volumesEnabled    bool
		input             []api.SandboxVolumeMount
		database          []queries.CreateVolumeParams
		volumeTypes       []string
		expected          []*orchestrator.SandboxVolumeMount
		err               error
	}{
		"missing volume reports correct error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1"},
			},
			volumeTypes: []string{},
			err:         InvalidVolumeMountsError{[]InvalidMount{{0, "volume 'vol1' not found"}}},
		},
		"partial success returns error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/vol1"},
				{Name: "vol2", Path: "/vol2"},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err:         InvalidVolumeMountsError{[]InvalidMount{{1, "volume 'vol2' not found"}}},
		},
		"empty volume mounts": {
			input:    []api.SandboxVolumeMount{},
			expected: []*orchestrator.SandboxVolumeMount{},
		},
		"feature flag disabled": {
			expectFeatureFlag: true,
			volumesEnabled:    false,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/vol1"},
			},
			err: ErrVolumeMountsDisabled,
		},
		"empty path reports error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: ""},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err:         InvalidVolumeMountsError{[]InvalidMount{{0, "path cannot be empty"}}},
		},
		"non-absolute path reports error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "relative/path"},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err:         InvalidVolumeMountsError{[]InvalidMount{{0, "path must be absolute"}}},
		},
		"non-clean path reports error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/path/./to/somewhere"},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err:         InvalidVolumeMountsError{[]InvalidMount{{0, "path must not contain any '.' or '..' components"}}},
		},
		"duplicate paths report error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/path"},
				{Name: "vol2", Path: "/path"},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
				{Name: "vol2", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err:         InvalidVolumeMountsError{[]InvalidMount{{1, "path '/path' is already used"}}},
		},
		"invalid deny entry reports error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/vol1", Deny: &[]string{"ok", "../escape"}},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err: InvalidVolumeMountsError{[]InvalidMount{
				{0, `invalid deny list: entry #1: invalid deny entry "../escape": '.' and '..' segments are not allowed`},
			}},
		},
		"too many deny entries report error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/vol1", Deny: new(slices.Repeat([]string{"a"}, volumefilter.MaxEntriesPerMount+1))},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err: InvalidVolumeMountsError{[]InvalidMount{
				{0, fmt.Sprintf("invalid deny list: invalid deny entry: %d entries exceed the limit of %d per mount", volumefilter.MaxEntriesPerMount+1, volumefilter.MaxEntriesPerMount)},
			}},
		},
		"deny lists over the per-sandbox byte limit report error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/vol1", Deny: &[]string{strings.Repeat("a", volumefilter.MaxBytesPerSandbox/2)}},
				{Name: "vol2", Path: "/vol2", Deny: &[]string{strings.Repeat("b", volumefilter.MaxBytesPerSandbox/2+1)}},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
				{Name: "vol2", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err: InvalidVolumeMountsError{[]InvalidMount{
				{1, fmt.Sprintf("deny lists of all mounts exceed %d bytes", volumefilter.MaxBytesPerSandbox)},
			}},
		},
		"same volume with different deny lists reports error": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/a", Deny: &[]string{"secret"}},
				{Name: "vol1", Path: "/b"},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err: InvalidVolumeMountsError{[]InvalidMount{
				{1, "volume 'vol1' is mounted more than once with different deny lists"},
			}},
		},
		"multiple invalid mounts report all errors": {
			expectFeatureFlag: true,
			expectResources:   true,
			volumesEnabled:    true,
			input: []api.SandboxVolumeMount{
				{Name: "missing", Path: "/path1"},
				{Name: "vol1", Path: "relative"},
				{Name: "vol2", Path: "/path2"},
				{Name: "vol3", Path: "/path2"},
			},
			database: []queries.CreateVolumeParams{
				{Name: "vol1", VolumeType: "local"},
				{Name: "vol2", VolumeType: "local"},
				{Name: "vol3", VolumeType: "local"},
			},
			volumeTypes: []string{"local"},
			err: InvalidVolumeMountsError{[]InvalidMount{
				{0, "volume 'missing' not found"},
				{1, "path must be absolute"},
				{3, "path '/path2' is already used"},
			}},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			teamID := testutils.CreateTestTeam(t, db)

			for _, v := range tc.database {
				_, err := db.SqlcClient.CreateVolume(t.Context(),
					queries.CreateVolumeParams{
						ID:         uuid.New(),
						Name:       v.Name,
						TeamID:     teamID,
						VolumeType: v.VolumeType,
					},
				)
				require.NoError(t, err)
			}

			ffClient := handlersmocks.NewMockFeatureFlagsClient(t)
			if tc.expectFeatureFlag {
				ffClient.EXPECT().
					BoolFlag(mock.Anything, mock.Anything).
					Return(tc.volumesEnabled)
			}

			actual, err := convertAPIVolumesToOrchestratorVolumes(
				t.Context(), db.SqlcClient, ffClient,
				teamID, tc.input, &queries.EnvBuild{EnvdVersion: new(minEnvdVersionForVolumes)},
			)
			assert.Equal(t, tc.err, err)
			assert.Equal(t, tc.expected, actual)
		})
	}

	t.Run("existing volumes are returned", func(t *testing.T) {
		t.Parallel()

		teamID := testutils.CreateTestTeam(t, db)

		dbVolume, err := db.SqlcClient.CreateVolume(t.Context(),
			queries.CreateVolumeParams{
				ID:         uuid.New(),
				Name:       "vol1",
				TeamID:     teamID,
				VolumeType: "local",
			},
		)
		require.NoError(t, err)

		ffClient := handlersmocks.NewMockFeatureFlagsClient(t)
		ffClient.EXPECT().
			BoolFlag(mock.Anything, mock.Anything).
			Return(true)

		actual, err := convertAPIVolumesToOrchestratorVolumes(
			t.Context(), db.SqlcClient, ffClient,
			teamID, []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/vol1"},
			}, &queries.EnvBuild{EnvdVersion: new(minEnvdVersionForVolumes)},
		)
		require.NoError(t, err)
		assert.Equal(t, []*orchestrator.SandboxVolumeMount{
			{Id: dbVolume.ID.String(), Name: "vol1", Path: "/vol1", Type: "local"},
		}, actual)
	})

	t.Run("deny lists are passed to the orchestrator", func(t *testing.T) {
		t.Parallel()

		teamID := testutils.CreateTestTeam(t, db)

		dbVolume, err := db.SqlcClient.CreateVolume(t.Context(),
			queries.CreateVolumeParams{
				ID:         uuid.New(),
				Name:       "vol1",
				TeamID:     teamID,
				VolumeType: "local",
			},
		)
		require.NoError(t, err)

		ffClient := handlersmocks.NewMockFeatureFlagsClient(t)
		ffClient.EXPECT().
			BoolFlag(mock.Anything, mock.Anything).
			Return(true)

		deny := []string{"finance/", "hr/salaries.md"}
		actual, err := convertAPIVolumesToOrchestratorVolumes(
			t.Context(), db.SqlcClient, ffClient,
			teamID, []api.SandboxVolumeMount{
				{Name: "vol1", Path: "/a", Deny: &deny},
				{Name: "vol1", Path: "/b", Deny: &deny},
			}, &queries.EnvBuild{EnvdVersion: new(minEnvdVersionForVolumes)},
		)
		require.NoError(t, err)
		assert.Equal(t, []*orchestrator.SandboxVolumeMount{
			{Id: dbVolume.ID.String(), Name: "vol1", Path: "/a", Type: "local", Deny: deny},
			{Id: dbVolume.ID.String(), Name: "vol1", Path: "/b", Type: "local", Deny: deny},
		}, actual)
	})
}

func TestNewSandboxFromV2(t *testing.T) {
	t.Parallel()

	t.Run("v2 request has every NewSandbox field except secure, and only pausedRetentionSeconds added", func(t *testing.T) {
		t.Parallel()

		v1Fields := map[string]reflect.Type{}
		for f := range reflect.TypeFor[api.NewSandbox]().Fields() {
			v1Fields[f.Name] = f.Type
		}
		delete(v1Fields, "Secure")

		v2Fields := map[string]reflect.Type{}
		for f := range reflect.TypeFor[api.NewSandboxV2]().Fields() {
			v2Fields[f.Name] = f.Type
		}
		delete(v2Fields, "PausedRetentionSeconds")

		assert.Equal(t, v1Fields, v2Fields)
	})

	t.Run("forces secure and copies every field", func(t *testing.T) {
		t.Parallel()

		timeout := int32(60)
		autoPause := true
		autoPauseMemory := false
		allowInternet := false
		allowPublicTraffic := false

		v2 := api.NewSandboxV2{
			TemplateID:          "base",
			Timeout:             &timeout,
			CpuCount:            new(api.CPUCount(2)),
			MemoryMB:            new(api.MemoryMB(2048)),
			AutoPause:           &autoPause,
			AutoPauseMemory:     &autoPauseMemory,
			AutoResume:          &api.SandboxAutoResumeConfig{Enabled: true},
			AllowInternetAccess: &allowInternet,
			Network:             &api.SandboxNetworkConfig{AllowPublicTraffic: &allowPublicTraffic},
			Metadata:            &api.SandboxMetadata{"k": "v"},
			EnvVars:             &api.EnvVars{"A": "1"},
			Mcp:                 &api.Mcp{},
			Iam:                 &api.SandboxIam{},
			VolumeMounts:        &[]api.SandboxVolumeMount{{Name: "vol", Path: "/vol"}},
		}

		got := newSandboxFromV2(v2)

		require.NotNil(t, got.Secure)
		assert.True(t, *got.Secure)

		got.Secure = nil
		var want api.NewSandbox
		raw, err := json.Marshal(v2)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &want))
		assert.Equal(t, want, got)
	})
}

func TestPausedTTLDuration(t *testing.T) {
	t.Parallel()

	twoHours := 2 * time.Hour

	assert.Nil(t, pausedTTLDuration(nil))
	assert.Equal(t, &twoHours, pausedTTLDuration(new(int64(7200))))

	hundredYears := 100 * 365 * 24 * time.Hour
	assert.Equal(t, &hundredYears, pausedTTLDuration(new(int64(3153600000))), "the maximum must not overflow")
}

func TestPostSandboxes_AlwaysRequiresSecureCapableTemplate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		secure *bool
	}{
		{name: "secure omitted"},
		{name: "secure false", secure: new(false)},
		{name: "secure true", secure: new(true)},
	}

	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)

	flags, err := featureflags.NewClientWithLogLevel("", "", "", ldlog.Error)
	require.NoError(t, err)

	store := &APIStore{
		templateCache: templatecache.NewTemplateCache(db.SqlcClient, redis),
		featureFlags:  flags,
	}
	t.Cleanup(func() {
		require.NoError(t, store.templateCache.Close(ctx))
	})

	alias := "secure-access-required"
	templateID := createTestTemplate(ctx, t, db, teamID)
	createTestTemplateAliasWithName(ctx, t, db, templateID, alias, &teamSlug)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, dbtypes.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, id.DefaultTag)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := httptest.NewRecorder()
			ginCtx, _ := gin.CreateTestContext(recorder)

			body, err := json.Marshal(api.PostSandboxesJSONRequestBody{
				TemplateID: id.WithNamespace(teamSlug, alias),
				Secure:     tt.secure,
			})
			require.NoError(t, err)

			ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/sandboxes", bytes.NewReader(body))
			ginCtx.Request.Header.Set("Content-Type", "application/json")
			auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
				Team: &dbtypes.Team{
					ID:   teamID,
					Slug: teamSlug,
				},
				Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
			})

			//nolint:contextcheck // handler reads ctx from ginCtx.Request.Context().
			store.PostSandboxes(ginCtx)

			require.Equal(t, http.StatusBadRequest, recorder.Code)

			var apiErr api.Error
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))
			assert.Equal(t, int32(http.StatusBadRequest), apiErr.Code)
			assert.Equal(t, "You need to re-build template to allow using secured access. Please visit https://e2b.dev/docs/sandbox/secured-access for more information.", apiErr.Message)
		})
	}
}

func TestPostSandboxes_MissingTagDisclosure(t *testing.T) {
	t.Parallel()

	t.Run("public template returns tag-specific not found", func(t *testing.T) {
		t.Parallel()
		assertMissingTagDisclosure(t, true, "public-missing-tag")
	})

	t.Run("private template stays generic not found", func(t *testing.T) {
		t.Parallel()
		assertMissingTagDisclosure(t, false, "private-missing-tag")
	})

	t.Run("public template without default tag names default", func(t *testing.T) {
		t.Parallel()
		assertMissingDefaultTagDisclosure(t)
	})
}

func TestPostSandboxes_MissingBareAliasUsesPromotedFallbackKey(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	requesterTeamID := testutils.CreateTestTeam(t, db)
	requesterTeamSlug := testutils.GetTeamSlug(t, ctx, db, requesterTeamID)

	store := &APIStore{
		templateCache: templatecache.NewTemplateCache(db.SqlcClient, redis),
	}
	defer func() {
		require.NoError(t, store.templateCache.Close(ctx))
	}()

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)

	body, err := json.Marshal(api.PostSandboxesJSONRequestBody{TemplateID: "desktop"})
	require.NoError(t, err)

	ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/sandboxes", bytes.NewReader(body))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team: &dbtypes.Team{
			ID:   requesterTeamID,
			Slug: requesterTeamSlug,
		},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	})

	store.PostSandboxes(ginCtx)

	require.Equal(t, http.StatusNotFound, recorder.Code)

	var apiErr api.Error
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))

	assert.Equal(t, int32(http.StatusNotFound), apiErr.Code)
	assert.Equal(t, "template 'desktop' not found", apiErr.Message)
}

// Valid tag exists on a private template owned by another team. A non-owner
// requester must receive the same generic 404 used for missing tags so access
// denials don't leak template existence.
func TestPostSandboxes_PrivateTemplateHidesAccessDenied(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	ownerTeamID := testutils.CreateTestTeam(t, db)
	ownerTeamSlug := testutils.GetTeamSlug(t, ctx, db, ownerTeamID)
	requesterTeamID := testutils.CreateTestTeam(t, db)
	requesterTeamSlug := testutils.GetTeamSlug(t, ctx, db, requesterTeamID)

	store := &APIStore{
		templateCache: templatecache.NewTemplateCache(db.SqlcClient, redis),
	}
	defer func() {
		require.NoError(t, store.templateCache.Close(ctx))
	}()

	alias := "private-valid-tag"
	tag := "v2"

	templateID := createTestTemplate(ctx, t, db, ownerTeamID)
	setTemplatePublic(ctx, t, db, templateID, false)
	createTestTemplateAliasWithName(ctx, t, db, templateID, alias, &ownerTeamSlug)

	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, dbtypes.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, tag)

	templateRef := id.WithTag(id.WithNamespace(ownerTeamSlug, alias), tag)
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)

	body, err := json.Marshal(api.PostSandboxesJSONRequestBody{TemplateID: templateRef})
	require.NoError(t, err)

	ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/sandboxes", bytes.NewReader(body))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team: &dbtypes.Team{
			ID:   requesterTeamID,
			Slug: requesterTeamSlug,
		},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	})

	store.PostSandboxes(ginCtx)

	require.Equal(t, http.StatusNotFound, recorder.Code)

	var apiErr api.Error
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))

	assert.Equal(t, int32(http.StatusNotFound), apiErr.Code)
	assert.Equal(t, fmt.Sprintf("template '%s' not found", id.WithNamespace(ownerTeamSlug, alias)), apiErr.Message)
}

func assertMissingTagDisclosure(t *testing.T, public bool, alias string) {
	t.Helper()

	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	ownerTeamID := testutils.CreateTestTeam(t, db)
	ownerTeamSlug := testutils.GetTeamSlug(t, ctx, db, ownerTeamID)
	requesterTeamID := testutils.CreateTestTeam(t, db)
	requesterTeamSlug := testutils.GetTeamSlug(t, ctx, db, requesterTeamID)

	store := &APIStore{
		templateCache: templatecache.NewTemplateCache(db.SqlcClient, redis),
	}
	defer func() {
		require.NoError(t, store.templateCache.Close(ctx))
	}()

	templateID := createTestTemplate(ctx, t, db, ownerTeamID)
	setTemplatePublic(ctx, t, db, templateID, public)
	createTestTemplateAliasWithName(ctx, t, db, templateID, alias, &ownerTeamSlug)

	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, dbtypes.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, id.DefaultTag)

	templateRef := id.WithTag(id.WithNamespace(ownerTeamSlug, alias), "v2")
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)

	body, err := json.Marshal(api.PostSandboxesJSONRequestBody{TemplateID: templateRef})
	require.NoError(t, err)

	ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/sandboxes", bytes.NewReader(body))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team: &dbtypes.Team{
			ID:   requesterTeamID,
			Slug: requesterTeamSlug,
		},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	})

	store.PostSandboxes(ginCtx)

	require.Equal(t, http.StatusNotFound, recorder.Code)

	var apiErr api.Error
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))

	var wantMessage string
	if public {
		wantMessage = fmt.Sprintf("tag 'v2' does not exist for template '%s'", id.WithNamespace(ownerTeamSlug, alias))
	} else {
		wantMessage = fmt.Sprintf("template '%s' not found", id.WithNamespace(ownerTeamSlug, alias))
	}

	assert.Equal(t, int32(http.StatusNotFound), apiErr.Code)
	assert.Equal(t, wantMessage, apiErr.Message)
}

func assertMissingDefaultTagDisclosure(t *testing.T) {
	t.Helper()

	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	ownerTeamID := testutils.CreateTestTeam(t, db)
	ownerTeamSlug := testutils.GetTeamSlug(t, ctx, db, ownerTeamID)
	requesterTeamID := testutils.CreateTestTeam(t, db)
	requesterTeamSlug := testutils.GetTeamSlug(t, ctx, db, requesterTeamID)

	store := &APIStore{
		templateCache: templatecache.NewTemplateCache(db.SqlcClient, redis),
	}
	defer func() {
		require.NoError(t, store.templateCache.Close(ctx))
	}()

	alias := "public-missing-default-tag"
	templateID := createTestTemplate(ctx, t, db, ownerTeamID)
	createTestTemplateAliasWithName(ctx, t, db, templateID, alias, &ownerTeamSlug)

	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, dbtypes.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "dev")

	templateRef := id.WithNamespace(ownerTeamSlug, alias)
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)

	body, err := json.Marshal(api.PostSandboxesJSONRequestBody{TemplateID: templateRef})
	require.NoError(t, err)

	ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/sandboxes", bytes.NewReader(body))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team: &dbtypes.Team{
			ID:   requesterTeamID,
			Slug: requesterTeamSlug,
		},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	})

	store.PostSandboxes(ginCtx)

	require.Equal(t, http.StatusNotFound, recorder.Code)

	var apiErr api.Error
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))

	assert.Equal(t, int32(http.StatusNotFound), apiErr.Code)
	assert.Equal(t, fmt.Sprintf("tag 'default' does not exist for template '%s'", templateRef), apiErr.Message)
}

func setTemplatePublic(ctx context.Context, t *testing.T, db *testutils.Database, templateID string, public bool) {
	t.Helper()

	err := db.SqlcClient.TestsRawSQL(
		ctx,
		"UPDATE public.envs SET public = $2 WHERE id = $1",
		templateID,
		public,
	)
	require.NoError(t, err)
}

func createTestTemplate(ctx context.Context, t *testing.T, db *testutils.Database, teamID uuid.UUID) string {
	t.Helper()

	templateID := "base-env-" + uuid.New().String()

	err := db.SqlcClient.TestsRawSQL(
		ctx,
		"INSERT INTO public.envs (id, team_id, public, updated_at, source) VALUES ($1, $2, $3, NOW(), 'template')",
		templateID,
		teamID,
		true,
	)
	require.NoError(t, err)

	return templateID
}

func ffEnabled(t *testing.T) *handlersmocks.MockFeatureFlagsClient {
	t.Helper()
	ff := handlersmocks.NewMockFeatureFlagsClient(t)
	ff.EXPECT().BoolFlag(mock.Anything, mock.Anything, mock.Anything).Return(true)

	return ff
}

func ffDisabled(t *testing.T) *handlersmocks.MockFeatureFlagsClient {
	t.Helper()
	ff := handlersmocks.NewMockFeatureFlagsClient(t)
	ff.EXPECT().BoolFlag(mock.Anything, mock.Anything, mock.Anything).Return(false)

	return ff
}

func ffUnused(t *testing.T) *handlersmocks.MockFeatureFlagsClient {
	t.Helper()

	return handlersmocks.NewMockFeatureFlagsClient(t) // no expectations — must not be called
}

func simpleRule(headers map[string]string) api.SandboxNetworkRule {
	h := headers

	return api.SandboxNetworkRule{
		Transform: &api.SandboxNetworkTransform{Headers: &h},
	}
}

// markerRun concatenates count unique secret markers.
func markerRun(count int) string {
	var builder strings.Builder
	for i := range count {
		fmt.Fprintf(&builder, "${e2b.secrets.name-%d}", i)
	}

	return builder.String()
}

func TestAPIRulesToDBRulesNormalizesDomains(t *testing.T) {
	t.Parallel()

	value := "Bearer " + fakeRandomizedPlaceholder("stor") + ":${e2b.secrets.legacy}"
	rules := map[string][]api.SandboxNetworkRule{
		"API.Example.COM": {simpleRule(map[string]string{"X-Exact": value})},
		"*.GitHub.COM":    {simpleRule(map[string]string{"X-Test": "value"})},
	}

	dbRules := apiRulesToDBRules(&rules)
	require.NotContains(t, dbRules, "API.Example.COM")
	require.Contains(t, dbRules, "api.example.com")
	require.Len(t, dbRules["api.example.com"], 1)
	assert.Equal(t, value, dbRules["api.example.com"][0].Transform.Headers["X-Exact"])
	require.NotContains(t, dbRules, "*.GitHub.COM")
	require.Contains(t, dbRules, "*.github.com")
	require.Len(t, dbRules["*.github.com"], 1)
	assert.Equal(t, "value", dbRules["*.github.com"][0].Transform.Headers["X-Test"])
}

func TestSandboxNetworkNormalizesProtectedHeaderWhitespace(t *testing.T) {
	t.Parallel()

	const domain = "api.example.com"
	protected := "Bearer  \t" + fakeRandomizedPlaceholder("ows") + " : ${e2b.secrets.legacy}"
	padded := " \t" + protected + "\t "
	headers := map[string]string{
		"Authorization": padded,
		"X-Legacy":      " ${e2b.secrets.legacy}\t",
		"X-Static":      " \tstatic\t ",
		"X-Identity":    " ${e2b.identity.tokens.workload} ",
	}
	rules := map[string][]api.SandboxNetworkRule{domain: {simpleRule(headers)}}
	limits := networkRuleLimits{MaxDomains: 10, MaxHeaderValueLen: 2048}
	require.Nil(t, validateNetworkRules(t.Context(), ffEnabled(t), uuid.New(), minEnvdVersionForNetworkRules, limits, &rules))

	created := sandboxNetworkConfig(&api.SandboxNetworkConfig{Rules: &rules}, dbtypes.SandboxSettings{})
	updated := apiRulesToDBRules(&rules)
	assert.Equal(t, created.Egress.Rules, updated)
	assert.Equal(t, map[string]string{
		"Authorization": protected,
		"X-Legacy":      " ${e2b.secrets.legacy}\t",
		"X-Static":      " \tstatic\t ",
		"X-Identity":    " ${e2b.identity.tokens.workload} ",
	}, updated[domain][0].Transform.Headers)
	assert.Equal(t, padded, headers["Authorization"])
}

func TestValidateNetworkRules(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	const (
		defaultMaxDomains        = 10
		defaultMaxHeaderValueLen = 2048
	)
	defaultLimits := networkRuleLimits{MaxDomains: defaultMaxDomains, MaxHeaderValueLen: defaultMaxHeaderValueLen}

	rulesWithDomains := func(count int) *map[string][]api.SandboxNetworkRule {
		rules := make(map[string][]api.SandboxNetworkRule, count)
		for i := range count {
			rules[fmt.Sprintf("domain%d.example.com", i)] = nil
		}

		return &rules
	}

	tests := []struct {
		name        string
		envdVersion string
		rules       *map[string][]api.SandboxNetworkRule
		setupFF     func(t *testing.T) *handlersmocks.MockFeatureFlagsClient
		wantCode    int
		wantMsg     string // substring of ClientMsg; empty means expect no error
		notWant     []string
	}{
		// ── nil / empty ──────────────────────────────────────────────────────────
		{
			name:    "nil rules are valid",
			rules:   nil,
			setupFF: ffUnused,
		},
		{
			name:        "empty rules map is valid",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{}),
			setupFF:     ffEnabled,
		},
		// ── feature flag ─────────────────────────────────────────────────────────
		{
			name:     "feature flag disabled returns 400",
			rules:    new(map[string][]api.SandboxNetworkRule{"api.openai.com": {}}),
			setupFF:  ffDisabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "not available for your team",
		},
		// ── envd version ─────────────────────────────────────────────────────────
		{
			name:     "missing envd version returns 400",
			rules:    new(map[string][]api.SandboxNetworkRule{"api.openai.com": {}}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "template must be rebuilt: envd version is not set",
		},
		{
			name:        "envd version below minimum returns 400",
			envdVersion: "0.5.12",
			rules:       new(map[string][]api.SandboxNetworkRule{"api.openai.com": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "template must be rebuilt",
		},
		{
			name:        "envd version at minimum is valid",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"api.openai.com": {}}),
			setupFF:     ffEnabled,
		},
		// ── domain count ─────────────────────────────────────────────────────────
		{
			name:        "exactly max domains is valid",
			rules:       rulesWithDomains(defaultMaxDomains),
			envdVersion: minEnvdVersionForNetworkRules,
			setupFF:     ffEnabled,
		},
		{
			name:        "one over max domains returns 400",
			rules:       rulesWithDomains(defaultMaxDomains + 1),
			envdVersion: minEnvdVersionForNetworkRules,
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     fmt.Sprintf("at most %d domains", defaultMaxDomains),
		},
		// ── domain key validation ─────────────────────────────────────────────────
		{
			name:        "empty domain key returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "must not be empty",
		},
		{
			name:        "domain exceeding max length returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{strings.Repeat("a", maxNetworkRuleDomainLen+1): {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "maximum length",
		},
		{
			name:        "invalid domain returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"not a valid domain!": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "not a valid domain name",
		},
		{
			name:        "valid plain domain is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"api.openai.com": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "wildcard domain is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.github.com": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "uppercase wildcard domain is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.GitHub.COM": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "exact and wildcard domains are accepted together",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.github.com": {},
				"*.github.com":   {},
			}),
			setupFF: ffEnabled,
		},
		{
			name:        "top-level wildcard is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.com": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "country-code public suffix wildcard is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.co.uk": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "private public suffix wildcard is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.github.io": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "shared service wildcard is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.s3.amazonaws.com": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "internal wildcard is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.internal": {}}),
			setupFF:     ffEnabled,
		},
		{
			name:        "bare wildcard is rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "not a valid domain name",
		},
		{
			name:        "wildcard without a suffix is rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "not a valid domain name",
		},
		{
			name:        "embedded wildcard is rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"api.*.example.com": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "not a valid domain name",
		},
		{
			name:        "repeated wildcard is rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.*.example.com": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "not a valid domain name",
		},
		{
			name:        "non-ASCII wildcard is rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.münich.example": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "not a valid domain name",
		},
		{
			name:        "trailing-dot wildcard is rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules:       new(map[string][]api.SandboxNetworkRule{"*.github.com.": {}}),
			setupFF:     ffEnabled,
			wantCode:    http.StatusBadRequest,
			wantMsg:     "not a valid domain name",
		},
		{
			name:        "case-insensitive exact duplicates are rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.example.com": {},
				"API.EXAMPLE.COM": {},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "unique ignoring case",
		},
		{
			name:        "case-insensitive wildcard duplicates are rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"*.example.com": {},
				"*.EXAMPLE.COM": {},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "unique ignoring case",
		},
		{
			name:        "wildcard domain at full key limit is accepted",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"*." + strings.Repeat("a", 63) + "." + strings.Repeat("b", 58) + ".com": {},
			}),
			setupFF: ffEnabled,
		},
		{
			name:        "wildcard domain over full key limit is rejected",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"*." + strings.Repeat("a", 63) + "." + strings.Repeat("b", 59) + ".com": {},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "maximum length",
		},
		// ── transform count ───────────────────────────────────────────────────────
		{
			name:        "one transform per domain is valid",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{"Authorization": "Bearer token"})},
			}),
			setupFF: ffEnabled,
		},
		{
			name:        "two transforms for one domain returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {
					simpleRule(map[string]string{"Authorization": "Bearer token"}),
					simpleRule(map[string]string{"X-Custom": "value"}),
				},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  fmt.Sprintf("at most %d transform rule", maxNetworkRuleTransformsPerDomain),
		},
		// ── secret marker count ────────────────────────────────────────────────────
		{
			name:        "thirty-two unique secret markers in one domain is valid",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{"X-Secrets": markerRun(32)})},
			}),
			setupFF: ffEnabled,
		},
		{
			name:        "thirty-three unique secret markers returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{"X-Secrets": markerRun(33)})},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "references more than 32 secrets",
		},
		{
			name:        "case-variant marker spellings count once",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{
					"X-Secrets": markerRun(32) + "${e2b.secrets.NAME-0}",
				})},
			}),
			setupFF: ffEnabled,
		},
		// ── nil transform (no headers to check) ───────────────────────────────────
		{
			name:        "nil transform in rule is valid",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {{Transform: nil}},
			}),
			setupFF: ffEnabled,
		},
		// ── header name ───────────────────────────────────────────────────────────
		{
			name:        "empty header name returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{"": "value"})},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "must not be empty",
		},
		{
			name:        "header name at max length is valid",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{
					strings.Repeat("X", maxNetworkRuleHeaderNameLen): "value",
				})},
			}),
			setupFF: ffEnabled,
		},
		{
			name:        "header name exceeding max length returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{
					strings.Repeat("X", maxNetworkRuleHeaderNameLen+1): "value",
				})},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "maximum length",
		},
		// ── header value ──────────────────────────────────────────────────────────
		{
			name:        "header value at max length is valid",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{
					"Authorization": strings.Repeat("x", defaultMaxHeaderValueLen),
				})},
			}),
			setupFF: ffEnabled,
		},
		{
			name:        "header value exceeding max length returns 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{
					"Authorization": strings.Repeat("x", defaultMaxHeaderValueLen+1),
				})},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "maximum length",
		},
		{
			name:        "malformed known placeholder returns generic 400",
			envdVersion: minEnvdVersionForNetworkRules,
			rules: new(map[string][]api.SandboxNetworkRule{
				"api.openai.com": {simpleRule(map[string]string{
					"Authorization": "Bearer ${e2b.secrets.private-canary",
				})},
			}),
			setupFF:  ffEnabled,
			wantCode: http.StatusBadRequest,
			wantMsg:  "Network transform header contains a malformed E2B placeholder.",
			notWant:  []string{"${e2b.secrets.", "private-canary"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ff := tt.setupFF(t)
			apiErr := validateNetworkRules(t.Context(), ff, teamID, tt.envdVersion, defaultLimits, tt.rules)

			if tt.wantMsg == "" {
				assert.Nil(t, apiErr)

				return
			}

			if assert.NotNil(t, apiErr) {
				assert.Equal(t, tt.wantCode, apiErr.Code)
				assert.Contains(t, apiErr.ClientMsg, tt.wantMsg)
				for _, forbidden := range tt.notWant {
					assert.NotContains(t, apiErr.ClientMsg, forbidden)
					assert.NotContains(t, apiErr.Err.Error(), forbidden)
				}
			}
		})
	}

	customDomains := defaultLimits
	customDomains.MaxDomains = defaultMaxDomains + 1
	assert.Nil(t, validateNetworkRules(t.Context(), ffEnabled(t), teamID, minEnvdVersionForNetworkRules, customDomains, rulesWithDomains(defaultMaxDomains+1)), "custom max domains should override the boundary")

	longValue := new(map[string][]api.SandboxNetworkRule{
		"api.openai.com": {simpleRule(map[string]string{
			"Authorization": strings.Repeat("x", defaultMaxHeaderValueLen+1),
		})},
	})
	customHeaderLen := defaultLimits
	customHeaderLen.MaxHeaderValueLen = defaultMaxHeaderValueLen + 1
	assert.Nil(t, validateNetworkRules(t.Context(), ffEnabled(t), teamID, minEnvdVersionForNetworkRules, customHeaderLen, longValue), "custom max header value length should override the boundary")
}

func createTestTemplateAliasWithName(ctx context.Context, t *testing.T, db *testutils.Database, templateID, aliasName string, namespace *string) {
	t.Helper()

	err := db.SqlcClient.TestsRawSQL(
		ctx,
		"INSERT INTO public.env_aliases (alias, env_id, is_renamable, namespace) VALUES ($1, $2, $3, $4)",
		aliasName,
		templateID,
		true,
		namespace,
	)
	require.NoError(t, err)
}

func TestCreateNetworkAppliesProjectIngressDefault(t *testing.T) {
	t.Parallel()

	swagger, err := api.GetSwagger()
	require.NoError(t, err)
	swagger.Servers = nil

	router := gin.New()
	router.Use(middleware.OapiRequestValidatorWithOptions(swagger, &middleware.Options{
		Options: openapi3filter.Options{
			AuthenticationFunc: func(context.Context, *openapi3filter.AuthenticationInput) error { return nil },
			MultiError:         true,
		},
		SilenceServersWarning: true,
	}))
	// Each route decodes the validated body the way its production handler does.
	router.POST("/sandboxes", func(c *gin.Context) {
		body, err := ginutils.ParseBody[api.PostSandboxesJSONRequestBody](c.Request.Context(), c)
		if err != nil {
			c.Status(http.StatusTeapot)

			return
		}
		c.JSON(http.StatusOK, body)
	})
	router.POST("/v2/sandboxes", func(c *gin.Context) {
		var body api.PostV2SandboxesJSONRequestBody
		if err := c.ShouldBind(&body); err != nil {
			c.Status(http.StatusTeapot)

			return
		}
		c.JSON(http.StatusOK, newSandboxFromV2(body))
	})

	// An old API binary caches the team without the field.
	var oldCachedTeam authtypes.Team
	require.NoError(t, json.Unmarshal([]byte(`{"ID":"`+uuid.NewString()+`","Slug":"team","Limits":{"MaxLengthHours":24}}`), &oldCachedTeam))
	require.Nil(t, oldCachedTeam.ProjectSettings.SandboxSettings.DefaultAllowPublicTraffic)

	private := ingressOnly(false)
	projectDefaults := map[string]*bool{"unset": oldCachedTeam.ProjectSettings.SandboxSettings.DefaultAllowPublicTraffic, "public": new(true), "private": new(false)}

	tests := []struct {
		name    string
		network string
		want    map[string]*dbtypes.SandboxNetworkConfig
	}{
		{
			name: "network omitted",
			want: map[string]*dbtypes.SandboxNetworkConfig{"unset": nil, "public": nil, "private": private},
		},
		{
			name:    "empty network",
			network: `{}`,
			want:    map[string]*dbtypes.SandboxNetworkConfig{"unset": withEgress(true, nil), "public": withEgress(true, nil), "private": withEgress(false, nil)},
		},
		{
			name:    "egress only",
			network: `{"allowOut":["8.8.8.8"]}`,
			want: map[string]*dbtypes.SandboxNetworkConfig{
				"unset":   withEgress(true, []string{"8.8.8.8"}),
				"public":  withEgress(true, []string{"8.8.8.8"}),
				"private": withEgress(false, []string{"8.8.8.8"}),
			},
		},
		{
			name:    "legacy null flag",
			network: `{"allowPublicTraffic":null}`,
			want:    map[string]*dbtypes.SandboxNetworkConfig{"unset": withEgress(true, nil), "public": withEgress(true, nil), "private": withEgress(false, nil)},
		},
		{
			name:    "explicit true",
			network: `{"allowPublicTraffic":true}`,
			want:    map[string]*dbtypes.SandboxNetworkConfig{"unset": withEgress(true, nil), "public": withEgress(true, nil), "private": withEgress(true, nil)},
		},
		{
			name:    "explicit false",
			network: `{"allowPublicTraffic":false}`,
			want:    map[string]*dbtypes.SandboxNetworkConfig{"unset": withEgress(false, nil), "public": withEgress(false, nil), "private": withEgress(false, nil)},
		},
	}

	for _, path := range []string{"/sandboxes", "/v2/sandboxes"} {
		t.Run(path+" rejects a null network", func(t *testing.T) {
			t.Parallel()

			recorder := postSandbox(t, router, path, `{"templateID":"base","network":null}`)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
		})

		for _, tt := range tests {
			t.Run(path+" "+tt.name, func(t *testing.T) {
				t.Parallel()

				body := `{"templateID":"base"}`
				if tt.network != "" {
					body = `{"templateID":"base","network":` + tt.network + `}`
				}
				recorder := postSandbox(t, router, path, body)
				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

				var decoded api.NewSandbox
				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &decoded))

				for project, projectDefault := range projectDefaults {
					got := sandboxNetworkConfig(decoded.Network, dbtypes.SandboxSettings{DefaultAllowPublicTraffic: projectDefault})
					if want := tt.want[project]; want == nil {
						assert.Nil(t, got, "project default %s", project)
					} else {
						require.NotNil(t, got, "project default %s", project)
						assert.Equal(t, want.Ingress.AllowPublicAccess, got.Ingress.AllowPublicAccess, "project default %s", project)
						assert.Equal(t, want.Egress, got.Egress, "project default %s", project)
					}
				}
			})
		}
	}
}

func postSandbox(t *testing.T, router *gin.Engine, path, body string) *httptest.ResponseRecorder {
	t.Helper()

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)

	return recorder
}

func ingressOnly(allowPublicAccess bool) *dbtypes.SandboxNetworkConfig {
	return &dbtypes.SandboxNetworkConfig{Ingress: &dbtypes.SandboxNetworkIngressConfig{AllowPublicAccess: &allowPublicAccess}}
}

func withEgress(allowPublicAccess bool, allowOut []string) *dbtypes.SandboxNetworkConfig {
	network := ingressOnly(allowPublicAccess)
	network.Egress = &dbtypes.SandboxNetworkEgressConfig{AllowedAddresses: allowOut}

	return network
}

func TestValidateNetworkRulesRandomizedPlaceholders(t *testing.T) {
	t.Parallel()

	const (
		domain   = "api.example.com"
		legacy   = "${e2b.secrets.legacy}"
		identity = "${e2b.identity.tokens.workload}"
	)
	marker := fakeRandomizedPlaceholder("rule")
	legacyAtLimit := markerRun(31)
	limits := networkRuleLimits{MaxDomains: 10, MaxHeaderValueLen: 2048}

	for _, tt := range []struct {
		name    string
		headers map[string]string
		want    string
	}{
		{"mixed with legacy", map[string]string{"X-Token": "Bearer " + marker + legacy, "X-Identity": identity, "X-Legacy": legacy + identity}, ""},
		{"mixed with identity", map[string]string{"X-Token": " " + marker + identity + "\t"}, "workload identity token"},
		{"legacy whitespace and duplicate name", map[string]string{"X-Token": " " + legacy + " ", "x-token": legacy}, ""},
		{"case-equivalent names", map[string]string{"X-Token": legacy, "x-token": marker}, "unique ignoring case"},
		{"misplaced in a header name", map[string]string{"Bearer " + marker: "value"}, "valid HTTP token characters"},
		{"unsupported dotted placeholder", map[string]string{"X-Token": "${e2b.secrets.v3.synthetic}"}, "malformed E2B placeholder"},
		{"truncated randomized placeholder", map[string]string{"X-Token": "${e2b.secrets.v2.synthetic}"}, "malformed E2B placeholder"},
		{"above the distinct secret limit", map[string]string{"X-Token": legacyAtLimit + marker + fakeRandomizedPlaceholder("othr")}, "more than 32 secrets"},
		{"repeated selector counts once", map[string]string{"X-Token": legacyAtLimit + marker, "X-Again": marker}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rules := map[string][]api.SandboxNetworkRule{domain: {simpleRule(tt.headers)}}
			err := validateNetworkRules(t.Context(), ffEnabled(t), uuid.New(), minEnvdVersionForNetworkRules, limits, &rules)
			if tt.want == "" {
				require.Nil(t, err)

				return
			}

			require.NotNil(t, err)
			assert.Equal(t, http.StatusBadRequest, err.Code)
			assert.Contains(t, err.ClientMsg, tt.want)
			for _, message := range []string{err.ClientMsg, err.Err.Error()} {
				assert.NotContains(t, message, "${e2b.secrets.")
				assert.NotContains(t, message, "synthetic")
			}
		})
	}

	rules := map[string][]api.SandboxNetworkRule{
		domain:              {simpleRule(map[string]string{"X-Token": legacyAtLimit + marker})},
		"other.example.com": {simpleRule(map[string]string{"x-token": marker + fakeRandomizedPlaceholder("othr")})},
	}
	assert.Nil(t, validateNetworkRules(t.Context(), ffEnabled(t), uuid.New(), minEnvdVersionForNetworkRules, limits, &rules))

	rules = map[string][]api.SandboxNetworkRule{strings.Repeat("a", maxNetworkRuleDomainLen) + marker: nil}
	err := validateNetworkRules(t.Context(), ffEnabled(t), uuid.New(), minEnvdVersionForNetworkRules, limits, &rules)
	require.NotNil(t, err)
	assert.Equal(t, http.StatusBadRequest, err.Code)
	assert.Contains(t, err.ClientMsg, "not a secret placeholder")
	assert.NotContains(t, err.ClientMsg, marker)
	assert.NotContains(t, err.Err.Error(), marker)
}

func TestValidateNetworkConfigRejectsMisplacedRandomizedPlaceholders(t *testing.T) {
	t.Parallel()

	marker := fakeRandomizedPlaceholder("net")
	entries := []string{marker}
	for field, network := range map[string]api.SandboxNetworkConfig{
		"maskRequestHost": {MaskRequestHost: &marker},
		"denyOut":         {DenyOut: &entries},
		"dnsServers":      {DnsServers: &entries},
		"allowOut":        {AllowOut: &entries, DenyOut: &[]string{"0.0.0.0/0"}},
	} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()

			err := validateNetworkConfig(t.Context(), nil, uuid.Nil, "", networkRuleLimits{}, &network)
			require.NotNil(t, err)
			assert.Equal(t, http.StatusBadRequest, err.Code)
			assert.Contains(t, err.ClientMsg, field)
			assert.NotContains(t, err.ClientMsg, marker)
			assert.NotContains(t, err.Err.Error(), marker)
		})
	}
}
