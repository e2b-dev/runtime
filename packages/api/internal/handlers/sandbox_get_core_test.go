package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func (f killFixture) runWith(t *testing.T, metadata map[string]string, network *dbtypes.SandboxNetworkConfig) (string, time.Time) {
	t.Helper()

	return f.runIn(t, sandbox.StateRunning, metadata, network)
}

func (f killFixture) runIn(t *testing.T, state sandbox.State, metadata map[string]string, network *dbtypes.SandboxNetworkConfig) (string, time.Time) {
	t.Helper()

	sandboxID := "i" + id.Generate()
	endTime := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	require.NoError(t, f.store.Add(t.Context(), sandbox.Sandbox{
		SandboxID:         sandboxID,
		TemplateID:        f.base,
		ExecutionID:       uuid.NewString(),
		TeamID:            f.teamID,
		BaseTemplateID:    f.base,
		MaxInstanceLength: time.Hour,
		StartTime:         endTime.Add(-time.Hour),
		EndTime:           endTime,
		VCpu:              2,
		RamMB:             512,
		NodeID:            "test-node",
		State:             state,
		EnvdVersion:       "0.5.0",
		Metadata:          metadata,
		Network:           network,
	}, nil))

	return sandboxID, endTime
}

func (f killFixture) pausedWithMetadata(t *testing.T) string {
	t.Helper()

	sandboxID := f.pausedWithExpiry(t, time.Hour)
	require.NoError(t, f.db.SqlcClient.TestsRawSQL(t.Context(), `UPDATE public.snapshots SET metadata = '{"owner":"core"}' WHERE sandbox_id = $1`, sandboxID))

	return sandboxID
}

func TestGetSandboxCore(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox is running", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, endTime := f.runWith(t, map[string]string{"owner": "core"}, nil)

		sbx, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, f.base, sbx.TemplateID)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		assert.True(t, endTime.Equal(sbx.EndTime), sbx.EndTime)
		assert.Nil(t, sbx.Pause)
		assert.Equal(t, map[string]string{"owner": "core"}, sbx.Metadata)
	})

	t.Run("a paused sandbox is paused", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithMetadata(t)

		sbx, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, sandboxes.StatePaused, sbx.State)
		assert.True(t, sbx.EndTime.IsZero())
		require.NotNil(t, sbx.Pause)
		assert.False(t, sbx.Pause.EndTime.IsZero())
		assert.Equal(t, sandboxes.PauseModeFull, sbx.Pause.Mode)
		assert.Equal(t, map[string]string{"owner": "core"}, sbx.Metadata)
	})

	t.Run("a pausing sandbox is paused", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runIn(t, sandbox.StatePausing, nil, nil)

		sbx, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, sandboxes.StatePaused, sbx.State)
		require.NotNil(t, sbx.Pause)
		assert.Empty(t, sbx.Pause.Mode)
	})

	t.Run("a killing sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runIn(t, sandbox.StateKilling, nil, nil)

		_, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
		require.ErrorIs(t, apiErr.Err, sandbox.ErrSandboxKilled)

		recorder := getSandboxREST(t, f, sandboxID)
		require.Equal(t, http.StatusNotFound, recorder.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), errorMessage(t, recorder))
	})

	t.Run("an unknown sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := "i" + id.Generate()

		_, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		running, _ := f.runWith(t, nil, nil)
		paused := f.pausedWithExpiry(t, time.Hour)
		other, err := f.api.authService.GetTeamByID(t.Context(), testutils.CreateTestTeam(t, f.db))
		require.NoError(t, err)

		for _, sandboxID := range []string{running, paused} {
			_, apiErr := f.api.getSandbox(t.Context(), other, sandboxID)
			require.NotNil(t, apiErr, sandboxID)
			assert.Equal(t, http.StatusNotFound, apiErr.Code)
			assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
		}
	})

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)

		_, apiErr := f.api.getSandbox(t.Context(), f.team, "a-b-c")
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Code)
		assert.Equal(t, "Invalid sandbox ID", apiErr.ClientMsg)
	})
}

func getSandboxREST(t *testing.T, f killFixture, sandboxID string) *httptest.ResponseRecorder {
	t.Helper()

	r := gin.New()
	r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, f.team) })
	r.GET("/sandboxes/:sandboxID", func(c *gin.Context) { f.api.GetSandboxesSandboxID(c, c.Param("sandboxID")) })
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sandboxes/"+sandboxID, nil))

	return recorder
}

func TestGetSandboxesSandboxID_Errors(t *testing.T) {
	t.Parallel()

	f := newKillFixture(t)
	sandboxID := "i" + id.Generate()

	recorder := getSandboxREST(t, f, sandboxID)
	require.Equal(t, http.StatusNotFound, recorder.Code)
	assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), errorMessage(t, recorder))

	recorder = getSandboxREST(t, f, "a-b-c")
	require.Equal(t, http.StatusBadRequest, recorder.Code)
	assert.Equal(t, "Invalid sandbox ID", errorMessage(t, recorder))
}

func TestSandboxesGet(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox is read", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, endTime := f.runWith(t, map[string]string{"owner": "seam"}, nil)

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, f.base, sbx.TemplateID)
		assert.Equal(t, "0.5.0", sbx.EnvdVersion)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		assert.True(t, endTime.Equal(sbx.EndTime), sbx.EndTime)
		assert.Equal(t, map[string]string{"owner": "seam"}, sbx.Metadata)
		assert.Empty(t, sbx.TrafficAccessToken)
	})

	t.Run("a sandbox reads as the REST route answers it", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		running, _ := f.runWith(t, map[string]string{"owner": "seam"}, &dbtypes.SandboxNetworkConfig{
			Ingress: &dbtypes.SandboxNetworkIngressConfig{AllowPublicAccess: new(false), MaskRequestHost: new("masked.test")},
			Egress: &dbtypes.SandboxNetworkEgressConfig{
				AllowedAddresses: []string{"example.com"},
				DeniedAddresses:  []string{},
				Rules:            map[string][]dbtypes.SandboxNetworkRule{"api.example.com": {{Transform: &dbtypes.SandboxNetworkTransform{Headers: map[string]string{"Authorization": "Bearer x"}}}}},
			},
		})
		paused := f.pausedWithMetadata(t)

		for _, sandboxID := range []string{running, paused} {
			recorder := getSandboxREST(t, f, sandboxID)
			require.Equal(t, http.StatusOK, recorder.Code)
			sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
			require.NoError(t, err)
			got, err := json.Marshal(mapSandboxToSandboxDetail(sbx))
			require.NoError(t, err)
			assert.JSONEq(t, recorder.Body.String(), string(got), sandboxID)
		}
	})

	t.Run("a sandbox ID with a client ID suffix is read and named as given", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runWith(t, nil, nil)

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID+"-client")
		require.NoError(t, err)
		assert.Equal(t, sandboxID, sbx.SandboxID)

		unknown := "i" + id.Generate() + "-client"
		_, err = NewSandboxesService(f.api).Get(t.Context(), f.teamID, unknown)
		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(unknown))
	})

	t.Run("a private sandbox has the traffic access token create gives it", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runWith(t, nil, &dbtypes.SandboxNetworkConfig{Ingress: &dbtypes.SandboxNetworkIngressConfig{AllowPublicAccess: new(false)}})
		want, err := f.api.accessTokenGenerator.GenerateTrafficAccessToken(sandboxID)
		require.NoError(t, err)

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Equal(t, want, sbx.TrafficAccessToken)
		assert.NotEmpty(t, sbx.TrafficAccessToken)
	})

	t.Run("a public sandbox has no traffic access token", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runWith(t, nil, &dbtypes.SandboxNetworkConfig{Ingress: &dbtypes.SandboxNetworkIngressConfig{AllowPublicAccess: new(true)}})

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Empty(t, sbx.TrafficAccessToken)
	})

	t.Run("a paused sandbox is read", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithMetadata(t)

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, sandboxes.StatePaused, sbx.State)
		assert.True(t, sbx.EndTime.IsZero(), sbx.EndTime)
		require.NotNil(t, sbx.Pause)
		assert.False(t, sbx.Pause.EndTime.IsZero())
		assert.Equal(t, map[string]string{"owner": "core"}, sbx.Metadata)
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		_, err := NewSandboxesService(f.api).Get(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID)
		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})

	t.Run("an unknown team is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)

		_, err := NewSandboxesService(f.api).Get(t.Context(), uuid.New(), "i"+id.Generate())
		requireAPIError(t, err, http.StatusNotFound, "Team not found")
	})
}

func TestMapSandboxToSandboxDetail(t *testing.T) {
	t.Parallel()

	startedAt := time.Date(2026, 12, 3, 9, 0, 0, 1, time.UTC)
	endAt := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		in   sandboxes.Sandbox
		want api.SandboxDetail
	}{
		{
			name: "absent fields stay absent",
			in:   sandboxes.Sandbox{SandboxID: "isandbox", TemplateID: "base", ClientID: "client", EnvdVersion: "0.5.0", State: sandboxes.StateRunning, StartTime: startedAt, EndTime: endAt},
			want: api.SandboxDetail{SandboxID: "isandbox", TemplateID: "base", ClientID: "client", EnvdVersion: "0.5.0", State: api.Running, StartedAt: startedAt, EndAt: endAt},
		},
		{
			name: "a pausing sandbox answers its pause's end without a mode",
			in:   sandboxes.Sandbox{SandboxID: "isandbox", State: sandboxes.StatePaused, StartTime: startedAt, Pause: &sandboxes.PauseInfo{EndTime: endAt}},
			want: api.SandboxDetail{SandboxID: "isandbox", State: api.Paused, StartedAt: startedAt, EndAt: endAt},
		},
		{
			name: "every field is answered",
			in:   everySandboxField(startedAt, endAt),
			want: everySandboxDetailField(startedAt, endAt),
		},
		{
			name: "empty values stay empty",
			in: sandboxes.Sandbox{
				SandboxID: "isandbox", State: sandboxes.StateRunning, StartTime: startedAt, EndTime: endAt,
				HasAlias: true, Metadata: map[string]string{},
				Network: &sandboxes.NetworkDetail{
					AllowOut: &[]string{}, DenyOut: &[]string{}, DNSServers: &[]string{}, HTTPSPorts: &[]uint32{},
					Rules: &map[string][]sandboxes.NetworkRuleDetail{
						"none.test":    {},
						"empty.test":   {{}, {Transform: &sandboxes.NetworkTransform{}}, {Transform: &sandboxes.NetworkTransform{Headers: &map[string]string{}}}},
						"headers.test": {{Transform: &sandboxes.NetworkTransform{Headers: &map[string]string{"A": "b"}}}},
					},
				},
				VolumeMounts: &[]sandboxes.VolumeMount{},
			},
			want: api.SandboxDetail{
				SandboxID: "isandbox", State: api.Running, StartedAt: startedAt, EndAt: endAt,
				Alias:    new(""),
				Metadata: &api.SandboxMetadata{},
				Network: &api.SandboxNetworkConfig{
					AllowOut:   &[]string{},
					DenyOut:    &[]string{},
					DnsServers: &[]string{},
					HttpsPorts: &[]uint32{},
					Rules: &map[string][]api.SandboxNetworkRule{
						"none.test":    {},
						"empty.test":   {{}, {Transform: &api.SandboxNetworkTransform{}}, {Transform: &api.SandboxNetworkTransform{Headers: &map[string]string{}}}},
						"headers.test": {{Transform: &api.SandboxNetworkTransform{Headers: &map[string]string{"A": "b"}}}},
					},
				},
				VolumeMounts: &[]api.SandboxVolumeMount{},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, mapSandboxToSandboxDetail(tt.in))
		})
	}
}

// A field the REST body gains must be carried by sandboxes.Sandbox, or the
// private read cannot answer it.
func TestMapSandboxToSandboxDetailCoversEveryField(t *testing.T) {
	t.Parallel()

	value := reflect.ValueOf(mapSandboxToSandboxDetail(everySandboxField(time.Now(), time.Now())))
	for i := range value.NumField() {
		assert.False(t, value.Field(i).IsZero(), "carry %s in sandboxes.Sandbox and set it in everySandboxField", value.Type().Field(i).Name)
	}
}

func TestMapDBNetworkToNetworkDetailDropsProxySecrets(t *testing.T) {
	t.Parallel()

	network := mapDBNetworkToNetworkDetail(&dbtypes.SandboxNetworkConfig{Egress: &dbtypes.SandboxNetworkEgressConfig{
		EgressProxyAddress:  "proxy.test:1080",
		EgressProxyPassword: "secret",
		EgressProxyTLS:      &dbtypes.SandboxEgressProxyTLSConfig{Enabled: true, CACert: "pem"},
	}})
	require.NotNil(t, network.EgressProxy)
	assert.Nil(t, network.EgressProxy.Password)
	require.NotNil(t, network.EgressProxy.TLS)
	assert.Nil(t, network.EgressProxy.TLS.CACert)
}

// everySandboxField sets every field of a sandbox that the REST API's detail
// answers, except the egress proxy's password and CA, which it never does.
func everySandboxField(startedAt, endAt time.Time) sandboxes.Sandbox {
	return sandboxes.Sandbox{
		SandboxID:       "isandbox",
		TemplateID:      "base",
		Alias:           "my-template",
		HasAlias:        true,
		ClientID:        "client",
		StartTime:       startedAt,
		EnvdVersion:     "0.5.0",
		EnvdAccessToken: "envd-token",
		Domain:          "example.test",
		CPUCount:        2,
		MaxCPUCount:     new(int32(8)),
		MemoryMB:        512,
		MaxMemoryMB:     new(int32(4096)),
		DiskSizeMB:      1024,
		Metadata:        map[string]string{"owner": "test"},
		State:           sandboxes.StatePaused,
		Pause: &sandboxes.PauseInfo{
			EndTime: endAt, Mode: sandboxes.PauseModeFilesystem, ExpireTime: new(endAt.Add(2 * time.Hour)), EnvdUnresponsive: true,
		},
		AllowInternetAccess: new(false),
		Network: &sandboxes.NetworkDetail{
			AllowPublicTraffic:   new(false),
			ExposeLocalhostPorts: new(true),
			AllowOut:             &[]string{"example.com", "8.8.8.8"},
			DenyOut:              &[]string{"0.0.0.0/0"},
			DNSServers:           &[]string{"1.1.1.1"},
			EgressProxy: &sandboxes.EgressProxy{
				Address:  "proxy.test:1080",
				Username: new("user"),
				TLS:      &sandboxes.EgressProxyTLS{Enabled: true, ServerName: new("proxy.test")},
			},
			HTTPSPorts:      &[]uint32{8443},
			MaskRequestHost: new("masked.test"),
			Rules: &map[string][]sandboxes.NetworkRuleDetail{
				"api.example.com": {{Transform: &sandboxes.NetworkTransform{Headers: &map[string]string{"Authorization": "Bearer x"}}}},
			},
		},
		Lifecycle:              &sandboxes.Lifecycle{AutoResume: true, OnTimeout: sandboxes.OnTimeoutPause},
		PausedRetentionSeconds: new(int64(7200)),
		VolumeMounts:           &[]sandboxes.VolumeMount{{Name: "data", Path: "/data"}},
	}
}

// everySandboxDetailField sets every field of a sandbox detail the REST API
// can answer, except the egress proxy's password and CA, which it never does.
func everySandboxDetailField(startedAt, endAt time.Time) api.SandboxDetail {
	return api.SandboxDetail{
		SandboxID:               "isandbox",
		TemplateID:              "base",
		Alias:                   new("my-template"),
		ClientID:                "client",
		StartedAt:               startedAt,
		EndAt:                   endAt,
		EnvdVersion:             "0.5.0",
		EnvdUnresponsiveAtPause: new(true),
		EnvdAccessToken:         new("envd-token"),
		AllowInternetAccess:     new(false),
		Domain:                  new("example.test"),
		CpuCount:                2,
		MaxCpuCount:             new(int32(8)),
		MemoryMB:                512,
		MaxMemoryMB:             new(int32(4096)),
		DiskSizeMB:              1024,
		Metadata:                &api.SandboxMetadata{"owner": "test"},
		State:                   api.Paused,
		Network: &api.SandboxNetworkConfig{
			AllowPublicTraffic:   new(false),
			ExposeLocalhostPorts: new(true),
			AllowOut:             &[]string{"example.com", "8.8.8.8"},
			DenyOut:              &[]string{"0.0.0.0/0"},
			DnsServers:           &[]string{"1.1.1.1"},
			EgressProxy: &api.SandboxEgressProxyConfig{
				Address:  "proxy.test:1080",
				Username: new("user"),
				Tls:      &api.SandboxEgressProxyTLSConfig{Enabled: true, ServerName: new("proxy.test")},
			},
			HttpsPorts:      &[]uint32{8443},
			MaskRequestHost: new("masked.test"),
			Rules: &map[string][]api.SandboxNetworkRule{
				"api.example.com": {{Transform: &api.SandboxNetworkTransform{Headers: &map[string]string{"Authorization": "Bearer x"}}}},
			},
		},
		Lifecycle:              &api.SandboxLifecycle{AutoResume: true, OnTimeout: api.Pause},
		PauseMode:              new(api.Filesystem),
		PausedRetentionSeconds: new(int64(7200)),
		ExpiresAt:              new(endAt.Add(2 * time.Hour)),
		VolumeMounts:           &[]api.SandboxVolumeMount{{Name: "data", Path: "/data"}},
	}
}

func TestSandboxesGetAnswersWhatAWriterReads(t *testing.T) {
	t.Parallel()

	f := newKillFixture(t)
	sandboxID := "i" + id.Generate()
	endTime := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	token := "envd-token"
	require.NoError(t, f.store.Add(t.Context(), sandbox.Sandbox{
		SandboxID:         sandboxID,
		TemplateID:        f.base,
		ExecutionID:       uuid.NewString(),
		TeamID:            f.teamID,
		BaseTemplateID:    f.base,
		MaxInstanceLength: time.Hour,
		StartTime:         endTime.Add(-time.Hour),
		EndTime:           endTime,
		VCpu:              2,
		RamMB:             512,
		NodeID:            "test-node",
		State:             sandbox.StateRunning,
		EnvdVersion:       "0.5.0",
		EnvdAccessToken:   &token,
		Network: &dbtypes.SandboxNetworkConfig{Egress: &dbtypes.SandboxNetworkEgressConfig{
			Rules: map[string][]dbtypes.SandboxNetworkRule{"api.example.com": {{Transform: &dbtypes.SandboxNetworkTransform{Headers: map[string]string{"Authorization": "Bearer x"}}}}},
		}},
	}, nil))

	// The private read answers a member who may write; its caller withholds.
	sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
	require.NoError(t, err)
	assert.Equal(t, token, sbx.EnvdAccessToken)
	require.NotNil(t, sbx.Network)
	require.NotNil(t, sbx.Network.Rules)
	require.Len(t, (*sbx.Network.Rules)["api.example.com"], 1)
	assert.NotNil(t, (*sbx.Network.Rules)["api.example.com"][0].Transform)
}
