package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const egressCredential = "Bearer third-party-credential"

func injectsACredential() *dbtypes.PausedSandboxConfig {
	return &dbtypes.PausedSandboxConfig{Network: &dbtypes.SandboxNetworkConfig{
		Egress: &dbtypes.SandboxNetworkEgressConfig{Rules: map[string][]dbtypes.SandboxNetworkRule{
			"api.example.com": {{Transform: &dbtypes.SandboxNetworkTransform{
				Headers: map[string]string{"Authorization": egressCredential},
			}}},
		}},
	}}
}

// newSandboxGetTestStore returns a store whose orchestrator and snapshot cache
// read only Redis, so a test seeds both through the returned client.
func newSandboxGetTestStore(t *testing.T) (*APIStore, redis.UniversalClient) {
	t.Helper()

	redisClient := redis_utils.SetupContainerInstance(t)
	flags, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	snapshots := snapshotcache.NewSnapshotCache(nil, redisClient)
	orch, err := orchestrator.New(ctx, cfg.Config{}, &telemetry.Client{MeterProvider: noop.NewMeterProvider()},
		nil, true, nil, redisClient, nil, clusters.NewTestPool(), flags, nil, snapshots, nil,
		insecure.NewCredentials(), insecure.NewCredentials(), nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, orch.Close(context.WithoutCancel(t.Context())))
		require.NoError(t, snapshots.Close(context.WithoutCancel(t.Context())))
	})

	tokens, err := sandbox.NewAccessTokenGenerator("seed")
	require.NoError(t, err)

	return &APIStore{orchestrator: orch, snapshotCache: snapshots, accessTokenGenerator: tokens}, redisClient
}

// seedPausedSnapshot writes the snapshot cache entry a paused get reads. A miss
// would fall through to the nil DB and panic.
func seedPausedSnapshot(t *testing.T, redisClient redis.UniversalClient, aliases []string, snapshot queries.Snapshot) {
	t.Helper()

	seedPausedSnapshotOfBuild(t, redisClient, aliases, snapshot, queries.EnvBuild{})
}

func seedPausedSnapshotOfBuild(t *testing.T, redisClient redis.UniversalClient, aliases []string, snapshot queries.Snapshot, build queries.EnvBuild) {
	t.Helper()

	build.TotalDiskSizeMb = new(int64(1024))
	build.EnvdVersion = new("v1.0.0")
	data, err := json.Marshal(snapshotcache.SnapshotInfo{ //nolint:musttag // Snapshot rows use their Go field names in the shared cache format.
		Aliases:  aliases,
		Snapshot: snapshot,
		EnvBuild: build,
		Format:   snapshotcache.SnapshotInfoFormat,
	})
	require.NoError(t, err)
	require.NoError(t, redisClient.Set(t.Context(), "snapshot:last:v2:"+snapshot.SandboxID, data, 5*time.Minute).Err())
}

// getSandbox runs the get handler and returns its response.
func getSandbox(t *testing.T, store *APIStore, teamID uuid.UUID, role, sandboxID string) *httptest.ResponseRecorder {
	t.Helper()

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sandboxes/"+sandboxID, nil)
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{Team: &dbtypes.Team{ID: teamID}, Role: role})
	store.GetSandboxesSandboxID(ginCtx, sandboxID)

	return recorder
}

// getSandboxBody returns the get response's fields and its raw body.
func getSandboxBody(t *testing.T, store *APIStore, teamID uuid.UUID, role, sandboxID string) (map[string]json.RawMessage, string) {
	t.Helper()

	recorder := getSandbox(t, store, teamID, role, sandboxID)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))

	return body, recorder.Body.String()
}

func TestGetSandboxesSandboxID_PausedMetadata(t *testing.T) {
	t.Parallel()

	store, redisClient := newSandboxGetTestStore(t)
	teamID := uuid.New()

	for _, tt := range []struct {
		name        string
		sandboxID   string
		config      *dbtypes.PausedSandboxConfig
		aliases     []string
		wantMounts  string
		role        string
		secure      bool
		wantSecrets bool
	}{
		{
			name:      "mounts without alias",
			sandboxID: "pausedmounts",
			config: &dbtypes.PausedSandboxConfig{VolumeMounts: []*dbtypes.SandboxVolumeMountConfig{
				{ID: "vol-1", Type: "persistent", Name: "data", Path: "/mnt/data"},
				{ID: "vol-2", Type: "persistent", Name: "models", Path: "/opt/models"},
			}},
			wantMounts: `[{"name":"data","path":"/mnt/data"},{"name":"models","path":"/opt/models"}]`,
		},
		{name: "empty mounts with aliases", sandboxID: "pausedaliases", config: &dbtypes.PausedSandboxConfig{}, aliases: []string{"first", "second"}, wantMounts: `[]`},
		{name: "legacy snapshot without config", sandboxID: "pausedlegacy"},
		{name: "secure sandbox read by a member", sandboxID: "pausedmember", config: injectsACredential(), wantMounts: `[]`, role: authtypes.TeamRoleMember, secure: true, wantSecrets: true},
		{name: "secure sandbox read by a viewer", sandboxID: "pausedviewer", config: injectsACredential(), wantMounts: `[]`, role: authtypes.TeamRoleViewer, secure: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sandboxID := tt.sandboxID
			seedPausedSnapshot(t, redisClient, tt.aliases, queries.Snapshot{
				SandboxID: sandboxID, TeamID: teamID, BaseEnvID: "template", Config: tt.config, EnvSecure: tt.secure,
			})

			body, raw := getSandboxBody(t, store, teamID, tt.role, sandboxID)
			assert.JSONEq(t, `"paused"`, string(body["state"]))
			if tt.wantSecrets {
				assert.Contains(t, body, "envdAccessToken")
				assert.Contains(t, raw, egressCredential)
			} else {
				assert.NotContains(t, body, "envdAccessToken")
				assert.NotContains(t, raw, egressCredential)
			}
			if tt.wantMounts == "" {
				assert.NotContains(t, body, "volumeMounts")
			} else {
				assert.JSONEq(t, tt.wantMounts, string(body["volumeMounts"]))
			}
			// No alias answers "", as a running sandbox does.
			wantAlias := `""`
			if len(tt.aliases) > 0 {
				wantAlias = `"first"`
			}
			assert.JSONEq(t, wantAlias, string(body["alias"]))
		})
	}
}

// A sandbox record the store cannot read is an error, not a missing sandbox:
// falling through to the snapshot would answer 404 for a running sandbox that
// never paused, and paused for one that resumed since.
func TestGetSandboxesSandboxID_UnreadableRecord(t *testing.T) {
	t.Parallel()

	store, redisClient := newSandboxGetTestStore(t)
	teamID := uuid.New()

	for _, tt := range []struct {
		name       string
		sandboxID  string
		unreadable bool
		paused     bool
		wantCode   int
	}{
		{name: "unreadable record without a snapshot", sandboxID: "unreadablenone", unreadable: true, wantCode: http.StatusInternalServerError},
		{name: "unreadable record with an older snapshot", sandboxID: "unreadablepaused", unreadable: true, paused: true, wantCode: http.StatusInternalServerError},
		{name: "no record and no snapshot", sandboxID: "missingnone", wantCode: http.StatusNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.unreadable {
				// The Redis store's record key, holding what no record decodes from.
				require.NoError(t, redisClient.Set(t.Context(), "sandbox:storage:{"+tt.sandboxID+"}:record", "not json", time.Minute).Err())
			}
			if tt.paused {
				seedPausedSnapshot(t, redisClient, nil, queries.Snapshot{SandboxID: tt.sandboxID, TeamID: teamID, BaseEnvID: "template"})
			} else {
				// The snapshot cache's cached miss, so the lookup never reaches the nil DB.
				data, err := json.Marshal(snapshotcache.SnapshotInfo{NotFound: true, Format: snapshotcache.SnapshotInfoFormat}) //nolint:musttag // Snapshot rows use their Go field names in the shared cache format.
				require.NoError(t, err)
				require.NoError(t, redisClient.Set(t.Context(), "snapshot:last:v2:"+tt.sandboxID, data, 5*time.Minute).Err())
			}

			recorder := getSandbox(t, store, teamID, "", tt.sandboxID)

			assert.Equal(t, tt.wantCode, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetSandboxesSandboxID_PausedTTL(t *testing.T) {
	t.Parallel()

	store, redisClient := newSandboxGetTestStore(t)
	storage, err := sandboxredis.NewStorage(redisClient, noop.NewMeterProvider())
	require.NoError(t, err)
	teamID := uuid.New()
	ttl := 2 * time.Hour
	expiresAt := time.Date(2026, 11, 12, 10, 0, 0, 0, time.UTC)

	running := func(state sandbox.State, ttl *time.Duration) func(*testing.T, string) {
		return func(t *testing.T, sandboxID string) {
			t.Helper()
			now := time.Now()
			require.NoError(t, storage.Add(t.Context(), sandbox.Sandbox{
				SandboxID: sandboxID, ExecutionID: uuid.NewString(), TeamID: teamID, TemplateID: "template",
				StartTime: now, EndTime: now.Add(time.Hour), MaxInstanceLength: time.Hour,
				ClusterID: consts.LocalClusterID, State: state, PausedTTL: ttl,
			}))
		}
	}
	paused := func(config *dbtypes.PausedSandboxConfig, expiresAt *time.Time) func(*testing.T, string) {
		return func(t *testing.T, sandboxID string) {
			t.Helper()
			seedPausedSnapshot(t, redisClient, nil, queries.Snapshot{
				SandboxID: sandboxID, TeamID: teamID, BaseEnvID: "template", Config: config, ExpiresAt: expiresAt,
			})
		}
	}

	for _, tt := range []struct {
		name          string
		sandboxID     string
		seed          func(t *testing.T, sandboxID string)
		wantTTL       string
		wantExpiresAt string
	}{
		{
			name: "running with a TTL", sandboxID: "runningttl",
			seed:    running(sandbox.StateRunning, &ttl),
			wantTTL: `7200`, wantExpiresAt: `null`,
		},
		{
			name: "running without a TTL", sandboxID: "runningnottl",
			seed:    running(sandbox.StateRunning, nil),
			wantTTL: `null`, wantExpiresAt: `null`,
		},
		{
			name: "pausing has no expiry until the pause finishes", sandboxID: "pausingttl",
			seed:    running(sandbox.StatePausing, &ttl),
			wantTTL: `7200`, wantExpiresAt: `null`,
		},
		{
			name: "paused with a TTL", sandboxID: "pausedttl",
			seed:    paused(&dbtypes.PausedSandboxConfig{PausedTTL: new(int64(7200))}, &expiresAt),
			wantTTL: `7200`, wantExpiresAt: `"2026-11-12T10:00:00Z"`,
		},
		{
			name: "paused without a TTL", sandboxID: "pausednottl",
			seed:    paused(&dbtypes.PausedSandboxConfig{}, nil),
			wantTTL: `null`, wantExpiresAt: `null`,
		},
		{
			name: "legacy snapshot without config", sandboxID: "pausedlegacyttl",
			seed:    paused(nil, nil),
			wantTTL: `null`, wantExpiresAt: `null`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.seed(t, tt.sandboxID)

			body, _ := getSandboxBody(t, store, teamID, "", tt.sandboxID)
			require.Contains(t, body, "pausedRetentionSeconds")
			require.Contains(t, body, "expiresAt")
			assert.JSONEq(t, tt.wantTTL, string(body["pausedRetentionSeconds"]))
			assert.JSONEq(t, tt.wantExpiresAt, string(body["expiresAt"]))
		})
	}
}

func TestMapDBConfigToPauseMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		config *dbtypes.PausedSandboxConfig
		want   sandboxes.PauseMode
	}{
		{"row without a config is a full snapshot", nil, sandboxes.PauseModeFull},
		{"full snapshot", &dbtypes.PausedSandboxConfig{}, sandboxes.PauseModeFull},
		{"filesystem-only snapshot", &dbtypes.PausedSandboxConfig{FilesystemOnly: true}, sandboxes.PauseModeFilesystem},
		{
			"an auto-pause policy does not change the latest pause",
			&dbtypes.PausedSandboxConfig{AutoPauseFilesystemOnly: true},
			sandboxes.PauseModeFull,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, mapDBConfigToPauseMode(tt.config))
		})
	}
}

// The read-back is the one place stored proxy configuration travels back to
// the caller, so what it omits matters as much as what it returns.
func TestDBNetworkConfigToAPI_EgressProxy(t *testing.T) {
	t.Parallel()

	t.Run("credentials and CA bundle are withheld", func(t *testing.T) {
		t.Parallel()

		result := mapDBNetworkToSandboxNetworkConfig(&dbtypes.SandboxNetworkConfig{
			Egress: &dbtypes.SandboxNetworkEgressConfig{
				EgressProxyAddress:  "proxy.example.com:1080",
				EgressProxyUsername: "alice",
				EgressProxyPassword: "s3cret",
				EgressProxyTLS: &dbtypes.SandboxEgressProxyTLSConfig{
					Enabled:    true,
					ServerName: "cert-name.test",
					CACert:     "-----BEGIN CERTIFICATE-----\nstub\n-----END CERTIFICATE-----",
				},
			},
		})

		require.NotNil(t, result.EgressProxy)
		assert.Equal(t, "proxy.example.com:1080", result.EgressProxy.Address)
		require.NotNil(t, result.EgressProxy.Username)
		assert.Equal(t, "alice", *result.EgressProxy.Username)
		assert.Nil(t, result.EgressProxy.Password, "the proxy password must never be read back")

		require.NotNil(t, result.EgressProxy.Tls)
		assert.True(t, result.EgressProxy.Tls.Enabled)
		require.NotNil(t, result.EgressProxy.Tls.ServerName)
		assert.Equal(t, "cert-name.test", *result.EgressProxy.Tls.ServerName)
		assert.Nil(t, result.EgressProxy.Tls.CaCert,
			"the bundle is public material but multi-kilobyte, and the caller supplied it")
	})

	t.Run("a plaintext proxy reports no TLS", func(t *testing.T) {
		t.Parallel()

		result := mapDBNetworkToSandboxNetworkConfig(&dbtypes.SandboxNetworkConfig{
			Egress: &dbtypes.SandboxNetworkEgressConfig{
				EgressProxyAddress: "proxy.example.com:1080",
			},
		})

		require.NotNil(t, result.EgressProxy)
		assert.Nil(t, result.EgressProxy.Tls)
	})

	t.Run("no proxy reports nothing", func(t *testing.T) {
		t.Parallel()

		result := mapDBNetworkToSandboxNetworkConfig(&dbtypes.SandboxNetworkConfig{
			Egress: &dbtypes.SandboxNetworkEgressConfig{},
		})

		assert.Nil(t, result.EgressProxy)
	})
}

func TestGetSandboxesSandboxIDOmitsRandomizedPlaceholderHeaders(t *testing.T) {
	t.Parallel()

	store, redisClient := newSandboxGetTestStore(t)
	storage, err := sandboxredis.NewStorage(redisClient, noop.NewMeterProvider())
	require.NoError(t, err)
	teamID := uuid.New()
	marker := fakeRandomizedPlaceholder("read")
	headers := map[string]string{
		"X-Legacy":      "${e2b.secrets.legacy}",
		"X-Identity":    "${e2b.identity.tokens.workload}",
		"Authorization": "Bearer " + marker + ":${e2b.secrets.legacy}",
		"X-Malformed":   "${e2b.secrets.v2.synthetic}",
	}
	network := &dbtypes.SandboxNetworkConfig{Egress: &dbtypes.SandboxNetworkEgressConfig{
		Rules: map[string][]dbtypes.SandboxNetworkRule{
			"api.example.com":  {{Transform: &dbtypes.SandboxNetworkTransform{Headers: headers}}},
			"only.example.com": {{Transform: &dbtypes.SandboxNetworkTransform{Headers: map[string]string{"X-Token": marker}}}},
			"bare.example.com": {{Transform: &dbtypes.SandboxNetworkTransform{}}},
		},
	}}
	now := time.Now()
	require.NoError(t, storage.Add(t.Context(), sandbox.Sandbox{
		SandboxID: "runningprotected", ExecutionID: uuid.NewString(), TeamID: teamID, TemplateID: "template",
		StartTime: now, EndTime: now.Add(time.Hour), MaxInstanceLength: time.Hour,
		ClusterID: consts.LocalClusterID, State: sandbox.StateRunning, Network: network,
	}))

	for _, id := range []string{"runningprotected", "pausedprotected"} {
		t.Run(id, func(t *testing.T) {
			t.Parallel()

			// A parallel subtest can wait longer than the cache refresh interval.
			if id == "pausedprotected" {
				seedPausedSnapshot(t, redisClient, nil, queries.Snapshot{
					SandboxID: id, TeamID: teamID, BaseEnvID: "template",
					Config: &dbtypes.PausedSandboxConfig{Network: network},
				})
			}

			body, raw := getSandboxBody(t, store, teamID, authtypes.TeamRoleMember, id)
			var detail api.SandboxNetworkConfig
			require.NoError(t, json.Unmarshal(body["network"], &detail))
			require.NotNil(t, detail.Rules)
			rules := *detail.Rules
			assert.Equal(t, new(map[string]string{"X-Legacy": headers["X-Legacy"], "X-Identity": headers["X-Identity"]}),
				rules["api.example.com"][0].Transform.Headers)
			assert.Equal(t, new(map[string]string{}), rules["only.example.com"][0].Transform.Headers)
			assert.Nil(t, rules["bare.example.com"][0].Transform.Headers)
			requireNoSentinel(t, "sandbox detail", raw, "${e2b.secrets.v2.")
		})
	}

	// Filtering a stored rule must not remove headers from the configuration used by the sandbox.
	mapDBNetworkToSandboxNetworkConfig(network)
	assert.Contains(t, headers["Authorization"], marker)
	assert.Contains(t, headers["X-Malformed"], "${e2b.secrets.v2.")
}

// GET returns the stored list, so callers can see which servers are allowed.
// An empty list is shown as [], and an unset one is left out.
func TestDBNetworkConfigToAPI_DnsServers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		stored   *[]string
		wantJSON string
	}{
		{"listed servers are echoed", &[]string{"1.1.1.1", "9.9.9.9"}, `"dnsServers":["1.1.1.1","9.9.9.9"]`},
		{"empty list is echoed", &[]string{}, `"dnsServers":[]`},
		{"unset list is omitted", nil, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := mapDBNetworkToSandboxNetworkConfig(&dbtypes.SandboxNetworkConfig{
				Egress: &dbtypes.SandboxNetworkEgressConfig{
					AllowedAddresses: []string{"example.com"},
					DnsServers:       tt.stored,
				},
			})
			require.NotNil(t, result)
			assert.Equal(t, tt.stored, result.DnsServers)

			data, err := json.Marshal(result)
			require.NoError(t, err)
			if tt.wantJSON == "" {
				assert.NotContains(t, string(data), "dnsServers")
			} else {
				assert.Contains(t, string(data), tt.wantJSON)
			}
		})
	}
}

func TestGetSandboxesSandboxID_ResizeLimits(t *testing.T) {
	t.Parallel()

	store, redisClient := newSandboxGetTestStore(t)
	storage, err := sandboxredis.NewStorage(redisClient, noop.NewMeterProvider())
	require.NoError(t, err)
	teamID := uuid.New()

	running := func(maxVCpu, maxMemoryMB int64) func(*testing.T, string) {
		return func(t *testing.T, sandboxID string) {
			t.Helper()
			now := time.Now()
			require.NoError(t, storage.Add(t.Context(), sandbox.Sandbox{
				SandboxID: sandboxID, ExecutionID: uuid.NewString(), TeamID: teamID, TemplateID: "template",
				StartTime: now, EndTime: now.Add(time.Hour), MaxInstanceLength: time.Hour,
				ClusterID: consts.LocalClusterID, State: sandbox.StateRunning,
				VCpu: 4, RamMB: 2048, MemoryMB: 6144, MaxVCpu: maxVCpu, MaxMemoryMB: maxMemoryMB,
			}))
		}
	}
	paused := func(build queries.EnvBuild) func(*testing.T, string) {
		return func(t *testing.T, sandboxID string) {
			t.Helper()
			seedPausedSnapshotOfBuild(t, redisClient, nil, queries.Snapshot{
				SandboxID: sandboxID, TeamID: teamID, BaseEnvID: "template",
			}, build)
		}
	}

	for _, tt := range []struct {
		name, sandboxID           string
		seed                      func(t *testing.T, sandboxID string)
		wantCPU, wantMemory       string
		wantMaxCPU, wantMaxMemory string
	}{
		{
			name: "running resizable", sandboxID: "runningresizable", seed: running(8, 8192),
			wantCPU: `4`, wantMemory: `6144`, wantMaxCPU: `8`, wantMaxMemory: `8192`,
		},
		{
			name: "running fixed size", sandboxID: "runningfixed", seed: running(0, 0),
			wantCPU: `4`, wantMemory: `6144`,
		},
		{
			name: "paused resizable", sandboxID: "pausedresizable",
			seed:    paused(queries.EnvBuild{Vcpu: 4, RamMb: 2048, MaxVcpu: new(int64(8)), MaxRamMb: new(int64(8192)), StartMemoryMb: new(int64(6144))}),
			wantCPU: `4`, wantMemory: `6144`, wantMaxCPU: `8`, wantMaxMemory: `8192`,
		},
		{
			name: "paused fixed size", sandboxID: "pausedfixed",
			seed:    paused(queries.EnvBuild{Vcpu: 2, RamMb: 2048}),
			wantCPU: `2`, wantMemory: `2048`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.seed(t, tt.sandboxID)

			body, _ := getSandboxBody(t, store, teamID, "", tt.sandboxID)
			assert.JSONEq(t, tt.wantCPU, string(body["cpuCount"]))
			assert.JSONEq(t, tt.wantMemory, string(body["memoryMB"]))
			for field, want := range map[string]string{"maxCpuCount": tt.wantMaxCPU, "maxMemoryMB": tt.wantMaxMemory} {
				if want == "" {
					assert.NotContains(t, body, field)
				} else {
					assert.JSONEq(t, want, string(body[field]), field)
				}
			}
		})
	}
}

// mapDBNetworkToSandboxNetworkConfig is the network object GET answers for a
// stored network configuration.
func mapDBNetworkToSandboxNetworkConfig(network *dbtypes.SandboxNetworkConfig) *api.SandboxNetworkConfig {
	return mapNetworkDetailToNetworkConfig(mapDBNetworkToNetworkDetail(network))
}
