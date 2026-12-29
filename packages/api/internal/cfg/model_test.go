package cfg

import (
	"encoding/base64"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParse(t *testing.T) {
	// set base required values
	t.Setenv("POSTGRES_CONNECTION_STRING", "postgres-connection-string")
	t.Setenv("LOKI_URL", "http://loki:3100")
	t.Setenv("VOLUME_TOKEN_ISSUER", "local.e2b-dev.com")
	t.Setenv("VOLUME_TOKEN_SIGNING_METHOD", "HS256")
	t.Setenv("VOLUME_TOKEN_SIGNING_KEY", fmt.Sprintf("HMAC:%s", base64.StdEncoding.EncodeToString([]byte("secret"))))
	t.Setenv("VOLUME_TOKEN_SIGNING_KEY_NAME", "my-key-name")

	t.Run("postgres connection string is required", func(t *testing.T) { //nolint:paralleltest // cannot call t.Setenv and t.Parallel
		removeEnv(t, "POSTGRES_CONNECTION_STRING")

		_, err := Parse()
		assert.ErrorContains(t, err, `required environment variable "POSTGRES_CONNECTION_STRING" is not set`)
	})

	t.Run("postgres connection string cannot be empty", func(t *testing.T) {
		t.Setenv("POSTGRES_CONNECTION_STRING", "")

		_, err := Parse()
		assert.ErrorContains(t, err, `environment variable "POSTGRES_CONNECTION_STRING" should not be empty`)
	})

	// Not parallel: the subtests set the environment with t.Setenv.
	t.Run("the paused expiry sweep needs a positive batch, interval and concurrency", func(t *testing.T) {
		for key, value := range map[string]string{"PAUSED_EXPIRY_BATCH_SIZE": "0", "PAUSED_EXPIRY_INTERVAL": "0s", "PAUSED_EXPIRY_CONCURRENCY": "0"} {
			t.Run(key, func(t *testing.T) {
				t.Setenv(key, value)

				_, err := Parse()
				assert.ErrorContains(t, err, "must be positive")
			})
		}
	})

	t.Run("LOKI_URL is optional", func(t *testing.T) { //nolint:paralleltest // cannot call t.Setenv and t.Parallel
		removeEnv(t, "LOKI_URL")

		config, err := Parse()
		require.NoError(t, err)
		assert.Empty(t, config.LokiURL)
	})

	t.Run("base64 signing key can be parsed", func(t *testing.T) {
		content := []byte{1, 2, 3, 4, 5, 6}
		encoded := base64.StdEncoding.EncodeToString(content)
		t.Setenv("VOLUME_TOKEN_SIGNING_KEY", fmt.Sprintf("HMAC:%s", encoded))

		result, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, content, result.VolumesToken.SigningKey)
	})

	t.Run("default persistent volume type by region is parsed as a map", func(t *testing.T) {
		t.Setenv("DEFAULT_PERSISTENT_VOLUME_TYPE_BY_REGION", "us-west3:zonalfilestore-us-west3,other:other-type")

		result, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			"us-west3": "zonalfilestore-us-west3",
			"other":    "other-type",
		}, result.DefaultPersistentVolumeTypeByRegion)
	})

	t.Run("secrets store backend address is optional and has no default", func(t *testing.T) { //nolint:paralleltest // cannot call t.Setenv and t.Parallel
		removeEnv(t, "SECRETS_STORE_BACKEND_GRPC_ADDRESS")

		result, err := Parse()
		require.NoError(t, err)
		assert.Empty(t, result.SecretsStoreBackendGrpcAddress)
	})

	t.Run("scheduling api address is optional and has no default", func(t *testing.T) { //nolint:paralleltest // cannot call t.Setenv and t.Parallel
		removeEnv(t, "SCHEDULING_API_GRPC_ADDRESS")

		result, err := Parse()
		require.NoError(t, err)
		assert.Empty(t, result.SchedulingAPIGrpcAddress)
	})

	t.Run("scheduling api address is read when set", func(t *testing.T) {
		t.Setenv("SCHEDULING_API_GRPC_ADDRESS", "dns:///scheduling-api:5000")

		result, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, "dns:///scheduling-api:5000", result.SchedulingAPIGrpcAddress)
	})

	t.Run("secrets store backend address is read when set", func(t *testing.T) {
		t.Setenv("SECRETS_STORE_BACKEND_GRPC_ADDRESS", "secrets-backend:5000")

		result, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, "secrets-backend:5000", result.SecretsStoreBackendGrpcAddress)
	})

	t.Run("composed service discovery provider is accepted", func(t *testing.T) {
		t.Setenv("SERVICE_DISCOVERY_PROVIDER", ServiceDiscoveryProviderNomadKubernetes)

		result, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, "nomad+kubernetes", result.ServiceDiscoveryProvider)
	})

	t.Run("kubernetes api endpoint is read from the environment", func(t *testing.T) {
		t.Setenv("K8S_API_ENDPOINT", "https://dns-endpoint.example")

		result, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, "https://dns-endpoint.example", result.K8sAPIEndpoint)
	})

	t.Run("best of K hugepage memory defaults to true", func(t *testing.T) { //nolint:paralleltest // cannot call t.Setenv and t.Parallel
		removeEnv(t, "BEST_OF_K_HUGEPAGE_MEMORY")

		result, err := Parse()
		require.NoError(t, err)
		assert.True(t, result.BestOfKHugepageMemory)
	})

	t.Run("best of K hugepage memory can be disabled", func(t *testing.T) {
		t.Setenv("BEST_OF_K_HUGEPAGE_MEMORY", "false")

		result, err := Parse()
		require.NoError(t, err)
		assert.False(t, result.BestOfKHugepageMemory)
	})

	t.Run("should read the project data plane host domain without a project host domain", func(t *testing.T) {
		// Arrange
		t.Setenv("PROJECT_DATA_PLANE_HOST_DOMAIN", "sandbox.example")

		// Act
		config, err := Parse()

		// Assert
		require.NoError(t, err)
		assert.Equal(t, "sandbox.example", config.ProjectDataPlaneHostDomain)
	})

	t.Run("should refuse a malformed project data plane host domain", func(t *testing.T) {
		// Arrange
		t.Setenv("PROJECT_DATA_PLANE_HOST_DOMAIN", "sandbox.example.")

		// Act
		_, err := Parse()

		// Assert
		assert.ErrorContains(t, err, "PROJECT_DATA_PLANE_HOST_DOMAIN")
	})

	t.Run("invalid service discovery provider exposes failure condition", func(t *testing.T) {
		t.Setenv("SERVICE_DISCOVERY_PROVIDER", "invalid")

		_, err := Parse()
		require.Error(t, err)

		condition, ok := ParseFailureCondition(err)
		require.True(t, ok)
		assert.Equal(t, FailureConditionInvalidServiceDiscoveryProvider, condition)
	})

	t.Run("mutual TLS settings are read under the chart's names", func(t *testing.T) {
		t.Setenv("E2B_TLS_HTTP_ALLOW", "spiffe://td.example.internal/ns/edge/sa/proxy")
		t.Setenv("E2B_TLS_HTTP_HEALTH_PATHS", "/health")
		t.Setenv("E2B_TLS_INTERNAL_GRPC_MODE", "permissive")
		t.Setenv("E2B_TLS_PUBLIC_GRPC_ALLOW", "")
		t.Setenv("E2B_TLS_SECRETS_STORE_EXPECT", "spiffe://td.example.internal/ns/store/sa/store")
		t.Setenv("E2B_TLS_SECRETS_STORE_SERVER_NAME", "store.example.internal")
		t.Setenv("E2B_TLS_WEBHOOKS_CLIENT_MODE", "on")
		t.Setenv("E2B_TLS_ANALYTICS_EXPECT", "spiffe://td.example.internal/ns/events/sa/collector")
		t.Setenv("E2B_TLS_ORCHESTRATOR_SERVER_NAME", "orchestrator.td.example.internal")

		config, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, []string{"spiffe://td.example.internal/ns/edge/sa/proxy"}, config.TLS.HTTP.Allow)
		assert.Equal(t, []string{"/health"}, config.TLS.HTTP.HealthPaths)
		assert.Equal(t, "permissive", config.TLS.InternalGRPC.Mode)
		assert.Empty(t, config.TLS.PublicGRPC.Allow)
		assert.Equal(t, []string{"spiffe://td.example.internal/ns/store/sa/store"}, config.TLS.SecretsStore.Expect)
		assert.Equal(t, "store.example.internal", config.TLS.SecretsStore.ServerName)
		assert.Equal(t, "on", config.TLS.Webhooks.Mode)
		assert.Equal(t, []string{"spiffe://td.example.internal/ns/events/sa/collector"}, config.TLS.Analytics.Expect)
		assert.Equal(t, "orchestrator.td.example.internal", config.TLS.Orchestrator.ServerName)
	})

	t.Run("mutual TLS settings are empty when the chart renders none", func(t *testing.T) { //nolint:paralleltest // cannot call t.Setenv and t.Parallel
		config, err := Parse()
		require.NoError(t, err)
		assert.Equal(t, TLSConfig{}, config.TLS)
	})

	t.Run("sandbox data deletion clusters are a list of IDs and empty when unset", func(t *testing.T) {
		config, err := Parse()
		require.NoError(t, err)
		assert.Empty(t, config.SandboxDataDeletionClusters)

		cluster := uuid.New()
		t.Setenv("SANDBOX_DATA_DELETION_CLUSTERS", uuid.Nil.String()+","+cluster.String())

		config, err = Parse()
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{uuid.Nil, cluster}, config.SandboxDataDeletionClusters)

		t.Setenv("SANDBOX_DATA_DELETION_CLUSTERS", cluster.String()+","+uuid.Nil.String()+","+cluster.String())

		_, err = Parse()
		assert.ErrorContains(t, err, "twice")
	})

	// Not parallel: the subtests set the environment with t.Setenv.
	t.Run("sandbox data deletion cluster values are one entry per listed cluster and empty when unset", func(t *testing.T) {
		config, err := Parse()
		require.NoError(t, err)
		assert.Empty(t, config.SandboxDataDeletionClusterValues)

		t.Run("an empty list is no values", func(t *testing.T) {
			t.Setenv("SANDBOX_DATA_DELETION_CLUSTER_VALUES", "[]")

			config, err := Parse()
			require.NoError(t, err)
			assert.Empty(t, config.SandboxDataDeletionClusterValues)
		})

		t.Run("the API does not start on values while no cluster is listed", func(t *testing.T) {
			t.Setenv("SANDBOX_DATA_DELETION_CLUSTER_VALUES", fmt.Sprintf(`[{"cluster_id":%q}]`, uuid.Nil))

			_, err := Parse()
			assert.ErrorContains(t, err, "does not list")
		})

		cluster := uuid.New()
		t.Setenv("SANDBOX_DATA_DELETION_CLUSTERS", uuid.Nil.String()+","+cluster.String())
		entry := func(clusterID uuid.UUID, markSince string) string {
			return fmt.Sprintf(`{"cluster_id":%q,"mark_since":%q,"a_later_value":1}`, clusterID, markSince)
		}
		const markSince = "2026-01-02T15:04:05+01:00"

		t.Run("an entry is read, a key the API does not know is ignored, and mark_since can be left out", func(t *testing.T) {
			t.Setenv("SANDBOX_DATA_DELETION_CLUSTER_VALUES", fmt.Sprintf(`[%s,{"cluster_id":%q}]`, entry(cluster, markSince), uuid.Nil))

			config, err := Parse()
			require.NoError(t, err)
			require.Len(t, config.SandboxDataDeletionClusterValues, 2)
			want, err := time.Parse(time.RFC3339, markSince)
			require.NoError(t, err)
			assert.True(t, want.Equal(config.SandboxDataDeletionClusterValues[cluster].MarkSince), config.SandboxDataDeletionClusterValues[cluster].MarkSince)
			assert.True(t, config.SandboxDataDeletionClusterValues[uuid.Nil].MarkSince.IsZero())
		})

		for _, tt := range []struct{ name, values, wantErr string }{
			{name: "text that is not a list", values: entry(cluster, markSince), wantErr: "SandboxDataDeletionClusterValues"},
			{name: "the text null", values: "null", wantErr: "not a list"},
			{name: "a repeated ID", values: "[" + entry(cluster, markSince) + "," + entry(cluster, markSince) + "]", wantErr: "twice"},
			{name: "an ID that is not on the cluster list", values: "[" + entry(uuid.New(), markSince) + "]", wantErr: "does not list"},
			{name: "a time without an offset", values: "[" + entry(cluster, "2026-01-02T15:04:05") + "]", wantErr: "parsing time"},
			// The all-zero ID is listed: an entry without an ID must not read as it.
			{name: "an entry without an ID", values: fmt.Sprintf(`[{"mark_since":%q}]`, markSince), wantErr: "cluster_id"},
		} {
			t.Run("the API does not start on "+tt.name, func(t *testing.T) {
				t.Setenv("SANDBOX_DATA_DELETION_CLUSTER_VALUES", tt.values)

				_, err := Parse()
				assert.ErrorContains(t, err, tt.wantErr)
			})
		}
	})
}

// removeEnv was mostly copied from the implementation of t.Setenv
func removeEnv(t *testing.T, key string) {
	t.Helper()

	prevValue, ok := os.LookupEnv(key)

	require.NoError(t, os.Unsetenv(key))

	if ok {
		t.Cleanup(func() {
			os.Setenv(key, prevValue) //nolint:usetesting // we're doing fancy things here
		})
	} else {
		t.Cleanup(func() {
			os.Unsetenv(key)
		})
	}
}
