package config

import (
	"maps"
	"testing"

	"github.com/caarlos0/env/v11"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
)

func TestParse(t *testing.T) {
	t.Parallel()

	const variable = "SCHEDULING_GRPC_ADDRESS"
	valid := map[string]string{variable: ":50051", "INFRA_REDIS_URL": "redis://localhost:6379"}
	config, err := parseConfig(env.Options{Environment: valid})
	require.NoError(t, err)
	require.Equal(t, Config{
		GRPCAddress:                        ":50051",
		InfraRedisURL:                      "redis://localhost:6379",
		InfraRedisPoolSize:                 160,
		K8sOrchestratorPodLabelSelector:    "app.kubernetes.io/name=orchestrator",
		K8sTemplateManagerPodLabelSelector: "app.kubernetes.io/name=template-manager",
	}, config)

	for name, value := range map[string]*string{"missing": nil, "empty": new("")} {
		t.Run(variable+" "+name, func(t *testing.T) {
			t.Parallel()
			environment := maps.Clone(valid)
			delete(environment, variable)
			if value != nil {
				environment[variable] = *value
			}
			_, err := parseConfig(env.Options{Environment: environment})
			require.ErrorContains(t, err, variable)
		})
	}
}

func TestParseDeploymentEnvironment(t *testing.T) {
	t.Parallel()

	config, err := parseConfig(env.Options{Environment: map[string]string{
		"SCHEDULING_GRPC_ADDRESS": ":50051",
		"INFRA_REDIS_URL":         "redis://localhost:6379",
		"DEPLOYMENT_ENVIRONMENT":  "staging",
	}})
	require.NoError(t, err)
	require.Equal(t, "staging", config.DeploymentEnvironment)
}

func TestParseRedis(t *testing.T) {
	t.Parallel()

	config, err := parseConfig(env.Options{Environment: map[string]string{
		"SCHEDULING_GRPC_ADDRESS":   ":50051",
		"INFRA_REDIS_CLUSTER_URL":   "redis-cluster:6379",
		"INFRA_REDIS_TLS_CA_BASE64": "Y2E=",
		"INFRA_REDIS_TLS_ENABLED":   "true",
		"INFRA_REDIS_PASSWORD":      "secret",
		"INFRA_REDIS_POOL_SIZE":     "20",
	}})
	require.NoError(t, err)
	require.Equal(t, Config{
		GRPCAddress:           ":50051",
		InfraRedisClusterURL:  "redis-cluster:6379",
		InfraRedisTLSCABase64: "Y2E=",
		InfraRedisTLSEnabled:  true,
		InfraRedisPassword:    "secret",
		InfraRedisPoolSize:    20,

		K8sOrchestratorPodLabelSelector:    "app.kubernetes.io/name=orchestrator",
		K8sTemplateManagerPodLabelSelector: "app.kubernetes.io/name=template-manager",
	}, config)

	for name, environment := range map[string]map[string]string{
		"missing": {"SCHEDULING_GRPC_ADDRESS": ":50051"},
		"empty":   {"SCHEDULING_GRPC_ADDRESS": ":50051", "INFRA_REDIS_URL": "", "INFRA_REDIS_CLUSTER_URL": ""},
	} {
		t.Run("INFRA_REDIS_URL and INFRA_REDIS_CLUSTER_URL "+name, func(t *testing.T) {
			t.Parallel()
			_, err := parseConfig(env.Options{Environment: environment})
			require.EqualError(t, err, "invalid configuration: set INFRA_REDIS_URL or INFRA_REDIS_CLUSTER_URL")
		})
	}
}

func TestParseNodeDiscovery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		environment map[string]string
		want        func(*Config)
	}{
		{
			name: "off",
			want: func(*Config) {},
		},
		{
			name: "local",
			environment: map[string]string{
				"K8S_NAMESPACE":                    "e2b-orchestrator",
				"E2B_TLS_ORCHESTRATOR_EXPECT":      "spiffe://test.example/ns/e2b-orchestrator/sa/orchestrator",
				"E2B_TLS_ORCHESTRATOR_SERVER_NAME": "orchestrator.test.example",
			},
			want: func(c *Config) {
				c.K8sNamespace = "e2b-orchestrator"
				c.Orchestrator = mtls.HopSettings{Expect: []string{"spiffe://test.example/ns/e2b-orchestrator/sa/orchestrator"}, ServerName: "orchestrator.test.example"}
			},
		},
		{
			name: "remote",
			environment: map[string]string{
				"CLUSTER_SERVICE_GRPC_ADDRESS":        "cluster-registry:5010",
				"E2B_TLS_CLUSTER_SERVICE_CLIENT_MODE": "on",
			},
			want: func(c *Config) {
				c.ClusterServiceGrpcAddress = "cluster-registry:5010"
				c.ClusterService.Mode = "on"
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			environment := map[string]string{"SCHEDULING_GRPC_ADDRESS": ":50051", "INFRA_REDIS_URL": "redis://localhost:6379"}
			maps.Copy(environment, tt.environment)
			config, err := parseConfig(env.Options{Environment: environment})
			require.NoError(t, err)

			want := Config{
				GRPCAddress:                        ":50051",
				InfraRedisURL:                      "redis://localhost:6379",
				InfraRedisPoolSize:                 160,
				K8sOrchestratorPodLabelSelector:    "app.kubernetes.io/name=orchestrator",
				K8sTemplateManagerPodLabelSelector: "app.kubernetes.io/name=template-manager",
			}
			tt.want(&want)
			require.Equal(t, want, config)
		})
	}
}
