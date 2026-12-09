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
		GRPCAddress:                             ":50051",
		InfraRedisURL:                           "redis://localhost:6379",
		InfraRedisPoolSize:                      160,
		NomadOrchestratorServiceNames:           []string{"orchestrator"},
		NomadOrchestratorLegacyDiscoveryEnabled: true,
		K8sOrchestratorPodLabelSelector:         "app.kubernetes.io/name=orchestrator",
		K8sTemplateManagerPodLabelSelector:      "app.kubernetes.io/name=template-manager",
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

		NomadOrchestratorServiceNames:           []string{"orchestrator"},
		NomadOrchestratorLegacyDiscoveryEnabled: true,
		K8sOrchestratorPodLabelSelector:         "app.kubernetes.io/name=orchestrator",
		K8sTemplateManagerPodLabelSelector:      "app.kubernetes.io/name=template-manager",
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
				GRPCAddress:                             ":50051",
				InfraRedisURL:                           "redis://localhost:6379",
				InfraRedisPoolSize:                      160,
				NomadOrchestratorServiceNames:           []string{"orchestrator"},
				NomadOrchestratorLegacyDiscoveryEnabled: true,
				K8sOrchestratorPodLabelSelector:         "app.kubernetes.io/name=orchestrator",
				K8sTemplateManagerPodLabelSelector:      "app.kubernetes.io/name=template-manager",
			}
			tt.want(&want)
			require.Equal(t, want, config)
		})
	}
}

func TestParseLocalDiscovery(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		environment map[string]string
		provider    string
		want        func(*Config)
	}{
		"off": {
			want: func(*Config) {},
		},
		"K8S_NAMESPACE alone is kubernetes": {
			environment: map[string]string{"K8S_NAMESPACE": "e2b-orchestrator"},
			provider:    "kubernetes",
			want:        func(c *Config) { c.K8sNamespace = "e2b-orchestrator" },
		},
		"nomad": {
			environment: map[string]string{
				"SERVICE_DISCOVERY_PROVIDER":                  "nomad",
				"NOMAD_ADDRESS":                               "https://nomad.example",
				"NOMAD_TOKEN":                                 "nomad-token",
				"NOMAD_ORCHESTRATOR_SERVICE_NAMES":            "orchestrator,orchestrator-next",
				"NOMAD_ORCHESTRATOR_LEGACY_DISCOVERY_ENABLED": "false",
			},
			provider: "nomad",
			want: func(c *Config) {
				c.ServiceDiscoveryProvider = "nomad"
				c.NomadAddress = "https://nomad.example"
				c.NomadToken = "nomad-token"
				c.NomadOrchestratorServiceNames = []string{"orchestrator", "orchestrator-next"}
				c.NomadOrchestratorLegacyDiscoveryEnabled = false
			},
		},
		"nomad+kubernetes": {
			environment: map[string]string{
				"SERVICE_DISCOVERY_PROVIDER": "nomad+kubernetes",
				"NOMAD_ADDRESS":              "https://nomad.example",
				"K8S_NAMESPACE":              "e2b-orchestrator",
			},
			provider: "nomad+kubernetes",
			want: func(c *Config) {
				c.ServiceDiscoveryProvider = "nomad+kubernetes"
				c.NomadAddress = "https://nomad.example"
				c.K8sNamespace = "e2b-orchestrator"
			},
		},
		"nomad ignores K8S_NAMESPACE": {
			environment: map[string]string{
				"SERVICE_DISCOVERY_PROVIDER": "nomad",
				"NOMAD_ADDRESS":              "https://nomad.example",
				"K8S_NAMESPACE":              "e2b-orchestrator",
			},
			provider: "nomad",
			want: func(c *Config) {
				c.ServiceDiscoveryProvider = "nomad"
				c.NomadAddress = "https://nomad.example"
				c.K8sNamespace = "e2b-orchestrator"
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			environment := map[string]string{"SCHEDULING_GRPC_ADDRESS": ":50051", "INFRA_REDIS_URL": "redis://localhost:6379"}
			maps.Copy(environment, tt.environment)
			config, err := parseConfig(env.Options{Environment: environment})
			require.NoError(t, err)

			want := Config{
				GRPCAddress:                             ":50051",
				InfraRedisURL:                           "redis://localhost:6379",
				InfraRedisPoolSize:                      160,
				NomadOrchestratorServiceNames:           []string{"orchestrator"},
				NomadOrchestratorLegacyDiscoveryEnabled: true,
				K8sOrchestratorPodLabelSelector:         "app.kubernetes.io/name=orchestrator",
				K8sTemplateManagerPodLabelSelector:      "app.kubernetes.io/name=template-manager",
			}
			tt.want(&want)
			require.Equal(t, want, config)
			require.Equal(t, tt.provider, config.LocalDiscoveryProvider())
		})
	}
}

func TestParseLocalDiscoveryErrors(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		environment map[string]string
		err         string
	}{
		"nomad without NOMAD_ADDRESS": {
			environment: map[string]string{"SERVICE_DISCOVERY_PROVIDER": "nomad"},
			err:         "invalid configuration: SERVICE_DISCOVERY_PROVIDER=nomad needs NOMAD_ADDRESS",
		},
		"nomad+kubernetes without NOMAD_ADDRESS": {
			environment: map[string]string{"SERVICE_DISCOVERY_PROVIDER": "nomad+kubernetes", "K8S_NAMESPACE": "e2b-orchestrator"},
			err:         "invalid configuration: SERVICE_DISCOVERY_PROVIDER=nomad+kubernetes needs NOMAD_ADDRESS",
		},
		"nomad+kubernetes without K8S_NAMESPACE": {
			environment: map[string]string{"SERVICE_DISCOVERY_PROVIDER": "nomad+kubernetes", "NOMAD_ADDRESS": "https://nomad.example"},
			err:         "invalid configuration: SERVICE_DISCOVERY_PROVIDER=nomad+kubernetes needs K8S_NAMESPACE",
		},
		"kubernetes without K8S_NAMESPACE": {
			environment: map[string]string{"SERVICE_DISCOVERY_PROVIDER": "kubernetes"},
			err:         "invalid configuration: SERVICE_DISCOVERY_PROVIDER=kubernetes needs K8S_NAMESPACE",
		},
		"local": {
			environment: map[string]string{"SERVICE_DISCOVERY_PROVIDER": "local"},
			err:         "invalid configuration: SERVICE_DISCOVERY_PROVIDER=local is not supported; use nomad, kubernetes or nomad+kubernetes",
		},
		"unknown": {
			environment: map[string]string{"SERVICE_DISCOVERY_PROVIDER": "consul"},
			err:         `invalid configuration: unknown SERVICE_DISCOVERY_PROVIDER "consul"`,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			environment := map[string]string{"SCHEDULING_GRPC_ADDRESS": ":50051", "INFRA_REDIS_URL": "redis://localhost:6379"}
			maps.Copy(environment, tt.environment)
			_, err := parseConfig(env.Options{Environment: environment})
			require.EqualError(t, err, tt.err)
		})
	}
}
