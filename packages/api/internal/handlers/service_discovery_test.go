package handlers

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/planes"
)

func TestServiceDiscoveryConfig_CarriesEveryDiscoverySetting(t *testing.T) {
	t.Parallel()

	got := serviceDiscoveryConfig(cfg.Config{
		ServiceDiscoveryProvider:                cfg.ServiceDiscoveryProviderNomadKubernetes,
		NomadAddress:                            "http://nomad.example:4646",
		NomadToken:                              "nomad-token",
		NomadOrchestratorServiceNames:           []string{"orchestrator", "orchestrator-next"},
		NomadOrchestratorLegacyDiscoveryEnabled: true,
		LocalOrchestratorAddress:                "127.0.0.1:6123",
		K8sAPIEndpoint:                          "https://dns-endpoint.example",
		K8sNamespace:                            "e2b",
		K8sOrchestratorPodLabelSelector:         "app.kubernetes.io/name=orchestrator",
		K8sTemplateManagerPodLabelSelector:      "app.kubernetes.io/name=template-manager",
	})

	assert.Equal(t, planes.Config{
		NomadAddress:                            "http://nomad.example:4646",
		NomadToken:                              "nomad-token",
		NomadOrchestratorServiceNames:           []string{"orchestrator", "orchestrator-next"},
		NomadOrchestratorLegacyDiscoveryEnabled: true,
		K8sAPIEndpoint:                          "https://dns-endpoint.example",
		K8sNamespace:                            "e2b",
		K8sOrchestratorPodLabelSelector:         "app.kubernetes.io/name=orchestrator",
		K8sTemplateManagerPodLabelSelector:      "app.kubernetes.io/name=template-manager",
		LocalOrchestratorAddress:                "127.0.0.1:6123",
	}, got)
}

func TestLocalRegistryOwnsOrchestrators_FollowsTheProviderNotTheEnvironment(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		configured string
		localEnv   bool
		wantOwns   bool
	}{
		"unset in a local environment resolves to local, so the registry owns them": {
			configured: "", localEnv: true, wantOwns: true,
		},
		"nomad named explicitly in a local environment keeps its node plane": {
			configured: cfg.ServiceDiscoveryProviderNomad, localEnv: true, wantOwns: false,
		},
		"kubernetes named explicitly in a local environment keeps its node plane": {
			configured: cfg.ServiceDiscoveryProviderKubernetes, localEnv: true, wantOwns: false,
		},
		"the composed mode keeps its node plane": {
			configured: cfg.ServiceDiscoveryProviderNomadKubernetes, localEnv: true, wantOwns: false,
		},
		"nomad anywhere else keeps its node plane": {
			configured: "", localEnv: false, wantOwns: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			provider := planes.Provider(tt.configured, tt.localEnv)
			assert.Equal(t, tt.wantOwns, provider == cfg.ServiceDiscoveryProviderLocal)
		})
	}
}
