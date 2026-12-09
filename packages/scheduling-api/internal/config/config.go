package config

import (
	"errors"
	"fmt"
	"os"

	"github.com/caarlos0/env/v11"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/planes"
)

type Config struct {
	featureflags.Config

	TLS         mtls.ListenerSettings `envPrefix:"E2B_TLS_GRPC_"`
	GRPCAddress string                `env:"SCHEDULING_GRPC_ADDRESS,required,notEmpty"`

	InfraRedisURL         string `env:"INFRA_REDIS_URL"`
	InfraRedisClusterURL  string `env:"INFRA_REDIS_CLUSTER_URL"`
	InfraRedisTLSCABase64 string `env:"INFRA_REDIS_TLS_CA_BASE64"`
	InfraRedisTLSEnabled  bool   `env:"INFRA_REDIS_TLS_ENABLED"`
	InfraRedisPassword    string `env:"INFRA_REDIS_PASSWORD"`
	InfraRedisPoolSize    int    `env:"INFRA_REDIS_POOL_SIZE"     envDefault:"160"`

	// ServiceDiscoveryProvider selects the local cluster's node discovery. An
	// unset provider is kubernetes when K8sNamespace is set and off otherwise.
	ServiceDiscoveryProvider                string   `env:"SERVICE_DISCOVERY_PROVIDER"`
	NomadAddress                            string   `env:"NOMAD_ADDRESS"`
	NomadToken                              string   `env:"NOMAD_TOKEN"`
	NomadOrchestratorServiceNames           []string `env:"NOMAD_ORCHESTRATOR_SERVICE_NAMES"            envDefault:"orchestrator" envSeparator:","`
	NomadOrchestratorLegacyDiscoveryEnabled bool     `env:"NOMAD_ORCHESTRATOR_LEGACY_DISCOVERY_ENABLED" envDefault:"true"`

	K8sNamespace                       string `env:"K8S_NAMESPACE"`
	K8sAPIEndpoint                     string `env:"K8S_API_ENDPOINT"`
	K8sOrchestratorPodLabelSelector    string `env:"K8S_ORCHESTRATOR_POD_LABEL_SELECTOR"     envDefault:"app.kubernetes.io/name=orchestrator"`
	K8sTemplateManagerPodLabelSelector string `env:"K8S_TEMPLATE_MANAGER_POD_LABEL_SELECTOR" envDefault:"app.kubernetes.io/name=template-manager"`
	// ClusterServiceGrpcAddress turns on the remote clusters' node discovery.
	ClusterServiceGrpcAddress string `env:"CLUSTER_SERVICE_GRPC_ADDRESS"`

	Orchestrator   mtls.HopSettings `envPrefix:"E2B_TLS_ORCHESTRATOR_"`
	ClusterService mtls.HopSettings `envPrefix:"E2B_TLS_CLUSTER_SERVICE_"`
}

func Parse() (Config, error) {
	return parseConfig(env.Options{Environment: env.ToMap(os.Environ())})
}

func parseConfig(options env.Options) (Config, error) {
	cfg, err := env.ParseAsWithOptions[Config](options)
	if err != nil {
		return Config{}, fmt.Errorf("invalid configuration: %w", err)
	}
	if cfg.InfraRedisURL == "" && cfg.InfraRedisClusterURL == "" {
		return Config{}, errors.New("invalid configuration: set INFRA_REDIS_URL or INFRA_REDIS_CLUSTER_URL")
	}
	if err := cfg.validateLocalDiscovery(); err != nil {
		return Config{}, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

// LocalDiscoveryProvider is the provider of the local cluster's node
// discovery, empty when it is off.
func (c Config) LocalDiscoveryProvider() string {
	if c.ServiceDiscoveryProvider == "" && c.K8sNamespace != "" {
		return planes.ProviderKubernetes
	}

	return c.ServiceDiscoveryProvider
}

// LocalDiscovery is the configuration of the local cluster's discovery planes.
func (c Config) LocalDiscovery() planes.Config {
	return planes.Config{
		NomadAddress:                            c.NomadAddress,
		NomadToken:                              c.NomadToken,
		NomadOrchestratorServiceNames:           c.NomadOrchestratorServiceNames,
		NomadOrchestratorLegacyDiscoveryEnabled: c.NomadOrchestratorLegacyDiscoveryEnabled,
		K8sAPIEndpoint:                          c.K8sAPIEndpoint,
		K8sNamespace:                            c.K8sNamespace,
		K8sOrchestratorPodLabelSelector:         c.K8sOrchestratorPodLabelSelector,
		K8sTemplateManagerPodLabelSelector:      c.K8sTemplateManagerPodLabelSelector,
	}
}

func (c Config) validateLocalDiscovery() error {
	provider := c.LocalDiscoveryProvider()
	switch provider {
	case "":
		return nil
	case planes.ProviderNomad, planes.ProviderKubernetes, planes.ProviderNomadKubernetes:
	case planes.ProviderLocal:
		return errors.New("SERVICE_DISCOVERY_PROVIDER=local is not supported; use nomad, kubernetes or nomad+kubernetes")
	default:
		return fmt.Errorf("unknown SERVICE_DISCOVERY_PROVIDER %q", provider)
	}

	if provider != planes.ProviderKubernetes && c.NomadAddress == "" {
		return fmt.Errorf("SERVICE_DISCOVERY_PROVIDER=%s needs NOMAD_ADDRESS", provider)
	}

	// An empty namespace lists the pods of every namespace.
	if provider != planes.ProviderNomad && c.K8sNamespace == "" {
		return fmt.Errorf("SERVICE_DISCOVERY_PROVIDER=%s needs K8S_NAMESPACE", provider)
	}

	return nil
}
