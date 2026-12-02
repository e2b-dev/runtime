package config

import (
	"errors"
	"fmt"
	"os"

	"github.com/caarlos0/env/v11"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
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

	// K8sNamespace turns on the local cluster's node discovery.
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

	return cfg, nil
}
