package cfg

import (
	"errors"
	"slices"
	"strings"

	"github.com/caarlos0/env/v11"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

type Config struct {
	featureflags.Config

	HealthPort            uint16 `env:"HEALTH_PORT"             envDefault:"3003"`
	ProxyPort             uint16 `env:"PROXY_PORT"              envDefault:"3002"`
	OrchestratorProxyPort uint16 `env:"ORCHESTRATOR_PROXY_PORT" envDefault:"5007"`

	RedisURL         string `env:"REDIS_URL"`
	RedisClusterURL  string `env:"REDIS_CLUSTER_URL"`
	RedisTLSCABase64 string `env:"REDIS_TLS_CA_BASE64"`
	RedisTLSEnabled  bool   `env:"REDIS_TLS_ENABLED"`
	RedisPassword    string `env:"REDIS_PASSWORD"`
	RedisPoolSize    int    `env:"REDIS_POOL_SIZE"     envDefault:"40"`

	APIInternalGRPCAddress string `env:"API_INTERNAL_GRPC_ADDRESS"`
	APIEdgeGRPCAddress     string `env:"API_EDGE_GRPC_ADDRESS"`

	APIEdgeGRPCTokenFile         string `env:"API_EDGE_GRPC_TOKEN_FILE"`
	APIEdgeGRPCOAuthClientID     string `env:"API_EDGE_GRPC_OAUTH_CLIENT_ID"`
	APIEdgeGRPCOAuthClientSecret string `env:"API_EDGE_GRPC_OAUTH_CLIENT_SECRET"`
	APIEdgeGRPCOAuthTokenURL     string `env:"API_EDGE_GRPC_OAUTH_TOKEN_URL"`

	// ForwardedHostDomains are the domains under which a proxy in front may
	// name the sandbox in X-Forwarded-Host; empty ignores the header.
	ForwardedHostDomains []string `env:"FORWARDED_HOST_DOMAINS"`

	// ProjectHostDomains are the domains whose project hosts,
	// <project>.<domain>, name the sandbox in the routing headers; empty, the
	// default, serves none. Setting them needs DataPlaneDomain.
	ProjectHostDomains []string `env:"PROJECT_HOST_DOMAINS"`

	// DataPlaneDomain is the domain this plane serves sandbox hosts under,
	// <port>-<sandbox ID>.<domain>: its data_plane_domain in the proxies'
	// plane list. A project host goes on to the next hop as the sandbox's host
	// under it.
	DataPlaneDomain string `env:"DATA_PLANE_DOMAIN"`

	// TLS is the mutual TLS settings of the client hops.
	TLS TLSConfig
}

func Parse() (Config, error) {
	config, err := env.ParseAsWithOptions[Config](env.Options{})
	if err != nil {
		return Config{}, err
	}
	if config.OrchestratorProxyPort == 0 {
		return Config{}, errors.New("ORCHESTRATOR_PROXY_PORT must be greater than zero")
	}
	config.DataPlaneDomain = strings.TrimSuffix(strings.TrimSpace(config.DataPlaneDomain), ".")
	servesProjectHosts := slices.ContainsFunc(config.ProjectHostDomains, func(domain string) bool {
		return strings.TrimSuffix(strings.TrimSpace(domain), ".") != ""
	})
	if servesProjectHosts && config.DataPlaneDomain == "" {
		return Config{}, errors.New("PROJECT_HOST_DOMAINS needs DATA_PLANE_DOMAIN")
	}

	return config, nil
}
