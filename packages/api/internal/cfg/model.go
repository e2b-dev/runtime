package cfg

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	sharedauth "github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/planes"
)

// RequestTimeout is the context deadline applied to each API request. It
// bounds work a request leaves running for other requests too, such as the
// shared sandbox list read, which must never be cut shorter than a request's
// own read would have been. It must stay below the HTTP server's write
// timeout so the context cancels before the write deadline kills the
// connection (WriteTimeout does NOT cancel r.Context(); see
// https://github.com/golang/go/issues/59602).
const RequestTimeout = 70 * time.Second

const (
	ServiceDiscoveryProviderNomad           = planes.ProviderNomad
	ServiceDiscoveryProviderKubernetes      = planes.ProviderKubernetes
	ServiceDiscoveryProviderNomadKubernetes = planes.ProviderNomadKubernetes
	ServiceDiscoveryProviderLocal           = planes.ProviderLocal
)

type Config struct {
	featureflags.Config

	AdminToken string `env:"ADMIN_TOKEN"`

	AnalyticsCollectorAPIToken string `env:"ANALYTICS_COLLECTOR_API_TOKEN"`
	// AnalyticsCollectorHost is the hostname, or "host:port" address, of the
	// analytics collector. Without a port, 443 is used. Empty disables
	// analytics reporting entirely.
	AnalyticsCollectorHost string `env:"ANALYTICS_COLLECTOR_HOST"`
	// AnalyticsCollectorTLS controls whether the collector connection uses
	// TLS. Set to false only for a plaintext collector on loopback, as the
	// local development one is; the API token is sent unencrypted then.
	AnalyticsCollectorTLS bool `env:"ANALYTICS_COLLECTOR_TLS" envDefault:"true"`

	ClickhouseConnectionString  string   `env:"CLICKHOUSE_CONNECTION_STRING"`
	ClickhouseConnectionStrings []string `env:"CLICKHOUSE_CONNECTION_STRINGS" envSeparator:";"`

	LokiPassword string `env:"LOKI_PASSWORD"`
	// LokiURL is optional: without it the api has no Loki client, and sandbox
	// and build log reads must be routed to ClickHouse by logs-read-config.
	LokiURL  string `env:"LOKI_URL"`
	LokiUser string `env:"LOKI_USER"`

	// ServiceDiscoveryProvider selects how the API discovers orchestrator and
	// template-manager instances. Left unset it is nomad, except in a local
	// environment, which has no Nomad agent — see planes.Provider. It
	// carries no envDefault precisely so that "unset" stays distinguishable
	// from "set to nomad", which an operator running a local Nomad agent needs.
	// Allowed values:
	//   "nomad"            (default) - query the local Nomad agent's HTTP API.
	//   "kubernetes"                 - list pods via the K8s API.
	//   "nomad+kubernetes"           - the deduplicated union of both.
	ServiceDiscoveryProvider string `env:"SERVICE_DISCOVERY_PROVIDER"`

	NomadAddress string `env:"NOMAD_ADDRESS" envDefault:"http://localhost:4646"`
	NomadToken   string `env:"NOMAD_TOKEN"`

	// NomadOrchestratorServiceNames is the comma-separated list of
	// Nomad-native service names whose registrations enumerate orchestrator
	// instances (GET /v1/service/<name> per name, results unioned). Every
	// orchestrator jobspec registers one of these services, regardless of
	// job type or node pool. Used when ServiceDiscoveryProvider is nomad or
	// nomad+kubernetes.
	NomadOrchestratorServiceNames []string `env:"NOMAD_ORCHESTRATOR_SERVICE_NAMES" envDefault:"orchestrator" envSeparator:","`

	// NomadOrchestratorLegacyDiscoveryEnabled enables a node-pool-based
	// discovery FALLBACK unioned with the service-based discovery above: all
	// ready Nomad nodes in the "default" pool are assumed to run an
	// orchestrator on the well-known port. It covers orchestrator jobs
	// deployed from jobspecs that register their service with an empty
	// Address (pre-port-label-fix), which service discovery skips as
	// unroutable, and removes any rollout ordering constraint between the
	// API and orchestrator releases. Set to false once no legacy orchestrator
	// jobs remain. Used when ServiceDiscoveryProvider is nomad or
	// nomad+kubernetes.
	NomadOrchestratorLegacyDiscoveryEnabled bool `env:"NOMAD_ORCHESTRATOR_LEGACY_DISCOVERY_ENABLED" envDefault:"true"`

	// LocalOrchestratorAddress is the "host:port" address of a statically
	// configured orchestrator instance. Required when
	// ServiceDiscoveryProvider=local. Used for local dev against the darwin
	// dummy orchestrator.
	LocalOrchestratorAddress string `env:"LOCAL_ORCHESTRATOR_ADDRESS" envDefault:"127.0.0.1:5008"`

	// Used when ServiceDiscoveryProvider is kubernetes or nomad+kubernetes.
	// Empty K8sAPIEndpoint uses the pod's own ServiceAccount and only works
	// inside the cluster; set it to reach a cluster from outside, on Google ADC.
	K8sAPIEndpoint                     string `env:"K8S_API_ENDPOINT"`
	K8sNamespace                       string `env:"K8S_NAMESPACE"                           envDefault:"default"`
	K8sOrchestratorPodLabelSelector    string `env:"K8S_ORCHESTRATOR_POD_LABEL_SELECTOR"     envDefault:"app.kubernetes.io/name=orchestrator"`
	K8sTemplateManagerPodLabelSelector string `env:"K8S_TEMPLATE_MANAGER_POD_LABEL_SELECTOR" envDefault:"app.kubernetes.io/name=template-manager"`

	PostgresConnectionString string `env:"POSTGRES_CONNECTION_STRING,required,notEmpty"`
	DBMaxOpenConnections     int32  `env:"DB_MAX_OPEN_CONNECTIONS"                      envDefault:"40"`
	DBMinIdleConnections     int32  `env:"DB_MIN_IDLE_CONNECTIONS"                      envDefault:"5"`

	// PostgresReadReplicaConnectionString points read-only queries that tolerate
	// replica lag at a read replica, with the same pool sizes as the primary.
	// Empty keeps them on the primary.
	PostgresReadReplicaConnectionString string `env:"POSTGRES_READ_REPLICA_CONNECTION_STRING"`

	AuthDBConnectionString   string `env:"AUTH_DB_CONNECTION_STRING"`
	AuthDBMinIdleConnections int32  `env:"AUTH_DB_MIN_IDLE_CONNECTIONS" envDefault:"5"`
	AuthDBMaxOpenConnections int32  `env:"AUTH_DB_MAX_OPEN_CONNECTIONS" envDefault:"20"`

	PosthogAPIKey string `env:"POSTHOG_API_KEY"`

	SplitExpirationReaders bool   `env:"VALKEY_SPLIT_EXPIRATION_READERS"`
	PodName                string `env:"POD_NAME"`
	PodNamespace           string `env:"POD_NAMESPACE"`

	RedisURL         string `env:"REDIS_URL"`
	RedisClusterURL  string `env:"REDIS_CLUSTER_URL"`
	RedisTLSCABase64 string `env:"REDIS_TLS_CA_BASE64"`
	RedisTLSEnabled  bool   `env:"REDIS_TLS_ENABLED"`
	RedisPassword    string `env:"REDIS_PASSWORD"`
	RedisPoolSize    int    `env:"REDIS_POOL_SIZE"     envDefault:"160"`

	APIInternalGrpcPort uint16 `env:"API_INTERNAL_GRPC_PORT" envDefault:"5009"`
	APIEdgeGrpcPort     uint16 `env:"API_EDGE_GRPC_PORT"     envDefault:"5109"`

	ResumeVerificationKMSVersions []string `env:"RESUME_SIGNING_KMS_VERSION"   envSeparator:","`
	ResumeVerificationJWKS        string   `env:"RESUME_VERIFICATION_JWKS"`
	ClientProxyOIDCIssuerURL      string   `env:"CLIENT_PROXY_OIDC_ISSUER_URL"`

	SandboxAccessTokenHashSeed string `env:"SANDBOX_ACCESS_TOKEN_HASH_SEED"`

	// SecretsStoreBackendGrpcAddress is the gRPC target of the secrets store
	// management backend, either "host:port" or a schemed target such as
	// "dns:///name:port" for a headless Service. Optional: when empty the API
	// keeps serving every other route and answers the secret management routes
	// with the same forbidden response the feature gate produces.
	SecretsStoreBackendGrpcAddress string `env:"SECRETS_STORE_BACKEND_GRPC_ADDRESS"`

	// WebhooksBackendGrpcAddress is the sandbox events and webhook management
	// backend. Unset leaves those routes registered and answering as they do
	// when the backend is absent, so the surface does not depend on the wiring.
	WebhooksBackendGrpcAddress string `env:"WEBHOOKS_BACKEND_GRPC_ADDRESS"`

	// TrustBindingsBackendGrpcAddress is the trust binding management
	// backend, which owns a project's keyless access rules. Unset leaves the
	// trust binding routes registered and answering 503.
	TrustBindingsBackendGrpcAddress string `env:"TRUST_BINDINGS_BACKEND_GRPC_ADDRESS"`

	// ClusterServiceGrpcAddress is the gRPC target of the cluster service,
	// which stores the remote clusters. Optional: when empty the API runs on
	// the local cluster alone and answers the cluster admin and management
	// routes with 503, and refuses to start while a team is assigned to a
	// remote cluster.
	ClusterServiceGrpcAddress string `env:"CLUSTER_SERVICE_GRPC_ADDRESS"`

	// SchedulingAPIGrpcAddress is the gRPC target of scheduling-api, either
	// "host:port" or a schemed target such as "dns:///name:port" for a
	// headless Service, so that every replica gets its own connection.
	// Optional: when empty the API makes no connection to it.
	SchedulingAPIGrpcAddress string `env:"SCHEDULING_API_GRPC_ADDRESS"`

	VolumesToken VolumesTokenConfig

	AuthProvider      sharedauth.ProviderConfig `env:"AUTH_PROVIDER_CONFIG"`
	AdminAuthProvider sharedauth.ProviderConfig `env:"ADMIN_AUTH_PROVIDER_CONFIG"`
	TelemetryReaderID string                    `env:"TELEMETRY_READER_ID"`

	ProjectTokenBundleURL         string `env:"PROJECT_TOKEN_BUNDLE_URL"`
	ProjectTokenAudience          string `env:"PROJECT_TOKEN_AUDIENCE"`
	ProjectControlPlaneHostDomain string `env:"PROJECT_CONTROL_PLANE_HOST_DOMAIN"`
	// EnforceProjectHost rejects credentials that do not match the project host
	// when ProjectControlPlaneHostDomain is set. Set to false during rollout to
	// log mismatches without refusing requests.
	EnforceProjectHost bool `env:"ENFORCE_PROJECT_HOST" envDefault:"true"`
	// ProjectDataPlaneHostDomain is the domain of the project hosts that serve
	// sandbox traffic. When it and ProjectControlPlaneHostDomain are set,
	// responses name the project's hosts under both in X-E2B-Alt-Used.
	ProjectDataPlaneHostDomain string `env:"PROJECT_DATA_PLANE_HOST_DOMAIN"`

	DefaultPersistentVolumeType     string `env:"DEFAULT_PERSISTENT_VOLUME_TYPE"`
	PlaceholderPersistentVolumeType string `env:"PLACEHOLDER_PERSISTENT_VOLUME_TYPE" envDefault:"__DEFAULT_VOLUME_TYPE__"`

	// DefaultPersistentVolumeTypeByRegion is the per-region default volume type,
	// e.g. "us-west3:zonalfilestore-us-west3". A team's region is resolved from
	// the region= node labels of the nodes its scheduling labels select; Terraform
	// derives this map from the volume types themselves and fails the plan when a
	// region with several types lacks an explicit default.
	DefaultPersistentVolumeTypeByRegion map[string]string `env:"DEFAULT_PERSISTENT_VOLUME_TYPE_BY_REGION"`

	// DomainName is the public domain of this deployment. It builds API-facing
	// URLs, such as the volume token audience. It is not a LaunchDarkly key.
	DomainName string `env:"DOMAIN_NAME" envDefault:""`

	// BestOfKHugepageMemory includes hugepage-pool load in best-of-K
	// placement (max of CPU and pool). A node that reports no pool scores
	// 0.5, so clusters without a pool should set this false and rank on CPU.
	BestOfKHugepageMemory bool `env:"BEST_OF_K_HUGEPAGE_MEMORY" envDefault:"true"`

	// TemplatesDefaultPublic is the visibility a template gets when a build
	// creates it. Templates that already exist keep their stored visibility.
	// Self-hosted deployments whose teams start each other's templates set it true.
	TemplatesDefaultPublic bool `env:"TEMPLATES_DEFAULT_PUBLIC"`

	// SandboxDataDeletionClusters lists the clusters on which a pause, snapshot
	// or fork of a sandbox is refused, and the sandbox ended, once its record
	// or its project is deleted, and on which a snapshot cannot take a name.
	// A replica with a list also schedules the outbox's sandbox data deletion
	// pass and works its queue. The all-zero ID is this API's own cluster.
	// Empty enrols no cluster. The API does not start on a repeated ID: the
	// pass would read that cluster twice.
	SandboxDataDeletionClusters []uuid.UUID `env:"SANDBOX_DATA_DELETION_CLUSTERS"`

	// SandboxDataDeletionClusterValues is a JSON list with one entry for each
	// cluster of SandboxDataDeletionClusters that has a value:
	//
	//	[{"cluster_id":"<id>","mark_since":"2026-01-02T15:04:05Z"}]
	//
	// The API does not start on a repeated ID, an ID that is not listed, an
	// entry without an ID or a time without an offset. It ignores a key it does
	// not know, so a replica still starts when a later release adds a value.
	SandboxDataDeletionClusterValues SandboxDataDeletionClusterValues `env:"SANDBOX_DATA_DELETION_CLUSTER_VALUES"`

	// OutboxMaxWorkers limits concurrent jobs on the default queue per replica.
	OutboxMaxWorkers int `env:"OUTBOX_MAX_WORKERS" envDefault:"10"`
	// OutboxBacklogInterval is how often the outbox backlog gauges are read
	// from the database.
	OutboxBacklogInterval time.Duration `env:"OUTBOX_BACKLOG_INTERVAL" envDefault:"30s"`
	// PausedExpiryInterval is how often the outbox sweeps expired paused
	// sandboxes, PausedExpiryBatchSize how many it reads at once, and
	// PausedExpiryConcurrency how many it handles at once. The
	// paused-sandbox-expiry-mode flag decides what the sweep does with them.
	PausedExpiryInterval    time.Duration `env:"PAUSED_EXPIRY_INTERVAL"    envDefault:"5m"`
	PausedExpiryBatchSize   int32         `env:"PAUSED_EXPIRY_BATCH_SIZE"  envDefault:"100"`
	PausedExpiryConcurrency int           `env:"PAUSED_EXPIRY_CONCURRENCY" envDefault:"8"`

	// TLS is the mutual TLS settings of the api's ports and client hops.
	TLS TLSConfig
}

// SandboxDataDeletionClusterValues is what a person records for the clusters
// listed in SandboxDataDeletionClusters, by cluster ID.
type SandboxDataDeletionClusterValues map[uuid.UUID]SandboxDataDeletionCluster

type SandboxDataDeletionCluster struct {
	// MarkSince is the time from which every fork and every snapshot of a
	// sandbox on the cluster left a row that names the sandbox. Zero is not
	// set: no deleted sandbox there is then known to have had neither.
	MarkSince time.Time `json:"mark_since"`
}

func parseSandboxDataDeletionClusterValues(v string) (any, error) {
	var entries []struct {
		SandboxDataDeletionCluster

		// A pointer: an entry without an ID must not read as the all-zero ID,
		// which is this API's own cluster.
		ClusterID *uuid.UUID `json:"cluster_id"`
	}
	if err := json.Unmarshal([]byte(v), &entries); err != nil {
		return nil, err
	}
	// The text null decodes without an error and leaves no list.
	if entries == nil {
		return nil, errors.New("not a list")
	}
	values := make(SandboxDataDeletionClusterValues, len(entries))
	for _, entry := range entries {
		if entry.ClusterID == nil {
			return nil, errors.New("an entry has no cluster_id")
		}
		if _, repeated := values[*entry.ClusterID]; repeated {
			return nil, fmt.Errorf("cluster %s is named twice", *entry.ClusterID)
		}
		values[*entry.ClusterID] = entry.SandboxDataDeletionCluster
	}

	return values, nil
}

type FailureCondition string

const (
	FailureConditionInvalidServiceDiscoveryProvider FailureCondition = "invalid_service_discovery_provider"
)

type FailureError struct {
	Condition FailureCondition
	err       error
}

func (e *FailureError) Error() string {
	return e.err.Error()
}

func (e *FailureError) Unwrap() error {
	return e.err
}

func ParseFailureCondition(err error) (FailureCondition, bool) {
	var failureErr *FailureError
	if !errors.As(err, &failureErr) {
		return "", false
	}

	return failureErr.Condition, true
}

func newFailureError(condition FailureCondition, message string) error {
	return &FailureError{
		Condition: condition,
		err:       errors.New(message),
	}
}

type JWTSigningKey any

type VolumesTokenConfig struct {
	// Enabled explicitly toggles volume content token signing. When true (the
	// default), all signing env vars are required. Set to false when volumes are
	// disabled so the signing env vars may be omitted entirely.
	Enabled bool `env:"VOLUME_TOKEN_ENABLED" envDefault:"true"`

	Issuer         string            `env:"VOLUME_TOKEN_ISSUER"`
	SigningMethod  jwt.SigningMethod `env:"VOLUME_TOKEN_SIGNING_METHOD"`
	SigningKey     JWTSigningKey     `env:"VOLUME_TOKEN_SIGNING_KEY"`
	SigningKeyName string            `env:"VOLUME_TOKEN_SIGNING_KEY_NAME"`
	Duration       time.Duration     `env:"VOLUME_TOKEN_DURATION"         envDefault:"1h"`
}

// IsConfigured reports whether volume content token signing is enabled.
func (c VolumesTokenConfig) IsConfigured() bool {
	return c.Enabled
}

// validate ensures that when signing is enabled all required signing env vars
// are present. A partial config is a deployment mistake and should fail fast at
// startup.
func (c VolumesTokenConfig) validate() error {
	if !c.Enabled {
		return nil
	}

	var missing []string
	if c.Issuer == "" {
		missing = append(missing, "VOLUME_TOKEN_ISSUER")
	}
	if c.SigningMethod == nil {
		missing = append(missing, "VOLUME_TOKEN_SIGNING_METHOD")
	}
	if c.SigningKey == nil {
		missing = append(missing, "VOLUME_TOKEN_SIGNING_KEY")
	}
	if c.SigningKeyName == "" {
		missing = append(missing, "VOLUME_TOKEN_SIGNING_KEY_NAME")
	}

	if len(missing) > 0 {
		return fmt.Errorf("VOLUME_TOKEN_ENABLED is set but the following are missing: %s", strings.Join(missing, ", "))
	}

	return nil
}

var (
	ErrInvalidJWTSigningKey = errors.New("JWT signing key must be in the format '$TYPE:base64($VALUE)'")
	ErrUnknownKeyType       = errors.New("unknown JWT signing key type")

	parserFuncs = map[reflect.Type]env.ParserFunc{
		reflect.TypeFor[sharedauth.ProviderConfig](): func(v string) (any, error) {
			return sharedauth.ParseProviderConfig(v)
		},
		reflect.TypeFor[JWTSigningKey](): func(v string) (any, error) {
			keyPieces := strings.SplitN(v, ":", 2)
			if len(keyPieces) != 2 {
				return nil, ErrInvalidJWTSigningKey
			}

			keyType := keyPieces[0]
			keyValue, err := base64.StdEncoding.DecodeString(keyPieces[1])
			if err != nil {
				return nil, errors.New("JWT signing key must be base64 encoded")
			}

			switch strings.ToUpper(keyType) {
			case "ECDSA":
				return jwt.ParseECPrivateKeyFromPEM(keyValue)
			case "RSA":
				return jwt.ParseRSAPrivateKeyFromPEM(keyValue)
			case "HMAC":
				return keyValue, nil
			case "ED25519":
				return jwt.ParseEdPrivateKeyFromPEM(keyValue)
			default:
				return nil, fmt.Errorf("%s: %w", keyType, ErrUnknownKeyType)
			}
		},
		reflect.TypeFor[jwt.SigningMethod](): func(v string) (any, error) {
			method := jwt.GetSigningMethod(v)
			if method == nil {
				return nil, fmt.Errorf("unknown signing method: %s", v)
			}

			return method, nil
		},
		reflect.TypeFor[SandboxDataDeletionClusterValues](): parseSandboxDataDeletionClusterValues,
	}
)

func Parse() (Config, error) {
	config, err := env.ParseAsWithOptions[Config](env.Options{
		FuncMap: parserFuncs,
	})
	if err != nil {
		return Config{}, err
	}

	if config.AuthDBConnectionString == "" {
		config.AuthDBConnectionString = config.PostgresConnectionString
	}

	if !slices.Contains([]string{"", ServiceDiscoveryProviderNomad, ServiceDiscoveryProviderKubernetes, ServiceDiscoveryProviderNomadKubernetes, ServiceDiscoveryProviderLocal}, config.ServiceDiscoveryProvider) {
		return config, newFailureError(
			FailureConditionInvalidServiceDiscoveryProvider,
			fmt.Sprintf("invalid service discovery provider: %s", config.ServiceDiscoveryProvider),
		)
	}

	if err := config.VolumesToken.validate(); err != nil {
		return config, err
	}

	if config.ProjectControlPlaneHostDomain != "" {
		if err := id.ValidateProjectHostDomain(config.ProjectControlPlaneHostDomain); err != nil {
			return config, err
		}
	}
	if config.ProjectDataPlaneHostDomain != "" {
		if err := id.ValidateProjectHostDomain(config.ProjectDataPlaneHostDomain); err != nil {
			return config, errors.New("PROJECT_DATA_PLANE_HOST_DOMAIN must be a lowercase DNS name without a trailing dot")
		}
	}

	for i, clusterID := range config.SandboxDataDeletionClusters {
		if slices.Contains(config.SandboxDataDeletionClusters[:i], clusterID) {
			return config, fmt.Errorf("SANDBOX_DATA_DELETION_CLUSTERS names cluster %s twice", clusterID)
		}
	}
	for clusterID := range config.SandboxDataDeletionClusterValues {
		if !slices.Contains(config.SandboxDataDeletionClusters, clusterID) {
			return config, fmt.Errorf("SANDBOX_DATA_DELETION_CLUSTER_VALUES names cluster %s, which SANDBOX_DATA_DELETION_CLUSTERS does not list", clusterID)
		}
	}

	// A zero batch would never finish a page, and a zero interval would rerun
	// the sweep without pause.
	if config.PausedExpiryInterval <= 0 || config.PausedExpiryBatchSize <= 0 || config.PausedExpiryConcurrency <= 0 {
		return config, errors.New("PAUSED_EXPIRY_INTERVAL, PAUSED_EXPIRY_BATCH_SIZE and PAUSED_EXPIRY_CONCURRENCY must be positive")
	}

	return config, nil
}
