//go:build linux

package cfg

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"

	"github.com/caarlos0/env/v11"
	"github.com/willscott/go-nfs"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

const DefaultBusyboxVersion = "1.36.1"

type BuilderConfig struct {
	featureflags.Config

	FirecrackerVersionsDir string `env:"FIRECRACKER_VERSIONS_DIR" envDefault:"/fc-versions"`
	// FirecrackerLogLevel, when set (Error, Warning, Info, Debug, Trace), raises
	// Firecracker's own log level; its log goes to stdout and lands in the
	// sandbox logger like the guest's serial output. Empty keeps the default.
	FirecrackerLogLevel string `env:"FIRECRACKER_LOG_LEVEL"   envDefault:""`
	BusyboxVersion      string `env:"BUSYBOX_VERSION"         envDefault:"1.36.1"`
	HostBusyboxDir      string `env:"HOST_BUSYBOX_DIR"        envDefault:"/fc-busybox"`
	HostEnvdPath        string `env:"HOST_ENVD_PATH"          envDefault:"/fc-envd/envd"`
	HostKernelsDir      string `env:"HOST_KERNELS_DIR"        envDefault:"/fc-kernels"`
	OrchestratorBaseDir string `env:"ORCHESTRATOR_BASE_PATH"  envDefault:"/orchestrator"`
	SandboxDir          string `env:"SANDBOX_DIR"             envDefault:"/fc-vm"`
	SharedChunkCacheDir string `env:"SHARED_CHUNK_CACHE_PATH"`
	TemplatesDir        string `env:"TEMPLATES_DIR,expand"    envDefault:"${ORCHESTRATOR_BASE_PATH}/build-templates"`

	DefaultCacheDir string `env:"DEFAULT_CACHE_DIR,expand" envDefault:"${ORCHESTRATOR_BASE_PATH}/build"`

	// BaseImageRegistryProxyURL, when set, is the HTTP proxy every base image
	// pull goes through, in place of the proxy the environment names. It is
	// meant for a proxy that refuses internal addresses. The scheme is http:
	// TLS to the proxy, when wanted, is the registry-proxy client hop's.
	BaseImageRegistryProxyURL *url.URL `env:"BASE_IMAGE_REGISTRY_PROXY_URL"`

	StorageConfig storage.Config
	NetworkConfig network.Config
}

// firecrackerLogLevels are the values Firecracker's --level accepts, in the
// spelling it prints; FIRECRACKER_LOG_LEVEL matches them case-insensitively.
var firecrackerLogLevels = []string{"Off", "Error", "Warning", "Info", "Debug", "Trace"}

// normalizeFirecrackerLogLevel returns the canonical spelling of a level, or
// ok false for a value Firecracker would refuse: the value is spliced into
// every sandbox's start script, so a bad one would fail every start on the
// node, and anything but a bare level word must not reach the shell.
func normalizeFirecrackerLogLevel(v string) (level string, ok bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return "", true
	}
	for _, l := range firecrackerLogLevels {
		if strings.EqualFold(v, l) {
			return l, true
		}
	}
	// Firecracker's parser takes "warn" as well as "warning".
	if strings.EqualFold(v, "warn") {
		return "Warning", true
	}

	return "", false
}

// applyFirecrackerLogLevel keeps a valid FIRECRACKER_LOG_LEVEL and drops an
// invalid one with a warning.
func applyFirecrackerLogLevel(c *BuilderConfig) {
	level, ok := normalizeFirecrackerLogLevel(c.FirecrackerLogLevel)
	if !ok {
		fmt.Fprintf(os.Stderr, "FIRECRACKER_LOG_LEVEL %q is not a Firecracker log level (%s); ignoring it\n", c.FirecrackerLogLevel, strings.Join(firecrackerLogLevels, ", "))
	}
	c.FirecrackerLogLevel = level
}

func validateBaseImageRegistryProxy(c *BuilderConfig) error {
	u := c.BaseImageRegistryProxyURL
	if u == nil {
		return nil
	}
	if u.Scheme != "http" || u.Host == "" {
		return fmt.Errorf("BASE_IMAGE_REGISTRY_PROXY_URL must be an http URL with a host, got %q", u.Redacted())
	}

	return nil
}

func makePathsAbsolute(c *BuilderConfig) error {
	for _, item := range []*string{
		&c.DefaultCacheDir,
		&c.FirecrackerVersionsDir,
		&c.HostBusyboxDir,
		&c.HostEnvdPath,
		&c.HostKernelsDir,
		&c.OrchestratorBaseDir,
		&c.StorageConfig.SandboxCacheDir,
		&c.SandboxDir,
		&c.SharedChunkCacheDir,
		&c.StorageConfig.TemplateCacheDir,
		&c.TemplatesDir,
	} {
		dir := *item

		if dir == "" {
			continue
		}

		if filepath.IsAbs(dir) {
			continue
		}

		dir, err := filepath.Abs(dir)
		if err != nil {
			return fmt.Errorf("failed to resolve %q to absolute path: %w", *item, err)
		}

		*item = dir
	}

	return nil
}

type Config struct {
	BuilderConfig

	ClickhouseConnectionString  string            `env:"CLICKHOUSE_CONNECTION_STRING"`
	ClickhouseConnectionStrings []string          `env:"CLICKHOUSE_CONNECTION_STRINGS" envSeparator:";"`
	DisableStartupReclaim       bool              `env:"DISABLE_STARTUP_RECLAIM"`
	ForceStop                   bool              `env:"FORCE_STOP"`
	GRPCPort                    uint16            `env:"GRPC_PORT"                     envDefault:"5008"`
	InstanceGroupName           string            `env:"INSTANCE_GROUP_NAME"`
	LocalUploadBaseURL          string            `env:"LOCAL_UPLOAD_BASE_URL"`
	NodeIP                      string            `env:"NODE_IP"                       envDefault:"localhost"`
	NodeLabels                  []string          `env:"NODE_LABELS"                   envSeparator:","`
	OrchestratorLockPath        string            `env:"ORCHESTRATOR_LOCK_PATH"        envDefault:"/orchestrator.lock"`
	NFSProxyLogging             bool              `env:"NFS_PROXY_LOGGING"             envDefault:"false"`
	NFSProxyTracing             bool              `env:"NFS_PROXY_TRACING"             envDefault:"false"`
	NFSProxyMetrics             bool              `env:"NFS_PROXY_METRICS"             envDefault:"true"`
	NFSProxyRecordHandleCalls   bool              `env:"NFS_PROXY_RECORD_HANDLE_CALLS" envDefault:"false"`
	NFSProxyRecordStatCalls     bool              `env:"NFS_PROXY_RECORD_STAT_CALLS"   envDefault:"false"`
	NFSProxyLogLevel            nfs.LogLevel      `env:"NFS_PROXY_LOG_LEVEL"           envDefault:"info"`
	NFSProxyHandleCacheLimit    int               `env:"NFS_PROXY_HANDLE_CACHE_LIMIT"  envDefault:"16384"`
	NFSProxyDirVerifierLimit    int               `env:"NFS_PROXY_DIR_VERIFIER_LIMIT"  envDefault:"256"`
	ProxyPort                   uint16            `env:"PROXY_PORT"                    envDefault:"5007"`
	RedisClusterURL             string            `env:"REDIS_CLUSTER_URL"`
	RedisTLSCABase64            string            `env:"REDIS_TLS_CA_BASE64"`
	RedisTLSEnabled             bool              `env:"REDIS_TLS_ENABLED"`
	RedisPassword               string            `env:"REDIS_PASSWORD"`
	RedisURL                    string            `env:"REDIS_URL"`
	RedisPoolSize               int               `env:"REDIS_POOL_SIZE"               envDefault:"5"`
	RedisMinIdleConns           int               `env:"REDIS_MIN_IDLE_CONNS"          envDefault:"2"`
	NBDPoolSize                 int               `env:"NBD_POOL_SIZE"                 envDefault:"64"`
	Services                    []string          `env:"ORCHESTRATOR_SERVICES"         envDefault:"orchestrator"`
	PersistentVolumeMounts      map[string]string `env:"PERSISTENT_VOLUME_MOUNTS"`
	// VolumeReadDirConcurrency is how the parallelism of a volume directory
	// listing's per-entry stat calls scales with the number of entries: the
	// stats are serial below Threshold, then run on Base workers plus one
	// more per Step additional entries, capped at Max. Every stat is a round
	// trip on the volume's storage, so this bounds the listing's cost there.
	VolumeReadDirConcurrency ReadDirConcurrencyConfig

	// TLS is the mutual TLS settings of the shared port and the peer hop.
	TLS TLSConfig
}

// ReadDirConcurrencyConfig holds the VOLUME_READ_DIR_CONCURRENCY_* settings
// that scale volume directory listings with the entry count; see the
// VolumeReadDirConcurrency field of Config.
type ReadDirConcurrencyConfig struct {
	Threshold int `env:"VOLUME_READ_DIR_CONCURRENCY_THRESHOLD" envDefault:"1000"`
	Base      int `env:"VOLUME_READ_DIR_CONCURRENCY_BASE"       envDefault:"8"`
	Step      int `env:"VOLUME_READ_DIR_CONCURRENCY_STEP"       envDefault:"5000"`
	Max       int `env:"VOLUME_READ_DIR_CONCURRENCY_MAX"        envDefault:"16"`
}

// Validate reports scaling settings a listing could not run with.
func (c ReadDirConcurrencyConfig) Validate() error {
	if c.Threshold < 0 {
		return fmt.Errorf("VOLUME_READ_DIR_CONCURRENCY_THRESHOLD must be at least 0, got %d", c.Threshold)
	}
	if c.Base < 1 {
		return fmt.Errorf("VOLUME_READ_DIR_CONCURRENCY_BASE must be at least 1, got %d", c.Base)
	}
	if c.Step < 1 {
		return fmt.Errorf("VOLUME_READ_DIR_CONCURRENCY_STEP must be at least 1, got %d", c.Step)
	}
	if c.Max < c.Base {
		return fmt.Errorf("VOLUME_READ_DIR_CONCURRENCY_MAX must be at least VOLUME_READ_DIR_CONCURRENCY_BASE, got %d < %d", c.Max, c.Base)
	}

	return nil
}

// AdditionalClickhouseEndpoints returns the non-blank entries from
// CLICKHOUSE_CONNECTION_STRINGS that are *in addition to* the singular
// CLICKHOUSE_CONNECTION_STRING. Order is preserved; first occurrence wins on
// dedup. Returns nil endpoints if nothing remains.
func (c Config) AdditionalClickhouseEndpoints() (endpoints, droppedDuplicates []string) {
	singular := strings.TrimSpace(c.ClickhouseConnectionString)
	seen := make(map[string]struct{}, len(c.ClickhouseConnectionStrings))
	if singular != "" {
		seen[singular] = struct{}{}
	}

	for _, raw := range c.ClickhouseConnectionStrings {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			droppedDuplicates = append(droppedDuplicates, s)

			continue
		}
		seen[s] = struct{}{}
		endpoints = append(endpoints, s)
	}

	return endpoints, droppedDuplicates
}

func (c Config) NodeAddress() *string {
	if c.NodeIP == "localhost" {
		return nil
	}

	addr := net.JoinHostPort(c.NodeIP, strconv.FormatUint(uint64(c.GRPCPort), 10))

	return &addr
}

func Parse() (Config, error) {
	config, err := env.ParseAsWithOptions[Config](env.Options{
		FuncMap: map[reflect.Type]env.ParserFunc{
			reflect.TypeFor[nfs.LogLevel](): func(s string) (any, error) {
				s = strings.ToLower(s)

				return nfs.Log.ParseLevel(s)
			},
		},
	})
	if err != nil {
		return config, err
	}

	bc := config.BuilderConfig
	if err = makePathsAbsolute(&bc); err != nil {
		return config, err
	}
	applyFirecrackerLogLevel(&bc)
	if err = validateBaseImageRegistryProxy(&bc); err != nil {
		return config, err
	}

	config.BuilderConfig = bc

	if err = config.BuilderConfig.NetworkConfig.Validate(); err != nil {
		return config, err
	}

	if err := config.VolumeReadDirConcurrency.Validate(); err != nil {
		return config, err
	}

	if config.PersistentVolumeMounts != nil {
		for name, path := range config.PersistentVolumeMounts {
			path = filepath.Clean(path)
			path, err = filepath.Abs(path)
			if err != nil {
				return config, fmt.Errorf("failed to make persistent volume mount %q an absolute path: %w", name, err)
			}

			if _, err := os.Stat(path); err != nil {
				return config, fmt.Errorf("failed to access persistent volume mount %q (%q): %w", name, path, err)
			}

			config.PersistentVolumeMounts[name] = path // store the cleaned path
		}
	}

	return config, nil
}

func ParseBuilder() (BuilderConfig, error) {
	model, err := env.ParseAs[BuilderConfig]()
	if err != nil {
		return BuilderConfig{}, err
	}

	if err = makePathsAbsolute(&model); err != nil {
		return BuilderConfig{}, err
	}
	applyFirecrackerLogLevel(&model)
	if err = validateBaseImageRegistryProxy(&model); err != nil {
		return BuilderConfig{}, err
	}

	if err = model.NetworkConfig.Validate(); err != nil {
		return BuilderConfig{}, err
	}

	return model, nil
}
