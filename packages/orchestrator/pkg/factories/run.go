//go:build linux

package factories

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/gofrs/flock"
	"github.com/google/uuid"
	"github.com/soheilhy/cmux"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	clickhouse "github.com/e2b-dev/infra/packages/clickhouse/pkg"
	clickhouseevents "github.com/e2b-dev/infra/packages/clickhouse/pkg/events"
	clickhousehoststats "github.com/e2b-dev/infra/packages/clickhouse/pkg/hoststats"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/chrooted"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/gcpercent"
	e2bhealthcheck "github.com/e2b-dev/infra/packages/orchestrator/pkg/healthcheck"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/hyperloopserver"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/localupload"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/nfsproxy"
	nfscfg "github.com/e2b-dev/infra/packages/orchestrator/pkg/nfsproxy/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/portmap"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/proxy"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/routing"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/cgroup"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	networkv2 "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network/v2"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/server"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service/machineinfo"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/startupreclaim"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/oci"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/constants"
	tmplserver "github.com/e2b-dev/infra/packages/orchestrator/pkg/template/server"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/volumes"
	"github.com/e2b-dev/infra/packages/shared/pkg/env"
	event "github.com/e2b-dev/infra/packages/shared/pkg/events"
	sharedFactories "github.com/e2b-dev/infra/packages/shared/pkg/factories"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/limit"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	sandboxcatalog "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-catalog"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/cacheindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Deps holds shared infrastructure created during orchestrator init.
// Passed to factory callbacks so editions can build components using shared deps.
type Deps struct {
	Config              cfg.Config
	Tel                 *telemetry.Client
	MeterProvider       metric.MeterProvider
	Logger              logger.Logger
	Sandboxes           *sandbox.Map
	FeatureFlags        *featureflags.Client
	MTLS                *mtls.Process // for an edition's own client hops
	ClickhouseEndpoints []ClickhouseEndpoint
	// NodeID and ServiceInstanceID name this node and process as ServiceInfo
	// reports them.
	NodeID            string
	ServiceInstanceID string
}

type ClickhouseEndpoint struct {
	Conn driver.Conn

	// Label is the credential-stripped host:port, empty for the primary.
	// Never the DSN: it carries the password.
	Label string

	// Primary is the endpoint from the singular connection string.
	// Its writes are ungated and a writer that fails to build on it is fatal.
	Primary bool
}

// BatcherName suffixes base with the endpoint so per-endpoint queue metrics
// stay distinct. The primary keeps the bare name existing dashboards use.
func (e ClickhouseEndpoint) BatcherName(base string) string {
	if e.Label == "" {
		return base
	}

	return base + ":" + e.Label
}

// newClickhouseEventsDelivery builds the sandbox events writer for one endpoint.
// Returns nil when a best-effort endpoint cannot take one.
func newClickhouseEventsDelivery(ctx context.Context, endpoint ClickhouseEndpoint, featureFlags *featureflags.Client) event.Delivery[event.SandboxEvent] {
	delivery, err := clickhouseevents.NewDefaultClickhouseSandboxEventsDelivery(
		ctx,
		endpoint.Conn,
		featureFlags,
		endpoint.BatcherName(clickhouseevents.DefaultBatcherName),
	)
	if err != nil {
		if endpoint.Primary {
			logger.L().Fatal(ctx, "failed to create clickhouse events delivery", zap.Error(err))
		}

		logger.L().Error(ctx, "failed to create clickhouse events delivery, skipping endpoint",
			zap.String("endpoint", endpoint.Label),
			zap.Error(err),
		)

		return nil
	}

	if endpoint.Primary {
		return delivery
	}

	return clickhouseevents.NewGatedDelivery(delivery, featureFlags)
}

// newClickhouseHostStatsDelivery builds the host stats writer for one endpoint.
// Returns nil when a best-effort endpoint cannot take one.
func newClickhouseHostStatsDelivery(ctx context.Context, endpoint ClickhouseEndpoint, featureFlags *featureflags.Client) clickhousehoststats.Delivery {
	delivery, err := clickhousehoststats.NewDefaultClickhouseHostStatsDelivery(
		ctx,
		endpoint.Conn,
		featureFlags,
		endpoint.BatcherName(clickhousehoststats.DefaultBatcherName),
	)
	if err != nil {
		if endpoint.Primary {
			logger.L().Fatal(ctx, "failed to create clickhouse host stats delivery", zap.Error(err))
		}

		logger.L().Error(ctx, "failed to create clickhouse host stats delivery, skipping endpoint",
			zap.String("endpoint", endpoint.Label),
			zap.Error(err),
		)

		return nil
	}

	if endpoint.Primary {
		return delivery
	}

	return clickhousehoststats.NewGatedDelivery(delivery, featureFlags)
}

// openClickhouseEndpoints connects to every configured endpoint, returning them
// with the closers that release them. One driver per endpoint rather than per
// writer keeps connection pools, batcher queues, and OTel metrics isolated so a
// slow/failing endpoint cannot stall the others.
func openClickhouseEndpoints(ctx context.Context, config cfg.Config) ([]ClickhouseEndpoint, []closer) {
	var (
		endpoints []ClickhouseEndpoint
		closers   []closer
	)

	// Legacy singular ClickHouse delivery path. Fatal on init error and keeps
	// the unsuffixed default batcher names to preserve pre-multi-endpoint
	// behavior and existing dashboards/alerts.
	if config.ClickhouseConnectionString != "" {
		conn, err := clickhouse.NewDriver(config.ClickhouseConnectionString)
		if err != nil {
			logger.L().Fatal(ctx, "failed to create clickhouse driver", zap.Error(err))
		}

		endpoints = append(endpoints, ClickhouseEndpoint{Conn: conn, Primary: true})
		closers = append(closers, closer{"clickhouse connection", func(context.Context) error {
			return conn.Close()
		}})
	}

	additionalEndpoints, droppedDuplicates := config.AdditionalClickhouseEndpoints()
	for _, dsn := range droppedDuplicates {
		endpoint, err := clickhouse.EndpointFromDSN(dsn)
		if err != nil {
			logger.L().Info(ctx, "dropped duplicate unparseable ClickHouse endpoint", zap.Error(err))

			continue
		}
		logger.L().Info(ctx, "dropped duplicate ClickHouse endpoint", zap.String("endpoint", endpoint))
	}

	if len(additionalEndpoints) > 0 {
		logger.L().Info(ctx, "resolved additional ClickHouse delivery endpoints",
			zap.Int("count", len(additionalEndpoints)),
		)
	}

	// Additional ClickHouse delivery endpoints are best-effort.
	for _, dsn := range additionalEndpoints {
		label, err := clickhouse.EndpointFromDSN(dsn)
		if err != nil {
			logger.L().Error(ctx, "failed to parse clickhouse DSN, skipping endpoint", zap.Error(err))

			continue
		}

		conn, err := clickhouse.NewDriver(dsn)
		if err != nil {
			logger.L().Error(ctx, "failed to create clickhouse driver, skipping endpoint",
				zap.String("endpoint", label),
				zap.Error(err),
			)

			continue
		}

		endpoints = append(endpoints, ClickhouseEndpoint{Conn: conn, Label: label})
		closers = append(closers, closer{"clickhouse connection " + label, func(context.Context) error {
			return conn.Close()
		}})
	}

	return endpoints, closers
}

// EgressSetup is returned by EgressFactory with the proxy implementation
// and optional lifecycle hooks.
type EgressSetup struct {
	// Proxy is the network egress proxy for slot creation/deletion.
	Proxy network.EgressProxy
	// NetworkAssignHook runs right after the sandbox's network is assigned
	// and strictly before its guest can run (or resume running). Its error
	// fails the start; see sandbox.NetworkAssignHook.
	NetworkAssignHook sandbox.NetworkAssignHook
	// Ready reports whether the edition can serve new sandboxes (optional).
	// The node reports NotReady from startup until Ready first answers true,
	// and Healthy from then on. It is polled every second, so it reads
	// memory only.
	Ready func() bool

	// StartupReclaim removes network state the edition's previous process
	// left (optional). It runs only where the sandbox runtime's startup
	// reclaim runs, right after it, while no other orchestrator process runs
	// on the host and before the network pool exists. It is best-effort like
	// that reclaim: an error is logged, and what it left is for the edition's
	// later use of that state to refuse or clear.
	StartupReclaim func(ctx context.Context) error

	// Start is called as a managed service (optional): it blocks for as long
	// as the service runs. It starts once the sandbox runtime's startup
	// reclaim ran and the network pool exists, so what it brings up is not
	// reclaimed and no sandbox has started yet. If nil, no service is
	// started for the egress proxy.
	Start func(ctx context.Context) error

	// Close is called during shutdown in reverse order (optional).
	Close func(ctx context.Context) error
}

// EgressFactory builds an edition-specific egress proxy.
// It receives fully initialized shared deps and a context.
type EgressFactory func(ctx context.Context, deps *Deps) (*EgressSetup, error)

// DataPlaneFactory builds an edition's data plane once at startup. It
// receives the fully initialized shared deps and the NBD device pool the
// in-process disk uses, so a plane that falls back to NBD can share it. A
// plane with node-wide state implements io.Closer: it is closed at shutdown
// before the device pool, and after the sandboxes only on a complete
// graceful drain. On a forced stop, or when the drain runs out of time,
// sandboxes are still live when it closes, and their per-sandbox Close
// calls come later: the node-wide Close must leave them able to run.
type DataPlaneFactory func(ctx context.Context, deps *Deps, pool *nbd.DevicePool) (sandbox.DataPlane, error)

// Options configures the orchestrator with edition-specific behavior.
type Options struct {
	Version       string
	CommitSHA     string
	EgressFactory EgressFactory
	// GuestProfiles are the guest profiles beside the default one; a build
	// whose guest OS none of them claims is refused.
	GuestProfiles []guest.Profile
	BaseSources   map[string]buildcontext.BaseSourceFactory
	// DataPlane builds the data plane that serves every sandbox's root disk
	// and, on resume, its memory (a fresh start serves memory from the
	// memfile without a handler). It runs once at startup, after the shared
	// deps and the NBD device pool exist, so an edition's plane can hold
	// either; an error fails the start. nil keeps the in-process
	// userfaultfd handler and NBD.
	DataPlane DataPlaneFactory
	// Runtime receives the sandbox runtime once it exists and before the
	// orchestrator serves (optional), and returns what shutdown closes
	// after the orchestrator's gRPC listeners stopped taking requests and
	// before Server.Close and the pools, nil for nothing. An error fails
	// the start.
	Runtime func(ctx context.Context, rt Runtime) (func(context.Context) error, error)
}

// Runtime is the sandbox runtime an edition's own services act on.
type Runtime struct {
	Server  *server.Server
	Factory *sandbox.Factory
	Info    *service.ServiceInfo
	// Routes publishes the sandbox routing records, nil without Redis.
	Routes *routing.Publisher
}

type closer struct {
	name  string
	close func(ctx context.Context) error
}

// networkPoolCloser offers an early deadline only when startup reclaims
// leftover slots. The pool checks its limits and queue lengths at close.
func networkPoolCloser(pool network.PoolInterface, reclaimsAtStart bool) closer {
	return closer{"network pool", func(ctx context.Context) error {
		// FORCE_STOP cancels the shared shutdown context before invoking closers.
		// The pool must still publish closed and stop its Populate service before
		// run joins that service; direct pool callers retain their cancel contract.
		closeCtx := context.WithoutCancel(ctx)
		if deadline, ok := ctx.Deadline(); ok && reclaimsAtStart {
			// The last third of the shared budget stays with the later closers.
			closeCtx = network.WithRaisedPoolDeadline(closeCtx, deadline.Add(-closersDeadline/3))
		}

		return pool.Close(closeCtx)
	}}
}

type serviceDoneError struct {
	name string
}

func (e serviceDoneError) Error() string {
	return fmt.Sprintf("service %s finished", e.name)
}

// runService runs one service to its end. A service that returns an error is
// recorded in failed, and every end is reported on serviceError, where only
// the first one before the shutdown signal is read; to the group every end
// is serviceDoneError.
func runService(ctx context.Context, l logger.Logger, name string, f func() error, failed *atomic.Bool, serviceError chan<- error) error {
	l.Info(ctx, "starting service")

	err := f()
	if err != nil {
		l.Error(ctx, "service returned an error", zap.Error(err))
		failed.Store(true)
	}

	reportServiceError(serviceError, err)

	return serviceDoneError{name: name}
}

// shutdownFailed reports whether the service group ended in a failure: every
// service returns serviceDoneError when it stops.
func shutdownFailed(err error) bool {
	var sde serviceDoneError

	return err != nil && !errors.As(err, &sde)
}

// syncFailed reports whether a logger's Sync failed. Sync returns EINVAL when
// the output is a pipe, as a container's stdout is.
func syncFailed(err error) bool {
	return err != nil && !errors.Is(err, syscall.EINVAL)
}

func newServiceErrorChannel() chan error {
	return make(chan error, 1)
}

func reportServiceError(serviceError chan<- error, err error) {
	select {
	case serviceError <- err:
	default:
	}
}

// Run starts the orchestrator, blocking until shutdown.
// Returns true on clean shutdown.
func Run(opts Options) bool {
	config, err := cfg.Parse()
	if err != nil {
		log.Fatalf("failed to parse config: %v", err)
	}

	if err = ensureDirs(config); err != nil {
		log.Fatalf("failed to create dirs: %v", err)
	}

	if opts.EgressFactory == nil {
		log.Fatalf("EgressFactory must be set in Options")
	}

	guests, err := guest.NewRegistry(opts.GuestProfiles...)
	if err != nil {
		log.Fatalf("failed to register guest profiles: %v", err)
	}
	if err = guest.Install(guests); err != nil {
		log.Fatalf("failed to install guest profiles: %v", err)
	}

	success := run(config, opts)

	log.Println("Stopping orchestrator, success:", success)

	if !success {
		os.Exit(1)
	}

	return success
}

func ensureDirs(c cfg.Config) error {
	for _, dir := range []string{
		c.DefaultCacheDir,
		c.OrchestratorBaseDir,
		c.StorageConfig.SandboxCacheDir,
		c.SandboxDir,
		c.SharedChunkCacheDir,
		c.StorageConfig.TemplateCacheDir,
		c.TemplatesDir,
	} {
		if dir == "" {
			continue
		}

		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("failed to make %q: %w", dir, err)
		}
	}

	return nil
}

// startupReclaimKeepPaths lists what the startup cache sweep must never remove.
// DefaultCacheDir is among them because the template cache has already emptied
// and reopened it by the time reclaim runs. Local template and build-cache
// storage hold the only copies of their artifacts and may sit at a cache path,
// as TEMPLATE_STORAGE_URL=file:///orchestrator/template does.
func startupReclaimKeepPaths(c cfg.Config, templateStorage storage.Spec) ([]string, error) {
	storages := []storage.Spec{templateStorage}
	// Nodes that never build leave the build-cache bucket unset, so its
	// resolution fails; only a local build cache can hold a path here.
	buildCacheStorage, err := cfg.BuildCacheStorage()
	switch {
	case err == nil:
		storages = append(storages, buildCacheStorage)
	case cfg.BuildCacheStorageIsLocal():
		return nil, fmt.Errorf("resolve local build cache storage: %w", err)
	}

	keep := []string{
		c.OrchestratorBaseDir,
		c.OrchestratorLockPath,
		c.DefaultCacheDir,
		c.SharedChunkCacheDir,
		c.SandboxDir,
		c.FirecrackerVersionsDir,
		c.HostKernelsDir,
		c.HostBusyboxDir,
		c.HostEnvdPath,
	}

	for _, spec := range storages {
		if spec.Provider == storage.LocalStorageProvider {
			keep = append(keep, spec.BasePath)
		}
	}

	return slices.AppendSeq(keep, maps.Values(c.PersistentVolumeMounts)), nil
}

func acquireOrchestratorLock(path string) (*flock.Flock, error) {
	fileLock := flock.New(path, flock.SetPermissions(0o644))
	locked, err := fileLock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("lock file: %w", err)
	}
	if !locked {
		// flock(2) is released by the kernel on crash, so reaching here means a
		// live process holds the lock. Surface the PID it recorded, if any.
		if pid, perr := readLockHolderPID(path); perr == nil && pid > 0 {
			return nil, fmt.Errorf("another instance is running with pid %d", pid)
		}

		return nil, errors.New("another instance is running")
	}

	// Record our PID so a future conflicting instance can report it. We hold the
	// exclusive advisory lock, but its pathname may have been replaced while
	// TryLock was opening it. Bind the metadata writer to the held inode.
	lockedInfo, err := fileLock.Stat()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("stat held lock file: %w", err), fileLock.Unlock())
	}
	if err := writeLockHolderPID(path, lockedInfo); err != nil {
		return nil, errors.Join(fmt.Errorf("write lock holder pid: %w", err), fileLock.Unlock())
	}

	return fileLock, nil
}

func writeLockHolderPID(path string, lockedInfo os.FileInfo) error {
	// Do not truncate through the pathname before confirming this descriptor
	// refers to the inode that we actually locked.
	f, err := os.OpenFile(path, os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open lock file: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat lock metadata file: %w", err)
	}
	if !os.SameFile(lockedInfo, info) {
		return errors.New("lock file path changed during acquisition")
	}
	if err := f.Truncate(0); err != nil {
		return fmt.Errorf("truncate lock file: %w", err)
	}

	if _, err := fmt.Fprintf(f, "%d\n", os.Getpid()); err != nil {
		return fmt.Errorf("write pid: %w", err)
	}

	return nil
}

func readLockHolderPID(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read lock file: %w", err)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return 0, fmt.Errorf("parse pid: %w", err)
	}

	return pid, nil
}

func run(config cfg.Config, opts Options) (success bool) {
	success = true

	version := opts.Version
	commitSHA := opts.CommitSHA

	services := cfg.GetServices(config)

	usesSandboxRuntime := services.UsesSandboxRuntime()

	// Enforce a single host-level sandbox runtime instance.
	// Skip this check in development mode.
	if !env.IsDevelopment() && usesSandboxRuntime {
		f, err := acquireOrchestratorLock(config.OrchestratorLockPath)
		if err != nil {
			log.Fatalf("Failed to acquire orchestrator lock %s: %v", config.OrchestratorLockPath, err)
		}
		defer func() {
			if err := releaseOrchestratorLock(config.OrchestratorLockPath, f.Close); err != nil {
				log.Printf("Failed to release lock file %s: %v", config.OrchestratorLockPath, err)
			}
		}()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sig, sigCancel := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM, syscall.SIGUSR1)
	defer sigCancel()

	nodeID := env.GetNodeID()
	serviceName := cfg.GetServiceName(services)
	serviceInstanceID := uuid.NewString()

	// Detect CPU platform for orchestrator pool matching
	machineInfo, err := machineinfo.Detect()
	if err != nil {
		log.Printf("failed to detect machine info: %v", err)

		return false
	}

	// Never closed: a service can outlive the bounded wait and still report.
	serviceError := newServiceErrorChannel()
	// A service failure is recorded whenever it happens: the channel reports
	// only the first service to end, and only before the shutdown signal.
	var servicesFailed atomic.Bool

	var g errgroup.Group
	// defer waiting on the group so that this runs even when
	// there's a panic.
	waited := false
	defer func(g *errgroup.Group) {
		// The bounded wait at the end of run already joined the services;
		// joining again would block on the ones the deadline cut.
		if waited {
			return
		}
		if err := g.Wait(); shutdownFailed(err) || servicesFailed.Load() {
			log.Printf("error while shutting down: %v", err)
			success = false
		}
	}(&g)

	// Setup telemetry
	tel, err := telemetry.NewWithOptions(
		ctx,
		nodeID,
		serviceName,
		commitSHA,
		version,
		serviceInstanceID,
		telemetry.WithResourceAttributes(attribute.Key("host.labels").StringSlice(config.NodeLabels)),
		telemetry.WithDeltaTemporality(),
	)
	if err != nil {
		logger.L().Fatal(ctx, "failed to init telemetry", zap.Error(err))
	}
	e2bgrpc.StartChannelzSampler(ctx)
	defer func() {
		err := tel.Shutdown(ctx)
		if err != nil {
			log.Printf("error while shutting down telemetry: %v", err)
			success = false
		}
	}()

	if err := tel.StartRuntimeInstrumentation(); err != nil {
		log.Printf("failed to start runtime instrumentation: %v", err)
	}

	globalLogger := utils.Must(logger.NewLogger(logger.LoggerConfig{
		ServiceName:   serviceName,
		IsInternal:    true,
		IsDebug:       env.IsDebug(),
		Cores:         []zapcore.Core{logger.GetOTELCore(tel.LogsProvider, serviceName)},
		EnableConsole: true,
	}))
	defer func(l logger.Logger) {
		err := l.Sync()
		if syncFailed(err) {
			log.Printf("error while shutting down logger: %v", err)
			success = false
		}
	}(globalLogger)
	logger.ReplaceGlobals(ctx, globalLogger)

	sbxLoggerInternal := sbxlogger.NewLogger(
		ctx,
		tel.LogsProvider,
		sbxlogger.SandboxLoggerConfig{
			ServiceName:      serviceName,
			IsInternal:       true,
			CollectorAddress: env.LogsCollectorAddress(),
		},
	)
	defer func(l logger.Logger) {
		err := l.Sync()
		if syncFailed(err) {
			log.Printf("error while shutting down sandbox logger: %v", err)
			success = false
		}
	}(sbxLoggerInternal)
	sbxlogger.SetSandboxLoggerInternal(sbxLoggerInternal)

	globalLogger.Info(ctx, "Starting orchestrator",
		zap.String("version", version),
		zap.String("commit", commitSHA),
		zap.Strings("labels", config.NodeLabels),
		zap.String("host_kernel", telemetry.HostKernelVersion()),
		logger.WithServiceInstanceID(serviceInstanceID),
	)

	serviceInfo := service.NewInfoContainer(ctx, nodeID, version, commitSHA, serviceInstanceID, machineInfo, config)

	startService := func(name string, f func() error) {
		g.Go(func() error {
			return runService(ctx, globalLogger.With(zap.String("service", name)), name, f, &servicesFailed, serviceError)
		})
	}

	var closers, logDependencies []closer

	pprofServer := telemetry.NewPprofServer()
	go func() {
		logger.L().Info(ctx, "pprof server starting", zap.Int("port", telemetry.PprofPort()))

		if err := pprofServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.L().Error(ctx, "pprof server encountered error", zap.Error(err))
		}
	}()
	// Keep diagnostics available through log draining.
	logDependencies = append(logDependencies, closer{"pprof server", func(ctx context.Context) error {
		return closePprofServer(ctx, pprofServer)
	}})

	// The sandbox map is shared between the server and the proxy
	// to propagate information about sandbox routing.
	sandboxes := sandbox.NewSandboxesMap()

	// feature flags
	featureFlags, err := featureflags.NewClient(config.DeploymentEnvironment, serviceName, version)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create feature flags client", zap.Error(err))
	}
	// Queued writes still resolve their collector through feature flags.
	logDependencies = append(logDependencies, closer{"feature flags", featureFlags.Close})

	featureFlags.RegisterContextProvider(orchestratorContextProvider(nodeID, commitSHA))
	featureFlags.RegisterContextProvider(instanceGroupContextProvider(config.InstanceGroupName))

	tlsProcess, err := mtls.NewProcess(ctx, tel.MeterProvider, featureFlags.StringReader(), globalLogger)
	if err != nil {
		logger.L().Fatal(ctx, "failed to set up mutual TLS", zap.Error(err))
	}
	sharedPortTLS, err := newPortTLS(tlsProcess, config.TLS)
	if err != nil {
		logger.L().Fatal(ctx, "invalid mutual TLS configuration for the shared port", zap.Error(err))
	}
	peersHop, err := tlsProcess.Hop("peers", peersHopFlag, config.TLS.Peers)
	if err != nil {
		logger.L().Fatal(ctx, "invalid mutual TLS configuration for the peer hop", zap.Error(err))
	}
	peersCreds := mtls.NewClientCredentials(peersHop)
	registryProxyHop, err := tlsProcess.Hop("registry-proxy", "", config.TLS.RegistryProxy)
	if err != nil {
		logger.L().Fatal(ctx, "invalid mutual TLS configuration for the registry proxy hop", zap.Error(err))
	}

	// Early-bind the shared service port and start the HTTP /health endpoint
	// BEFORE the long sandbox-runtime init below (startup reclaim can take tens
	// of minutes on a host with many leaked ns-* in /run/netns). The node is
	// held NotReady until the gRPC server is serving and the edition egress (if
	// any) is ready, so /health answers 503 the whole time: the port is open
	// (Nomad sees "starting", not a connection-refused "failed") but the edge
	// routes no new work here until the hold flips it Healthy.
	//
	// cmux matchers must be created before Serve() (Match mutates state Serve
	// reads). The gRPC listener is matched here but only Served later, after all
	// RegisterService calls complete — gRPC forbids RegisterService after Serve,
	// so early gRPC connections buffer in the matcher until then.
	var grpcServing atomic.Bool
	var egressReadyFn atomic.Pointer[func() bool]
	serviceInfo.HoldUntilReady(ctx, func() bool {
		if !grpcServing.Load() {
			return false
		}
		if f := egressReadyFn.Load(); f != nil {
			return (*f)()
		}

		return true
	})

	cmuxServer, err := NewCMUXServer(ctx, config.GRPCPort, tel.MeterProvider, sharedPortTLS.wrap)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create cmux server", zap.Error(err))
	}
	// Create all matchers BEFORE Serve() to avoid a data race: cmux.Match()
	// mutates internal state that Serve() reads.
	httpListener := cmuxServer.Match(cmux.HTTP1Fast())
	grpcListener := cmuxServer.Match(cmux.Any()) // the rest are GRPC requests

	startService("cmux server", func() error {
		logger.L().Info(ctx, "Starting network server", zap.Uint16("port", config.GRPCPort))
		err := cmuxServer.Serve()
		if err != nil && strings.Contains(err.Error(), "use of closed network connection") {
			return nil
		}

		return err
	})
	closers = append(closers, closer{"cmux server", func(context.Context) error {
		logger.L().Info(ctx, "Shutting down cmux server")
		cmuxServer.Close()

		return nil
	}})

	healthcheck, err := e2bhealthcheck.NewHealthcheck(serviceInfo)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create healthcheck", zap.Error(err))
	}

	// The /upload handler (local build storage) is created later during template
	// manager setup. Serve a stable indirection now so the mux is immutable once
	// Serve starts; it 503s until the real handler is stored.
	var uploadHandlerPtr atomic.Pointer[localupload.Handler]
	uploadIndirection := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := uploadHandlerPtr.Load(); h != nil {
			h.ServeHTTP(w, r)

			return
		}

		http.Error(w, "upload handler not ready", http.StatusServiceUnavailable)
	})

	httpServer := NewHTTPServer()
	httpServer.Handler = sharedPortTLS.guard(newHTTPHandler(healthcheck.CreateHandler(), uploadIndirection))
	startService("http server", func() error {
		err := httpServer.Serve(httpListener)
		switch {
		case errors.Is(err, cmux.ErrServerClosed):
			return nil
		case errors.Is(err, http.ErrServerClosed):
			return nil
		default:
			return err
		}
	})
	closers = append(closers, closer{"http server", httpServer.Shutdown})

	// Not a service and no closer: pacing stays in force through the sandbox
	// drain and ends with the process.
	if usesSandboxRuntime {
		gcController, err := gcpercent.New(tel.MeterProvider, featureFlags)
		if err != nil {
			logger.L().Error(ctx, "failed to create GC percent controller", zap.Error(err))
		} else {
			go gcController.Run(context.WithoutCancel(ctx))
		}
	}

	// External sandbox logger routes through LaunchDarkly (LogsWriteConfigFlag),
	// falling back to the fixed collector address. Created here so it can use the
	// feature flags client.
	sbxLoggerExternal, drainSandboxLogs := sbxlogger.NewLoggerWithDrain(
		ctx,
		tel.LogsProvider,
		sbxlogger.SandboxLoggerConfig{
			ServiceName:      serviceName,
			IsInternal:       false,
			CollectorAddress: env.LogsCollectorAddress(),
			FeatureFlags:     featureFlags,
		},
	)
	sbxlogger.SetSandboxLoggerExternal(sbxLoggerExternal)

	// gcp concurrent upload limiter
	limiter, err := limit.New(ctx, featureFlags)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create limiter", zap.Error(err))
	}
	closers = append(closers, closer{"limiter", limiter.Close})
	stopFrameBudget := storage.WatchUploadFrameBudget(ctx, featureFlags)
	closers = append(closers, closer{"upload frame budget", func(context.Context) error {
		stopFrameBudget()

		return nil
	}})

	templateSpec, err := cfg.TemplateStorage()
	if err != nil {
		logger.L().Fatal(ctx, "failed to resolve template storage", zap.Error(err))
	}

	persistence, err := storage.NewProvider(ctx, templateSpec, storage.WithLimiter(limiter))
	if err != nil {
		logger.L().Fatal(ctx, "failed to create template storage provider", zap.Error(err))
	}

	blockMetrics, err := blockmetrics.NewMetrics(tel.MeterProvider)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create metrics provider", zap.Error(err))
	}

	// redis (initialized before template cache so the peer registry can be passed to NewCache)
	redisClient, err := sharedFactories.NewRedisClient(sig, sharedFactories.RedisConfig{
		RedisURL:         config.RedisURL,
		RedisClusterURL:  config.RedisClusterURL,
		RedisTLSCABase64: config.RedisTLSCABase64,
		RedisTLSEnabled:  config.RedisTLSEnabled,
		RedisPassword:    config.RedisPassword,
		PoolSize:         config.RedisPoolSize,
		MinIdleConns:     config.RedisMinIdleConns,
	})
	if err != nil && !errors.Is(err, sharedFactories.ErrRedisDisabled) {
		logger.L().Fatal(ctx, "Could not connect to Redis", zap.Error(err))
	} else if err == nil {
		closers = append(closers, closer{"redis client", func(context.Context) error {
			return sharedFactories.CloseCleanly(redisClient)
		}})
	}

	peerRegistry := peerclient.NopRegistry()
	peerResolver := peerclient.NopResolver()
	// checkpointPeers stays nil without a registry: no peer can find a
	// migration checkpoint this node holds, nor this node one a peer holds.
	var checkpointPeers peerclient.Resolver
	if nodeAddress := config.NodeAddress(); redisClient != nil && nodeAddress != nil {
		peerRegistry = peerclient.NewRedisRegistry(redisClient, *nodeAddress)
		peerResolver = peerclient.NewResolver(peerRegistry, *nodeAddress, peersCreds)
		checkpointPeers = peerResolver
	}

	templateCache, err := template.NewCache(config, featureFlags, persistence, blockMetrics, peerResolver)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create template cache", zap.Error(err))
	}
	templateCache.Start(ctx)
	closers = append(closers, closer{"template cache", func(context.Context) error {
		templateCache.Stop()

		return nil
	}})

	// Last-use index of the NFS chunk cache, read by the cache cleaner. Needs
	// Redis; without it the cleaner falls back to sampling the cache.
	if cacheRoot := config.BuilderConfig.SharedChunkCacheDir; redisClient != nil && cacheRoot != "" {
		cacheIndex := cacheindex.NewWriter(redisClient, cacheindex.WriterConfig{
			Root: cacheRoot,
			Enabled: func(ctx context.Context) bool {
				return featureFlags.BoolFlag(ctx, featureflags.NFSCacheIndexWritesFlag)
			},
		})
		cacheIndex.Start(ctx)
		templateCache.SetCacheIndex(cacheIndex)
		closers = append(closers, closer{"nfs cache index", cacheIndex.Close})
	}

	// clickhouse delivery endpoints
	clickhouseEndpoints, clickhouseClosers := openClickhouseEndpoints(ctx, config)
	closers = append(closers, clickhouseClosers...)

	sbxEventsDeliveryTargets := make([]event.Delivery[event.SandboxEvent], 0, len(clickhouseEndpoints))
	hostStatsTargets := make([]clickhousehoststats.Delivery, 0, len(clickhouseEndpoints))

	for _, endpoint := range clickhouseEndpoints {
		if delivery := newClickhouseEventsDelivery(ctx, endpoint, featureFlags); delivery != nil {
			sbxEventsDeliveryTargets = append(sbxEventsDeliveryTargets, delivery)
		}

		if delivery := newClickhouseHostStatsDelivery(ctx, endpoint, featureFlags); delivery != nil {
			hostStatsTargets = append(hostStatsTargets, delivery)
		}
	}

	hostStatsDelivery := clickhousehoststats.NewMultiDelivery(hostStatsTargets...)

	// cgroup manager for resource accounting
	cgroupManager, err := cgroup.NewManager()
	if err != nil {
		logger.L().Fatal(ctx, "failed to initialize cgroup manager", zap.Error(err))
	}

	if err := cgroupManager.Initialize(ctx); err != nil {
		logger.L().Fatal(ctx, "failed to initialize root cgroup", zap.Error(err))
	}

	logger.L().Info(ctx, "cgroup accounting enabled", zap.String("root", cgroup.RootCgroupPath))

	// Redis sandbox events delivery target
	if redisClient != nil {
		sbxEventsDeliveryRedis := event.NewRedisStreamsDelivery[event.SandboxEvent](redisClient, event.SandboxEventsStreamName)
		sbxEventsDeliveryTargets = append(sbxEventsDeliveryTargets, sbxEventsDeliveryRedis)
	}

	// Orchestrator-owned sandbox routing record (sandbox:routing:{id}).
	var routingPublisher *routing.Publisher
	if redisClient != nil {
		routingPublisher, err = routing.New(
			tel.MeterProvider,
			sandboxcatalog.NewRedisSandboxCatalog(redisClient),
			serviceInstanceID,
			config.NodeIP,
		)
		if err != nil {
			logger.L().Fatal(ctx, "failed to create sandbox routing publisher", zap.Error(err))
		}
		sandboxes.Subscribe(routingPublisher)
	} else {
		logger.L().Warn(ctx, "redis disabled; orchestrator sandbox routing records are not published")
	}

	// Wrapper closers run before per-driver closers (deliveries write through the drivers).
	eventsService := events.NewEventsService(sbxEventsDeliveryTargets)
	closers = append(closers, closer{"sandbox host stats deliveries (all)", hostStatsDelivery.Close})
	closers = append(closers, closer{"sandbox events deliveries (all)", eventsService.Close})

	// sandbox observer
	sandboxObserver, err := metrics.NewSandboxObserver(ctx, nodeID, serviceName, commitSHA, version, serviceInstanceID, sandboxes)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create sandbox observer", zap.Error(err))
	}
	closers = append(closers, closer{"sandbox observer", sandboxObserver.Close})

	// host metrics — samples CPU in the background so GetCPUMetrics is a
	// non-blocking cache read on the request path.
	hostMetrics := metrics.NewHostMetrics()
	startService("host metrics poller", func() error {
		return hostMetrics.Start()
	})
	closers = append(closers, closer{"host metrics poller", hostMetrics.Close})

	// host kernel counters (PSI, vmstat); observability only, so warn and run on
	if kernelCounters, err := metrics.NewKernelCounters(tel.MeterProvider); err != nil {
		logger.L().Warn(ctx, "failed to register host kernel counters", zap.Error(err))
	} else {
		closers = append(closers, closer{"host kernel counters", kernelCounters.Close})
	}

	// sandbox proxy
	sandboxProxy, err := proxy.NewSandboxProxy(tel.MeterProvider, config.ProxyPort, sandboxes, featureFlags)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create sandbox proxy", zap.Error(err))
	}
	startService("sandbox proxy", func() error {
		err := sandboxProxy.Start(ctx)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}

		return err
	})
	closers = append(closers, closer{"sandbox proxy", sandboxProxy.Close})

	// egress proxy — built by the edition-specific factory
	deps := &Deps{
		Config:              config,
		NodeID:              nodeID,
		ServiceInstanceID:   serviceInstanceID,
		Tel:                 tel,
		MeterProvider:       tel.MeterProvider,
		Logger:              globalLogger,
		Sandboxes:           sandboxes,
		FeatureFlags:        featureFlags,
		MTLS:                tlsProcess,
		ClickhouseEndpoints: clickhouseEndpoints,
	}

	egressSetup, err := opts.EgressFactory(ctx, deps)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create egress proxy", zap.Error(err))
	}
	if egressSetup == nil {
		logger.L().Fatal(ctx, "EgressFactory returned nil EgressSetup without error")
	}
	if egressSetup.Close != nil {
		closers = append(closers, closer{"egress proxy", egressSetup.Close})
	}
	// Feed the edition egress readiness into the hold started at early-bind, so
	// the node turns Healthy only once egress is ready too (and never before the
	// gRPC server serves).
	if egressSetup.Ready != nil {
		ready := egressSetup.Ready
		egressReadyFn.Store(&ready)
	}

	// Sandbox-runtime reclaim must run before NewStorageLocal below: reclaim
	// deletes leaked ns-* from /run/netns, and NewStorageLocal snapshots the
	// remaining namespaces as foreign at construction.
	// reclaimClean is true only when reclaim ran AND tore every slot down; a
	// partial failure leaves anchor namespaces that must keep their v2 set entries.
	reclaimClean := false
	reclaimRan := false
	if usesSandboxRuntime && !config.DisableStartupReclaim {
		reclaimRan = true
		cacheDirs := []string{config.StorageConfig.SandboxCacheDir, config.StorageConfig.TemplateCacheDir, config.TemplatesDir}
		keepPaths, err := startupReclaimKeepPaths(config, templateSpec)
		if err != nil {
			// Without every protected path the sweep could take one; skip it.
			logger.L().Error(ctx, "startup reclaim: not resetting cache dirs", zap.Error(err))
			cacheDirs = nil
		}
		summary := startupreclaim.Run(ctx, startupreclaim.Config{
			NetworkConfig: config.NetworkConfig,
			EgressProxy:   egressSetup.Proxy,
			CgroupManager: cgroupManager,
			StorageConfig: config.StorageConfig,
			CacheDirs:     cacheDirs,
			KeepPaths:     keepPaths,
		})
		// A cache dir the sweep left alone keeps only files, never slot state.
		reclaimClean = !summary.HasRuntimeFailures()
		if egressSetup.StartupReclaim != nil {
			if err := egressSetup.StartupReclaim(ctx); err != nil {
				logger.L().Error(ctx, "failed to reclaim edition network state", zap.Error(err))
			}
		}
	}

	if usesSandboxRuntime {
		tracker, err := metrics.NewFirecrackerTracker(tel.MeterProvider, sandboxes)
		if err != nil {
			logger.L().Fatal(ctx, "failed to create Firecracker process tracker", zap.Error(err))
		}
		startService("Firecracker process tracker", func() error { return tracker.Start(ctx) })
		closers = append(closers, closer{"Firecracker process tracker", tracker.Close})
	}

	// device pool
	devicePool, err := nbd.NewDevicePool(config.NBDPoolSize)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create device pool", zap.Error(err))
	}
	startService("nbd device pool", func() error {
		devicePool.Populate(ctx)

		return nil
	})
	closers = append(closers, closer{"device pool", devicePool.Close})

	// network pool
	slotStorage, err := network.NewStorageLocal(ctx, config.NetworkConfig, egressSetup.Proxy)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create network pool", zap.Error(err))
	}
	var networkPool network.PoolInterface
	selectedNetworkVersion := 0
	switch config.NetworkConfig.NetworkVersion {
	case 2:
		logger.L().Info(ctx, "using v2 network pool (nftables)")
		v2Metrics, metricsErr := networkv2.NewMetrics(tel.MeterProvider)
		if metricsErr != nil {
			logger.L().Fatal(ctx, "failed to create v2 network metrics", zap.Error(metricsErr))
		}

		if err := networkv2.ValidateV2Prerequisites(); err != nil {
			logger.L().Fatal(ctx, "v2 network prerequisites not met", zap.Error(err))
		}

		hostFw, hfErr := networkv2.NewHostFirewallWithMetrics(network.DefaultGateway(), config.NetworkConfig, v2Metrics)
		if hfErr != nil {
			logger.L().Fatal(ctx, "failed to create v2 host firewall", zap.Error(hfErr))
		}

		// Flush to empty only when reclaim tore every slot down; a partial
		// failure leaves anchor namespaces whose set entries must survive.
		if reclaimClean {
			if err := hostFw.ReconcileSlots(ctx, nil); err != nil {
				logger.L().Fatal(ctx, "failed to reconcile v2 host firewall slots", zap.Error(err))
			}
		} else if reclaimRan {
			v2Metrics.RecordReconciliationSkipped(ctx)
		}

		observer, obsErr := networkv2.NewVethObserver()
		if obsErr != nil {
			logger.L().Fatal(ctx, "failed to create v2 veth observer", zap.Error(obsErr))
		}

		v2Pool := networkv2.NewV2Pool(slotStorage, config.NetworkConfig, hostFw, observer, networkv2.WithPoolMetrics(v2Metrics), networkv2.WithFirewallFlags(featureFlags), networkv2.WithPoolSizeFlags(featureFlags))
		startService("network pool", func() error {
			v2Pool.Populate(ctx)

			return nil
		})
		networkPool = v2Pool
		selectedNetworkVersion = 2
	case 1:
		if usesSandboxRuntime && !config.DisableStartupReclaim {
			if err := networkv2.PurgeHostFirewallTable(); err != nil {
				logger.L().Fatal(ctx, "refusing to start v1: stale v2 host firewall table could hijack v1 sandbox egress", zap.Error(err))
			}
		}
		v1Pool := network.NewPool(network.NewSlotsPoolSize, config.NetworkConfig.ReusedPoolSize(), slotStorage, config.NetworkConfig, network.WithFirewallFlags(featureFlags), network.WithPoolSizeFlags(featureFlags))
		startService("network pool", func() error {
			v1Pool.Populate(ctx)

			return nil
		})
		networkPool = v1Pool
		selectedNetworkVersion = 1
	default:
		// Config validation runs before startup side effects. Keep this exhaustive
		// defense so future parsing and selection logic cannot silently diverge.
		logger.L().Fatal(ctx, "unsupported NETWORK_VERSION after validated config", zap.Int("network_version", config.NetworkConfig.NetworkVersion))
	}
	closers = append(closers, networkPoolCloser(networkPool, reclaimRan))
	// After the reclaim and the pool, so the edition's service can bring up
	// state the reclaim would have removed; its closer was registered above,
	// before the pool's, so it closes after the pool.
	if egressSetup.Start != nil {
		startService("egress proxy", func() error {
			return egressSetup.Start(ctx)
		})
	}

	datapathRegistration, err := network.RegisterDatapathMetric(tel.MeterProvider, selectedNetworkVersion)
	if err != nil {
		logger.L().Fatal(ctx, "failed to register network datapath metric", zap.Error(err))
	}
	closers = append(closers, closer{"network datapath metric", func(context.Context) error {
		return datapathRegistration.Unregister()
	}})

	// sandbox factory
	networkAssignHook := egressSetup.NetworkAssignHook
	if networkAssignHook == nil {
		networkAssignHook = sandbox.NoopNetworkAssignHook{}
	}
	var dataPlane sandbox.DataPlane
	if opts.DataPlane != nil {
		dataPlane, err = opts.DataPlane(ctx, deps, devicePool)
		if err != nil {
			logger.L().Fatal(ctx, "failed to build the data plane", zap.Error(err))
		}
		// Closers run in reverse: appended after the device pool's entry, the
		// plane closes before the pool it may share.
		if c, ok := dataPlane.(io.Closer); ok {
			closers = append(closers, closer{"data plane", func(context.Context) error { return c.Close() }})
		}
	}
	sandboxFactory := sandbox.NewFactory(ctx, config.BuilderConfig, networkPool, devicePool, featureFlags, hostStatsDelivery, cgroupManager, egressSetup.Proxy, networkAssignHook, sandboxes).WithDataPlane(dataPlane)

	// confined volume filesystems (for the volume service and nfs proxy)
	if err := chrooted.CheckSupport(); err != nil {
		logger.L().Fatal(ctx, "volume confinement prerequisites not met", zap.Error(err))
	}
	builder := chrooted.NewBuilder(config)
	volumeService := volumes.New(config, builder)

	uploads := sandbox.NewUploads(templateCache, persistence, peerResolver, redisClient, featureFlags)
	closers = append(closers, closer{"pending uploads", func(context.Context) error {
		uploads.Stop()

		return nil
	}})

	orchestratorService, err := server.New(ctx, server.ServiceConfig{
		Config:           config,
		SandboxFactory:   sandboxFactory,
		Tel:              tel,
		NetworkPool:      networkPool,
		DevicePool:       devicePool,
		TemplateCache:    templateCache,
		Info:             serviceInfo,
		Persistence:      persistence,
		TemplateStorage:  templateSpec,
		FeatureFlags:     featureFlags,
		SbxEventsService: eventsService,
		PeerRegistry:     peerRegistry,
		Uploads:          uploads,
		HostMetrics:      hostMetrics,
		CheckpointPeers:  checkpointPeers,
	})
	if err != nil {
		logger.L().Fatal(ctx, "failed to create orchestrator server", zap.Error(err))
	}
	closers = append(closers, closer{"orchestrator server", func(ctx context.Context) error {
		return orchestratorService.Close(ctx)
	}})

	// template manager sandbox logger
	tmplSbxLoggerExternal, drainTemplateLogs := sbxlogger.NewLoggerWithDrain(
		ctx,
		tel.LogsProvider,
		sbxlogger.SandboxLoggerConfig{
			ServiceName:      constants.ServiceNameTemplate,
			IsInternal:       false,
			CollectorAddress: env.LogsCollectorAddress(),
			FeatureFlags:     featureFlags,
		},
	)

	// nfs proxy server
	if len(config.PersistentVolumeMounts) > 0 {
		nfsServer, err := NewNFSProxyServer(ctx, config, builder, sandboxes)
		if err != nil {
			logger.L().Fatal(ctx, "failed to create nfs proxy", zap.Error(err))
		}
		startService("portmapper server", func() error {
			return nfsServer.ServePortmapper(ctx)
		})
		startService("nfs proxy", nfsServer.ServeNFS)
		closers = append(closers,
			closer{"portmapper server", func(context.Context) error { return nfsServer.ClosePortmapper() }},
			closer{"nfs proxy server", func(context.Context) error { return nfsServer.CloseNFS() }},
		)
	}

	// hyperloop server
	hyperloopSrv, err := hyperloopserver.NewHyperloopServer(ctx, config.NetworkConfig.HyperloopProxyPort, globalLogger, sandboxes, featureFlags)
	if err != nil {
		logger.L().Fatal(ctx, "failed to create hyperloop server", zap.Error(err))
	}
	startService("hyperloop server", func() error {
		err := hyperloopSrv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}

		return err
	})
	closers = append(closers, closer{"hyperloop server", hyperloopSrv.Shutdown})

	storageInterceptor, err := server.StorageServiceInterceptor()
	if err != nil {
		logger.L().Fatal(ctx, "failed to create the storage service interceptor", zap.Error(err))
	}

	// No connection age: ChunkService and VolumeService streams may outlive the
	// shared default's age plus grace, and how their clients behave on the
	// GOAWAY has not been measured. The storage interceptor is last, so a
	// caller the port's TLS check refuses never reaches it.
	grpcServer := e2bgrpc.NewGRPCServer(tel, append(append([]e2bgrpc.ServerOption{
		e2bgrpc.WithSandboxMetricAttributes(), e2bgrpc.WithMaxConnectionAge(0, 0),
		// A forced stop returns only once the handlers have, so the closers
		// after it do not tear down what a handler still uses.
		e2bgrpc.WithWaitForHandlers(),
	}, sharedPortTLS.grpcOptions()...), e2bgrpc.WithUnaryInterceptors(storageInterceptor))...)
	orchestrator.RegisterSandboxServiceServer(grpcServer, orchestratorService)
	orchestrator.RegisterVolumeServiceServer(grpcServer, volumeService)
	orchestrator.RegisterChunkServiceServer(grpcServer, orchestratorService)
	storagepb.RegisterSandboxStorageServiceServer(grpcServer, orchestratorService)

	// template manager
	var tmpl *tmplserver.ServerStore
	if services.RunsTemplateManager() {
		buildPersistence, uploadHandler, err := setupBuildStorage(ctx, limiter, config)
		if err != nil {
			logger.L().Fatal(ctx, "failed to setup build storage", zap.Error(err))
		}

		// Publish the real /upload handler to the indirection registered on the
		// early HTTP mux (nil until now → served 503).
		if uploadHandler != nil {
			uploadHandlerPtr.Store(uploadHandler)
		}

		tmpl, err = tmplserver.New(
			ctx,
			config,
			serviceInfo,
			featureFlags,
			tel.MeterProvider,
			globalLogger,
			tmplSbxLoggerExternal,
			sandboxFactory,
			sandboxProxy,
			templateCache,
			persistence,
			buildPersistence,
			uploads,
			oci.WithProxy(config.BaseImageRegistryProxyURL, registryProxyHop),
		)
		if err != nil {
			logger.L().Fatal(ctx, "failed to create template manager", zap.Error(err))
		}

		tmpl.BaseSources = opts.BaseSources
		templatemanager.RegisterTemplateServiceServer(grpcServer, tmpl)

		closers = append(closers, closer{"template server", tmpl.Close})
	}

	if opts.Runtime != nil {
		closeEdition, err := opts.Runtime(ctx, Runtime{Server: orchestratorService, Factory: sandboxFactory, Info: serviceInfo, Routes: routingPublisher})
		if err != nil {
			logger.L().Fatal(ctx, "failed to hand the runtime to the edition", zap.Error(err))
		}
		if closeEdition != nil {
			closers = append(closers, closer{"edition services", closeEdition})
		}
	}

	infoMeter := tel.MeterProvider.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/factories")
	refused := utils.Must(telemetry.GetCounter(infoMeter, telemetry.OrchestratorStatusOverrideRefusedCounterName))
	orchestratorinfo.RegisterInfoServiceServer(grpcServer, service.NewInfoService(serviceInfo, sandboxes, hostMetrics, refused))

	grpcHealth := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcServer, grpcHealth)

	// grpc server. All RegisterService calls above are complete, so it is now
	// safe to Serve the grpc listener that cmux has been matching since early
	// bind (any connections received meanwhile are buffered in the matcher).
	startService("grpc server", func() error {
		return grpcServer.Serve(grpcListener)
	})
	closers = append(closers, closer{"grpc server", func(ctx context.Context) error {
		logger.L().Info(ctx, "Shutting down grpc server")
		// Detached checkpoints hold handlers open for minutes; end them first.
		orchestratorService.BeginShutdown()
		// A third of the shared budget, so a slow drain leaves the later
		// closers their turn.
		remaining := closersDeadline / 3
		if deadline, ok := ctx.Deadline(); ok {
			remaining = min(remaining, time.Until(deadline))
		}
		if !e2bgrpc.GracefulStopWithTimeout(grpcServer, remaining) {
			// Reported as a failing closer, so a forced stop makes the run not clean.
			return errors.New("grpc server stop forced")
		}

		return nil
	}})

	// Sandbox runtime is fully wired up and the gRPC server is serving. Mark it
	// so the readiness hold started at early-bind flips the node Healthy (once
	// egress, if any, is also ready). Until now the port was open but 503.
	grpcServing.Store(true)

	// Wait for the shutdown signal or if some service fails
	select {
	case <-sig.Done():
		logger.L().Info(ctx, "Shutdown signal received")
	case serviceErr := <-serviceError:
		// A service that stops before the signal is a failure, even with no error.
		logger.L().Error(ctx, "Service error", zap.Error(serviceErr))
		success = false
	}

	closeCtx, cancelCloseCtx := context.WithCancel(context.Background())
	defer cancelCloseCtx()
	if config.ForceStop {
		cancelCloseCtx()
	}

	logger.L().Info(ctx, "Starting drain phase", zap.Int("sandbox_count", sandboxes.Count()))
	serviceInfo.SetStatus(ctx, orchestratorinfo.ServiceInfoStatus_ShuttingDown)

	// Consumers must stop assigning work before services drain.
	if !env.IsLocal() {
		time.Sleep(15 * time.Second)
	}

	// Wait for services to be drained before closing them
	if tmpl != nil {
		err := tmpl.Wait(closeCtx)
		if err != nil {
			logger.L().Error(ctx, "error while waiting for template manager to drain", zap.Error(err))
			success = false
		}
	}

	// Gracefully wait for live sandboxes to exit before closing the services they
	// depend on. The forced-stop path skips this and tears sandboxes down later.
	if !config.ForceStop {
		logger.L().Info(ctx, "Starting sandbox drain phase", zap.Int("sandbox_count", sandboxes.Count()))
		if err := orchestratorService.DrainSandboxes(closeCtx); err != nil {
			logger.L().Error(ctx, "error while draining sandboxes", zap.Error(err))
			success = false
		}
	}

	stopProducers := func() {
		success = runClosers(closeCtx, closers, config.ForceStop, closersDeadline) && success

		logger.L().Info(ctx, "Waiting for services to finish")
		completed, err := waitBounded(g.Wait, closersDeadline)
		waited = true
		if !completed {
			logger.L().Error(ctx, "services did not finish within the shutdown deadline", zap.Bool("forced", true))
			success = false
		} else if shutdownFailed(err) || servicesFailed.Load() {
			logger.L().Error(ctx, "service group error", zap.Error(err), zap.Bool("service_failed", servicesFailed.Load()))
			success = false
		}
	}
	if err := sbxlogger.DrainAfter(closeCtx, stopProducers, drainSandboxLogs, drainTemplateLogs); err != nil {
		logger.L().Error(ctx, "log drain did not finish", zap.Error(err))
		success = false
	}
	success = runClosers(closeCtx, logDependencies, config.ForceStop, closersDeadline) && success

	return success
}

// NFSProxyServer serves sandbox volumes over NFS. It runs two services, the
// NFS proxy and the portmapper that points the guest's NFS client at it, each
// started and stopped on its own.
type NFSProxyServer struct {
	portmap    *portmap.Server
	portmapLis net.Listener
	proxy      *nfsproxy.Proxy
	proxyLis   net.Listener
}

// NewNFSProxyServer opens the portmapper and NFS proxy ports from
// config.NetworkConfig. On error, it closes any port it opened.
func NewNFSProxyServer(
	ctx context.Context,
	config cfg.Config,
	builder *chrooted.Builder,
	sandboxes *sandbox.Map,
) (_ *NFSProxyServer, err error) {
	var pmConfig net.ListenConfig
	portmapLis, err := pmConfig.Listen(ctx, "tcp", fmt.Sprintf(":%d", config.NetworkConfig.PortmapperPort))
	if err != nil {
		return nil, fmt.Errorf("failed to listen on portmapper port: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, portmapLis.Close())
		}
	}()

	var nfsConfig net.ListenConfig
	proxyLis, err := nfsConfig.Listen(ctx, "tcp", fmt.Sprintf(":%d", config.NetworkConfig.NFSProxyPort))
	if err != nil {
		return nil, fmt.Errorf("failed to listen on nfs port: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, proxyLis.Close())
		}
	}()

	pm := portmap.NewPortMap(ctx)
	pm.RegisterPort(ctx, network.SandboxNFSPort)

	// NewProxy subscribes to sandboxes and registers metrics, neither of
	// which can be undone, so it runs after everything else that can fail.
	proxy, err := nfsproxy.NewProxy(ctx, builder, sandboxes, nfscfg.Config{
		Logging:           config.NFSProxyLogging,
		Tracing:           config.NFSProxyTracing,
		Metrics:           config.NFSProxyMetrics,
		RecordHandleCalls: config.NFSProxyRecordHandleCalls,
		RecordStatCalls:   config.NFSProxyRecordStatCalls,
		NFSLogLevel:       config.NFSProxyLogLevel,
		HandleCacheLimit:  config.NFSProxyHandleCacheLimit,
		DirVerifierLimit:  config.NFSProxyDirVerifierLimit,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create nfs proxy: %w", err)
	}

	return &NFSProxyServer{
		portmap:    pm,
		portmapLis: portmapLis,
		proxy:      proxy,
		proxyLis:   proxyLis,
	}, nil
}

// ServePortmapper serves the portmapper until ClosePortmapper, handling each
// connection under ctx.
func (s *NFSProxyServer) ServePortmapper(ctx context.Context) error {
	return s.portmap.Serve(ctx, s.portmapLis)
}

// ClosePortmapper closes the portmapper port, which ends ServePortmapper.
func (s *NFSProxyServer) ClosePortmapper() error {
	return s.portmapLis.Close()
}

// ServeNFS serves the NFS proxy until CloseNFS.
func (s *NFSProxyServer) ServeNFS() error {
	return s.proxy.Serve(s.proxyLis)
}

// CloseNFS closes the NFS proxy port, which ends ServeNFS.
func (s *NFSProxyServer) CloseNFS() error {
	return s.proxyLis.Close()
}

func setupBuildStorage(ctx context.Context, limiter *limit.Limiter, orchConfig cfg.Config) (storage.StorageProvider, *localupload.Handler, error) {
	spec, err := cfg.BuildCacheStorage()
	if err != nil {
		return nil, nil, fmt.Errorf("resolve build cache storage: %w", err)
	}

	opts := []storage.Option{storage.WithLimiter(limiter)}

	var uploadHandler *localupload.Handler

	if spec.Provider == storage.LocalStorageProvider {
		hmacKey := make([]byte, 32)
		if _, err := rand.Read(hmacKey); err != nil {
			return nil, nil, fmt.Errorf("generate HMAC key: %w", err)
		}

		uploadBaseURL := orchConfig.LocalUploadBaseURL
		if uploadBaseURL == "" {
			uploadBaseURL = fmt.Sprintf("http://localhost:%d", orchConfig.GRPCPort)
		}

		opts = append(opts, storage.WithLocalUpload(uploadBaseURL, hmacKey))
		uploadHandler = localupload.NewHandler(spec.BasePath, hmacKey)

		logger.L().Info(ctx, "Local upload endpoint enabled for filesystem storage",
			zap.String("upload_base_url", uploadBaseURL),
			zap.String("base_path", spec.BasePath))
	}

	provider, err := storage.NewProvider(ctx, spec, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("create build cache storage provider: %w", err)
	}

	return provider, uploadHandler, nil
}
