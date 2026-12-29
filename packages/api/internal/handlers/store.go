package handlers

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	sandboxcountscache "github.com/e2b-dev/infra/packages/api/internal/cache/sandboxcounts"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	authdb "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth"
	authqueries "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth/queries"
	"github.com/e2b-dev/infra/packages/api/internal/management"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/outbox"
	"github.com/e2b-dev/infra/packages/api/internal/pauselimit"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/team"
	template_manager "github.com/e2b-dev/infra/packages/api/internal/template-manager"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/apikeys"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	clickhouse "github.com/e2b-dev/infra/packages/clickhouse/pkg"
	"github.com/e2b-dev/infra/packages/clickhouse/pkg/sandboxlogs"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/env"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	clustersgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/clusters/management"
	placementpb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/placement"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	managementv1 "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/secretsstore/management"
	trustbindings "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management"
	webhookevents "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/webhooks/events"
	webhookmanagement "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/webhooks/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/logs/loki"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/pool"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/kube"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/planes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// serviceDiscoveryConfig is the part of the API configuration the discovery
// planes read.
func serviceDiscoveryConfig(config cfg.Config) planes.Config {
	return planes.Config{
		NomadAddress:                            config.NomadAddress,
		NomadToken:                              config.NomadToken,
		NomadOrchestratorServiceNames:           config.NomadOrchestratorServiceNames,
		NomadOrchestratorLegacyDiscoveryEnabled: config.NomadOrchestratorLegacyDiscoveryEnabled,
		K8sAPIEndpoint:                          config.K8sAPIEndpoint,
		K8sNamespace:                            config.K8sNamespace,
		K8sOrchestratorPodLabelSelector:         config.K8sOrchestratorPodLabelSelector,
		K8sTemplateManagerPodLabelSelector:      config.K8sTemplateManagerPodLabelSelector,
		LocalOrchestratorAddress:                config.LocalOrchestratorAddress,
	}
}

var _ api.ServerInterface = (*APIStore)(nil)

type teamRunningSandboxCounter interface {
	TeamRunningSandboxCounts(ctx context.Context) (map[uuid.UUID]int64, error)
}

type sandboxLifecycleReader interface {
	QuerySandboxLifecycle(ctx context.Context, sandboxID string) (clickhouse.SandboxLifecycle, error)
}

type APIStore struct {
	startupState atomic.Uint32
	startupReady chan struct{}
	config       cfg.Config
	posthog      *analyticscollector.PosthogClient
	Telemetry    *telemetry.Client
	orchestrator *orchestrator.Orchestrator
	// pauseBackendOverride, when non-nil, replaces the orchestrator for the
	// pause handler's two calls — tests use it to assert the gate's wiring
	// (refusal before RemoveSandbox) without a real orchestrator.
	pauseBackendOverride   pauseOrchestrator
	pauseLimiter           *pauselimit.Limiter
	resumeBackendOverride  resumeWaitOrchestrator
	connectBackendOverride connectOrchestrator
	createBackendOverride  sandboxCreator
	forkBackendOverride    forkOrchestrator
	// The memory:false refusals must land before the sandbox leaves Running.
	snapshotBackendOverride snapshotOrchestrator
	// autoResumeBackendOverride does the same for the client-proxy auto-resume
	// RPC: a running sandbox is routed before its snapshot kind is consulted.
	autoResumeBackendOverride          autoResumeOrchestrator
	projectConcurrentSandboxesOverride projectConcurrentSandboxCounter
	teamSandboxCounter                 teamRunningSandboxCounter
	sandboxLifecycles                  sandboxLifecycleReader
	templateManager                    *template_manager.TemplateManager
	ManagedImageSources                []string
	sqlcDB                             *sqlcdb.Client
	sqlcReadDB                         *sqlcdb.Client
	authDB                             *authdb.Client
	redisClient                        redis.UniversalClient
	templateCache                      *templatecache.TemplateCache
	templateBuildsCache                *templatecache.TemplatesBuildCache
	snapshotCache                      *snapshotcache.SnapshotCache
	authService                        authservice.Service
	projectAuthCache                   outbox.ProjectAuthCache
	projectTokens                      *projectTokenVerifier
	managementService                  *management.Service
	teamService                        *team.Service
	riverClient                        *river.Client[pgx.Tx] // set by NewOutbox
	templateSpawnCounter               *utils.TemplateSpawnCounter
	clickhouseStore                    clickhouse.Clickhouse
	sandboxLogsReader                  *sandboxlogs.Reader
	accessTokenGenerator               *sandbox.AccessTokenGenerator
	featureFlags                       *featureflags.Client
	clusters                           *clusters.Pool
	snapshotUpsertSem                  *sharedutils.AdjustableSemaphore
	sandboxListSem                     *sharedutils.AdjustableSemaphore
	snapshotDeleteSem                  *sharedutils.AdjustableSemaphore
	templateListCapHits                metric.Int64Counter

	// secretsConn and secretsManagement are nil when no secrets store backend
	// address is configured. The routes stay registered either way and answer
	// as they do when the feature gate is closed.
	secretsConn       *grpc.ClientConn
	secretsManagement managementv1.SecretManagementServiceClient

	// The sandbox events and webhook management backend, dialed only when an
	// address is configured. Its routes stay registered either way.
	webhooksConn      *grpc.ClientConn
	webhookManagement webhookmanagement.WebhookManagementServiceClient
	sandboxEvents     webhookevents.SandboxEventsServiceClient

	// The trust binding management backend, dialed only when an address is
	// configured. Its routes stay registered either way and answer 503.
	trustBindingsConn *grpc.ClientConn
	trustBindings     trustbindings.TrustBindingManagementServiceClient

	// clusterService is nil when no cluster service address is configured.
	clusterServiceConn *grpc.ClientConn
	clusterService     clustersgrpc.ClusterServiceClient

	schedulingConn *grpc.ClientConn
	// nodeService is nil without a scheduling-api address or with the local
	// discovery provider.
	nodeService nodepb.NodeServiceClient
}

const (
	startupStateStarting uint32 = iota
	startupStateReady
	startupStateDraining
)

func NewAPIStore(ctx context.Context, tel *telemetry.Client, redisClient redis.UniversalClient, featureFlags *featureflags.Client, config cfg.Config, hops Hops, enrichEgress orchestrator.EgressEnricher, admission *orchestrator.StartLimit) *APIStore {
	logger.L().Info(ctx, "Initializing API store and services")

	sqlcDB, err := sqlcdb.NewClient(
		ctx,
		config.PostgresConnectionString,
		pool.WithMaxConnections(config.DBMaxOpenConnections),
		pool.WithMinIdle(config.DBMinIdleConnections),
		pool.WithMaxConnLifetime(time.Duration(featureFlags.IntFlag(ctx, featureflags.DBMaxConnLifetimeSeconds))*time.Second),
		pool.WithMaxConnLifetimeJitter(time.Duration(featureFlags.IntFlag(ctx, featureflags.DBMaxConnLifetimeJitterSeconds))*time.Second),
	)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing SQLC client", zap.Error(err))
	}

	// Read-only queries that tolerate replica lag go to sqlcReadDB: the read
	// replica when one is configured, otherwise the primary.
	sqlcReadDB := sqlcDB
	if config.PostgresReadReplicaConnectionString != "" {
		sqlcReadDB, err = sqlcdb.NewReadClient(
			ctx,
			config.PostgresReadReplicaConnectionString,
			pool.WithMaxConnections(config.DBMaxOpenConnections),
			pool.WithMinIdle(config.DBMinIdleConnections),
			pool.WithMaxConnLifetime(time.Duration(featureFlags.IntFlag(ctx, featureflags.DBMaxConnLifetimeSeconds))*time.Second),
			pool.WithMaxConnLifetimeJitter(time.Duration(featureFlags.IntFlag(ctx, featureflags.DBMaxConnLifetimeJitterSeconds))*time.Second),
		)
		if err != nil {
			logger.L().Fatal(ctx, "Initializing read SQLC client", zap.Error(err))
		}
	}

	authDB, err := authdb.NewClient(
		ctx,
		config.AuthDBConnectionString,
		pool.WithMaxConnections(config.AuthDBMaxOpenConnections),
		pool.WithMinIdle(config.AuthDBMinIdleConnections),
	)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing auth DB client", zap.Error(err))
	}

	logger.L().Info(ctx, "Created database client")

	// LD-gated switcher: empty flag → singular DSN (self-managed); "0", "1", …
	// → alternates from CLICKHOUSE_CONNECTION_STRINGS. Lets reads shift between
	// clusters per-query without restarts. Empty singular DSN falls back to a
	// noop client.
	clickhouseStore, err := clickhouse.NewSwitchingClient(
		ctx,
		featureFlags,
		config.ClickhouseConnectionString,
		config.ClickhouseConnectionStrings,
		clickhouse.WithAllowNoopDefault(true),
	)
	if err != nil {
		logger.L().Fatal(ctx, "initializing ClickHouse switching client", zap.Error(err))
	}

	// ClickHouse-backed sandbox/build log reader for the local cluster, gated at
	// read time by the logs-read-config flag. Built from the singular DSN; when
	// it is unset, the local cluster stays on Loki.
	var sandboxLogsReader *sandboxlogs.Reader
	// clusterLogsReader carries the reader into the clusters pool as an
	// interface. It is left as a nil interface (not a typed-nil pointer boxed in
	// an interface) when no reader is configured, so the nil check in the local
	// cluster resource provider fires correctly and reads stay on Loki.
	var clusterLogsReader clusters.ClickhouseLogsReader
	if config.ClickhouseConnectionString != "" {
		conn, readerErr := clickhouse.NewDriver(config.ClickhouseConnectionString)
		if readerErr != nil {
			logger.L().Fatal(ctx, "initializing ClickHouse sandbox logs reader", zap.Error(readerErr))
		}
		sandboxLogsReader = sandboxlogs.NewReader(conn)
		clusterLogsReader = sandboxLogsReader
	}

	posthogClient, posthogErr := analyticscollector.NewPosthogClient(ctx, config.PosthogAPIKey, analyticscollector.WithCluster(config.DeploymentEnvironment))
	if posthogErr != nil {
		logger.L().Fatal(ctx, "Initializing Posthog client", zap.Error(posthogErr))
	}

	provider := planes.Provider(config.ServiceDiscoveryProvider, env.IsLocal())

	sd, err := planes.New(ctx, serviceDiscoveryConfig(config), kube.NewClient, provider)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing service discovery", zap.Error(err))
	}

	var queryLogsProvider *loki.LokiQueryProvider
	switch {
	case config.LokiURL == "" && config.ClickhouseConnectionString == "":
		logger.L().Warn(ctx, "neither LOKI_URL nor CLICKHOUSE_CONNECTION_STRING is set: sandbox and build log reads return no entries, or fail while logs-read-config is on")
	case config.LokiURL == "":
		logger.L().Warn(ctx, "LOKI_URL is not set: sandbox and build log reads need logs-read-config on (ClickHouse) or they fail")
	default:
		queryLogsProvider, err = loki.NewLokiQueryProvider(config.LokiURL, config.LokiUser, config.LokiPassword)
		if err != nil {
			logger.L().Fatal(ctx, "error when getting logs query provider", zap.Error(err))
		}
	}

	// An unset address leaves the local cluster as the only one, and the
	// cluster admin and management routes answering 503.
	var (
		clusterServiceConn *grpc.ClientConn
		clusterService     clustersgrpc.ClusterServiceClient
	)
	if config.ClusterServiceGrpcAddress != "" {
		clusterServiceConn, err = sharedgrpc.NewReadinessBalancedClient(config.ClusterServiceGrpcAddress, hops.ClusterService, clustersgrpc.ClusterService_ServiceDesc.ServiceName, "cluster service")
		if err != nil {
			logger.L().Fatal(ctx, "Initializing cluster service client", zap.Error(err))
		}

		clusterService = clustersgrpc.NewClusterServiceClient(clusterServiceConn)
	} else {
		if err := refuseLocalOnlyWithRemoteClusters(ctx, sqlcDB); err != nil {
			logger.L().Fatal(ctx, "CLUSTER_SERVICE_GRPC_ADDRESS is required", zap.Error(err))
		}
		logger.L().Warn(ctx, "CLUSTER_SERVICE_GRPC_ADDRESS is not set: only the local cluster is available")
	}

	clusters, err := clusters.NewPool(ctx, tel, sqlcDB, clusterService, sd.TemplateBuilders, clickhouseStore, queryLogsProvider, clusterLogsReader, featureFlags, config, hops.Orchestrator)
	if err != nil {
		logger.L().Fatal(ctx, "initializing edge clusters pool failed", zap.Error(err))
	}

	accessTokenGenerator, err := sandbox.NewAccessTokenGenerator(config.SandboxAccessTokenHashSeed)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing access token generator failed", zap.Error(err))
	}

	snapshotCache := snapshotcache.NewSnapshotCache(sqlcDB, redisClient)

	snapshotUpsertSem, err := sharedutils.NewAdjustableSemaphore(dbThrottleLimit(featureFlags.IntFlag(ctx, featureflags.MaxConcurrentSnapshotUpserts)))
	if err != nil {
		logger.L().Fatal(ctx, "failed to create snapshot upsert semaphore", zap.Error(err))
	}

	sandboxListSem, err := sharedutils.NewAdjustableSemaphore(dbThrottleLimit(featureFlags.IntFlag(ctx, featureflags.MaxConcurrentSandboxListQueries)))
	if err != nil {
		logger.L().Fatal(ctx, "failed to create sandbox list semaphore", zap.Error(err))
	}

	snapshotDeleteSem, err := sharedutils.NewAdjustableSemaphore(dbThrottleLimit(featureFlags.IntFlag(ctx, featureflags.MaxConcurrentSnapshotBuildQueries)))
	if err != nil {
		logger.L().Fatal(ctx, "failed to create snapshot build query semaphore", zap.Error(err))
	}

	var schedulingConn *grpc.ClientConn
	if config.SchedulingAPIGrpcAddress != "" {
		schedulingConn, err = newSchedulingClient(config.SchedulingAPIGrpcAddress, hops.Scheduling)
		if err != nil {
			logger.L().Fatal(ctx, "Initializing scheduling-api client", zap.Error(err))
		}
	}
	nodeService := newNodeService(schedulingConn, provider)

	orch, err := orchestrator.New(ctx, config, tel, sd.Nodes, provider == cfg.ServiceDiscoveryProviderLocal, posthogClient, redisClient, sqlcDB, clusters, featureFlags, accessTokenGenerator, snapshotCache, snapshotUpsertSem, hops.Analytics, hops.Orchestrator, schedulingConn, enrichEgress, admission)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing Orchestrator client", zap.Error(err))
	}
	pauseLimiter, err := pauselimit.New(redisClient, featureFlags, tel.MeterProvider)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing pause rate limiter", zap.Error(err))
	}

	templateListCapHits, err := telemetry.GetCounter(tel.MeterProvider.Meter("github.com/e2b-dev/infra/packages/api/internal/handlers"), telemetry.ApiTemplateListCapExceeded)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing template list cap counter", zap.Error(err))
	}

	authClient := &http.Client{
		Transport: otelhttp.NewTransport(http.DefaultTransport),
	}
	authService, err := authservice.NewAuthService(ctx, redisClient, authDB, config.AuthProvider, authClient)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing auth service", zap.Error(err))
	}
	projectTokens, err := newProjectTokenVerifier(ctx, config.ProjectTokenBundleURL, config.ProjectTokenAudience, config.ProjectControlPlaneHostDomain)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing project token verifier", zap.Error(err))
	}
	templateCache := templatecache.NewTemplateCache(sqlcDB, redisClient)
	templateSpawnCounter := utils.NewTemplateSpawnCounter(ctx, time.Minute, sqlcDB)

	templateBuildsCache := templatecache.NewTemplateBuildCache(sqlcDB, redisClient)
	templateManager, err := template_manager.New(sqlcDB, clusters, templateBuildsCache, templateCache, featureFlags)
	if err != nil {
		logger.L().Fatal(ctx, "Initializing Template manager client", zap.Error(err))
	}

	// Start the periodic sync of template builds statuses
	go templateManager.BuildsStatusPeriodicalSync(ctx)

	// An unset address leaves the secret management routes registered and
	// answering as they do when the feature gate is closed.
	var (
		secretsConn       *grpc.ClientConn
		secretsManagement managementv1.SecretManagementServiceClient
	)
	if config.SecretsStoreBackendGrpcAddress != "" {
		secretsConn, err = newSecretsManagementClient(config.SecretsStoreBackendGrpcAddress, hops.SecretsStore)
		if err != nil {
			logger.L().Fatal(ctx, "Initializing secrets store management client", zap.Error(err))
		}

		secretsManagement = managementv1.NewSecretManagementServiceClient(secretsConn)
	}

	var (
		webhooksConn      *grpc.ClientConn
		webhookManagement webhookmanagement.WebhookManagementServiceClient
		sandboxEvents     webhookevents.SandboxEventsServiceClient
	)
	if config.WebhooksBackendGrpcAddress != "" {
		webhooksConn, err = newWebhooksClient(config.WebhooksBackendGrpcAddress, hops.Webhooks)
		if err != nil {
			logger.L().Fatal(ctx, "Initializing webhooks backend client", zap.Error(err))
		}

		webhookManagement = webhookmanagement.NewWebhookManagementServiceClient(webhooksConn)
		sandboxEvents = webhookevents.NewSandboxEventsServiceClient(webhooksConn)
	}

	var (
		trustBindingsConn *grpc.ClientConn
		trustBindings     trustbindings.TrustBindingManagementServiceClient
	)
	if config.TrustBindingsBackendGrpcAddress != "" {
		trustBindingsConn, err = newTrustBindingsClient(config.TrustBindingsBackendGrpcAddress, hops.TrustBindings)
		if err != nil {
			logger.L().Fatal(ctx, "Initializing trust bindings backend client", zap.Error(err))
		}

		trustBindings = trustbindings.NewTrustBindingManagementServiceClient(trustBindingsConn)
	}

	a := &APIStore{
		startupReady:         make(chan struct{}),
		config:               config,
		orchestrator:         orch,
		pauseLimiter:         pauseLimiter,
		teamSandboxCounter:   sandboxcountscache.NewCountsCache(orch, redisClient),
		sandboxLifecycles:    clickhouseStore,
		templateManager:      templateManager,
		sqlcDB:               sqlcDB,
		sqlcReadDB:           sqlcReadDB,
		authDB:               authDB,
		Telemetry:            tel,
		posthog:              posthogClient,
		templateCache:        templateCache,
		templateBuildsCache:  templateBuildsCache,
		snapshotCache:        snapshotCache,
		authService:          authService,
		projectAuthCache:     authService,
		projectTokens:        projectTokens,
		managementService:    management.NewService(authDB, sqlcDB, authService, clusterService, tel.MeterProvider),
		teamService:          team.NewService(sqlcDB, authService, orch, templateManager, banRequestBudget),
		templateSpawnCounter: templateSpawnCounter,
		clickhouseStore:      clickhouseStore,
		sandboxLogsReader:    sandboxLogsReader,
		accessTokenGenerator: accessTokenGenerator,
		clusters:             clusters,
		featureFlags:         featureFlags,
		redisClient:          redisClient,
		snapshotUpsertSem:    snapshotUpsertSem,
		sandboxListSem:       sandboxListSem,
		snapshotDeleteSem:    snapshotDeleteSem,
		templateListCapHits:  templateListCapHits,
		secretsConn:          secretsConn,
		webhooksConn:         webhooksConn,
		webhookManagement:    webhookManagement,
		trustBindingsConn:    trustBindingsConn,
		trustBindings:        trustBindings,
		sandboxEvents:        sandboxEvents,
		secretsManagement:    secretsManagement,
		clusterServiceConn:   clusterServiceConn,
		clusterService:       clusterService,
		schedulingConn:       schedulingConn,
		nodeService:          nodeService,
	}

	go a.updateDBThrottleLimits(ctx)

	// Health stays blocked until the orchestrator has completed both startup
	// gates and projected its initial cluster snapshots into placement.
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-orch.StartupReady():
			logger.L().Info(ctx, "Startup readiness completed, setting API as healthy")
			a.markStartupReady()
		}
	}()

	return a
}

// NewOutbox builds the River client that works the API's outbox jobs on the
// store's clients. Project deletion enqueues its teardown through the same
// client. Stop it before Close.
func (a *APIStore) NewOutbox(l logger.Logger, configure func(*river.Workers, map[string]river.QueueConfig) error) (*outbox.River, error) {
	riverOutbox, err := outbox.New(outbox.Dependencies{
		Configure:        configure,
		Pool:             a.sqlcDB.Pool(),
		Webhooks:         a.webhookManagement,
		TrustBindings:    a.trustBindings,
		Sandboxes:        a.orchestrator,
		Containment:      a.teamService,
		TeamCache:        a.authService,
		ProjectAuthCache: a.projectAuthCache,
		Teams:            a.authDB,
		PausedExpiry:     a,
		FeatureFlags:     a.featureFlags,
		Logger:           l,
		Telemetry:        a.Telemetry,

		SandboxDataDeletion: a,
		Config: outbox.Config{
			MaxWorkers:              a.config.OutboxMaxWorkers,
			BacklogInterval:         a.config.OutboxBacklogInterval,
			PausedExpiryInterval:    a.config.PausedExpiryInterval,
			PausedExpiryBatchSize:   a.config.PausedExpiryBatchSize,
			PausedExpiryConcurrency: a.config.PausedExpiryConcurrency,

			SandboxDataDeletionClusters:      a.config.SandboxDataDeletionClusters,
			SandboxDataDeletionClusterValues: a.config.SandboxDataDeletionClusterValues,
		},
	})
	if err != nil {
		return nil, err
	}
	a.riverClient = riverOutbox.Client()

	return riverOutbox, nil
}

// Drain stops admitting sandbox work that outlives its request and waits for
// what is in flight. It runs before Close, which tears down the clients that
// work uses.
func (a *APIStore) Drain(ctx context.Context) error {
	if a.orchestrator == nil {
		return nil
	}

	return a.orchestrator.Drain(ctx)
}

func (a *APIStore) Close(ctx context.Context) error {
	a.templateSpawnCounter.Close(ctx)

	errs := []error{}

	// Build status pollers reach the builders through the cluster pool and record
	// outcomes in the database, so they stop before either closes.
	if a.templateManager != nil {
		if err := a.templateManager.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("closing template manager: %w", err))
		}
	}

	if err := a.posthog.Close(); err != nil {
		errs = append(errs, fmt.Errorf("closing Posthog client: %w", err))
	}

	if err := a.orchestrator.Close(ctx); err != nil {
		errs = append(errs, fmt.Errorf("closing Orchestrator client: %w", err))
	}

	if a.templateCache != nil {
		if err := a.templateCache.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("closing template cache: %w", err))
		}
	}

	if a.authService != nil {
		if err := a.authService.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("closing auth service: %w", err))
		}
	}

	a.clusters.Close(ctx)

	if err := a.authDB.Close(); err != nil {
		errs = append(errs, fmt.Errorf("closing auth database client: %w", err))
	}

	if a.sqlcReadDB != a.sqlcDB {
		if err := a.sqlcReadDB.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing read sqlc database client: %w", err))
		}
	}

	if err := a.sqlcDB.Close(); err != nil {
		errs = append(errs, fmt.Errorf("closing sqlc database client: %w", err))
	}

	if a.templateBuildsCache != nil {
		if err := a.templateBuildsCache.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("closing template build cache: %w", err))
		}
	}

	if err := a.snapshotCache.Close(ctx); err != nil {
		errs = append(errs, fmt.Errorf("closing snapshot cache: %w", err))
	}

	if a.clickhouseStore != nil {
		if err := a.clickhouseStore.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("closing ClickHouse store: %w", err))
		}
	}
	if a.sandboxLogsReader != nil {
		if err := a.sandboxLogsReader.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("closing ClickHouse sandbox logs reader: %w", err))
		}
	}

	if a.secretsConn != nil {
		if err := a.secretsConn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing secrets store management client: %w", err))
		}
	}

	if a.webhooksConn != nil {
		if err := a.webhooksConn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing webhooks backend client: %w", err))
		}
	}

	if a.trustBindingsConn != nil {
		if err := a.trustBindingsConn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing trust bindings backend client: %w", err))
		}
	}

	if a.clusterServiceConn != nil {
		if err := a.clusterServiceConn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing cluster service client: %w", err))
		}
	}

	if a.schedulingConn != nil {
		if err := a.schedulingConn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing scheduling-api client: %w", err))
		}
	}

	return errors.Join(errs...)
}

// dbThrottleLimit returns the semaphore limit for a feature flag value.
// A non-positive value means "disabled" and maps to math.MaxInt32 to effectively bypass throttling.
func dbThrottleLimit(flagValue int) int64 {
	if flagValue <= 0 {
		return math.MaxInt32
	}

	return int64(flagValue)
}

// updateDBThrottleLimits periodically syncs DB throttle semaphore limits from feature flags.
func (a *APIStore) updateDBThrottleLimits(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = a.snapshotUpsertSem.SetLimit(dbThrottleLimit(a.featureFlags.IntFlag(ctx, featureflags.MaxConcurrentSnapshotUpserts)))
			_ = a.sandboxListSem.SetLimit(dbThrottleLimit(a.featureFlags.IntFlag(ctx, featureflags.MaxConcurrentSandboxListQueries)))
			_ = a.snapshotDeleteSem.SetLimit(dbThrottleLimit(a.featureFlags.IntFlag(ctx, featureflags.MaxConcurrentSnapshotBuildQueries)))
		}
	}
}

// sendAPIStoreError wraps sending of an error in the Error format.
func (a *APIStore) sendAPIStoreError(c *gin.Context, code int, message string) {
	apierrors.SendAPIStoreError(c, code, message)
}

func (a *APIStore) GetHealth(c *gin.Context) {
	if a.startupState.Load() == startupStateReady {
		c.String(http.StatusOK, "Health check successful")

		return
	}

	c.String(http.StatusServiceUnavailable, "Service is unavailable")
}

func (a *APIStore) markStartupReady() {
	if a.startupState.CompareAndSwap(startupStateStarting, startupStateReady) && a.startupReady != nil {
		close(a.startupReady)
	}
}

// StartupReady is closed when startup finishes before a drain begins.
func (a *APIStore) StartupReady() <-chan struct{} {
	return a.startupReady
}

// BeginDrain permanently marks this API instance unhealthy. Startup completion
// racing with shutdown cannot restore readiness after the drain begins.
func (a *APIStore) BeginDrain() {
	a.startupState.Store(startupStateDraining)
}

func (a *APIStore) checkProjectHost(ctx context.Context, ginCtx *gin.Context, teamID uuid.UUID) *api.APIError {
	if ginCtx == nil || ginCtx.Request == nil {
		return nil
	}
	if err := id.CheckProjectHost(ginCtx.Request.Host, a.config.ProjectControlPlaneHostDomain, teamID); err != nil {
		logger.L().Warn(ctx, "project host mismatch",
			logger.WithTeamID(teamID.String()),
			zap.Bool("enforced", a.config.EnforceProjectHost),
		)
		if !a.config.EnforceProjectHost {
			return nil
		}

		return &api.APIError{
			Code:      http.StatusForbidden,
			ClientMsg: "Host does not match this project",
			Err:       err,
		}
	}

	return nil
}

func (a *APIStore) GetTeamFromAPIKey(ctx context.Context, ginCtx *gin.Context, apiKey string) (*types.Team, *api.APIError) {
	ctx, span := tracer.Start(ctx, "get team from api key")
	defer span.End()

	team, apiErr := a.authService.ValidateAPIKey(ctx, ginCtx, apiKey)
	if apiErr != nil {
		return nil, apiErr
	}
	if hostErr := a.checkProjectHost(ctx, ginCtx, team.ID); hostErr != nil {
		return nil, hostErr
	}

	return team, nil
}

// LookupAPIKeyProject returns the owning project and the validation status.
// The auth store calls projects teams. Do not return diagnostic errors to callers.
func (a *APIStore) LookupAPIKeyProject(ctx context.Context, key string) (string, int) {
	team, apiErr := a.authService.LookupAPIKey(ctx, key)
	if apiErr != nil {
		if apiErr.Code != http.StatusUnauthorized && apiErr.Code != http.StatusForbidden {
			// Backend errors may include query details; log the cause's type
			// rather than its message to avoid exposing credential material.
			cause := apiErr.Err
			for next := errors.Unwrap(cause); next != nil; next = errors.Unwrap(cause) {
				cause = next
			}
			logger.L().Error(ctx, "internal API key lookup failed",
				zap.Int("status_code", apiErr.Code), zap.String("cause_type", fmt.Sprintf("%T", cause)))
		}

		return "", apiErr.Code
	}
	if err := auth.CheckTeamBlocked(team); err != nil {
		return "", http.StatusForbidden
	}

	return team.TeamID(), http.StatusOK
}

func (a *APIStore) GetUserIDFromAuthProviderToken(ctx context.Context, ginCtx *gin.Context, token string) (uuid.UUID, *api.APIError) {
	ctx, span := tracer.Start(ctx, "get user id from auth provider token")
	defer span.End()

	userID, apiErr := a.authService.LookupAuthProviderUser(ctx, token)
	if apiErr != nil {
		return uuid.UUID{}, apiErr
	}

	//nolint:contextcheck // We use the gin request context to set attributes on the parent span.
	telemetry.SetAttributes(ginCtx.Request.Context(),
		telemetry.WithUserID(userID.String()),
	)

	return userID, nil
}

func (a *APIStore) GetTeamFromAuthProviderToken(ctx context.Context, ginCtx *gin.Context, teamID string) (*types.Team, *api.APIError) {
	ctx, span := tracer.Start(ctx, "get team from auth provider token")
	defer span.End()

	userID, ok := auth.GetUserID(ginCtx)
	if !ok {
		return nil, &api.APIError{
			Err:       errors.New("user ID has invalid type"),
			ClientMsg: "Backend authentication failed",
			Code:      http.StatusInternalServerError,
		}
	}

	team, apiErr := a.authService.LookupAuthProviderTeam(ctx, userID, teamID)
	if apiErr != nil {
		return nil, apiErr
	}
	if hostErr := a.checkProjectHost(ctx, ginCtx, team.ID); hostErr != nil {
		return nil, hostErr
	}

	//nolint:contextcheck // We use the gin request context to set attributes on the parent span.
	telemetry.SetAttributes(ginCtx.Request.Context(),
		telemetry.WithUserID(userID.String()),
		telemetry.WithTeamID(team.TeamID()),
	)

	return team, nil
}

// GetTeamFromAdminToken resolves the team an admin request names, banned or
// not; middleware.EnforceBannedTeam limits a banned team to reads and deletes.
func (a *APIStore) GetTeamFromAdminToken(ctx context.Context, _ *gin.Context, teamID string) (*types.Team, *api.APIError) {
	ctx, span := tracer.Start(ctx, "get team from admin token")
	defer span.End()

	teamUUID, err := uuid.Parse(teamID)
	if err != nil {
		return nil, &api.APIError{
			Code:      http.StatusBadRequest,
			ClientMsg: "Invalid team ID",
			Err:       fmt.Errorf("failed to parse team ID: %w", err),
		}
	}

	team, err := a.authService.GetTeamByIDIncludingBanned(ctx, teamUUID)
	if err != nil {
		if dberrors.IsNotFoundError(err) {
			return nil, &api.APIError{
				Code:      http.StatusNotFound,
				ClientMsg: "Team not found",
				Err:       fmt.Errorf("failed getting team: %w", err),
			}
		}

		return nil, &api.APIError{
			Code:      http.StatusInternalServerError,
			ClientMsg: "Backend authentication failed",
			Err:       fmt.Errorf("failed getting team: %w", err),
		}
	}
	if team == nil {
		return nil, &api.APIError{
			Code:      http.StatusNotFound,
			ClientMsg: "Team not found",
			Err:       errors.New("team not found"),
		}
	}

	return team, nil
}

func (a *APIStore) SandboxPlacementService(callers *mtls.AllowList) placementpb.SandboxPlacementServiceServer {
	return orchestrator.NewSandboxPlacementService(a.orchestrator, callers, a.authService)
}

func (a *APIStore) SetAPIKeyEventProducer(producer apikeys.EventProducer) {
	a.authDB.APIKeyEventProducer = producer
}

func (a *APIStore) LookupActiveAPIKey(ctx context.Context, projectID, keyID uuid.UUID) (string, error) {
	return a.authDB.LookupActiveAPIKey(ctx, authqueries.LookupActiveAPIKeyParams{ProjectID: projectID, KeyID: keyID})
}
