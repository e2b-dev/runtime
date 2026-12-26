package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/metrics"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/evictor"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/remote"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	redisbackend "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// trackedWorkBound is the longest a tracked pause can hold its count: the
// pause budget, then the terminal build-status write, which opens a fresh
// budget once the pause context has expired. A tracked resume create fits
// inside it (CreateSandbox).
const trackedWorkBound = pauseTimeout + buildStatusWriteTimeout

// workDrainGrace pads trackedWorkBound so the drain outlasts the work.
const workDrainGrace = 5 * time.Second

var ErrNodeNotFound = errors.New("node not found")

// ErrDraining is defined in the sandbox package so the evictor can classify it
// without an import cycle.
var ErrDraining = sandbox.ErrDraining

// SnapshotCacheInvalidator invalidates cached snapshot entries.
type SnapshotCacheInvalidator interface {
	Invalidate(ctx context.Context, sandboxID string)
}

type Orchestrator struct {
	httpClient     *http.Client
	nodeDiscovery  servicediscovery.Discoverer
	sandboxStore   *sandbox.Store
	sandboxEvictor *evictor.Evictor
	nodes          *smap.Map[*nodemanager.Node]
	// nodesSynced is set once a node sync finished discovering the nodes.
	// Until then a node missing from nodes may only be one this replica has
	// not seen yet.
	nodesSynced                   atomic.Bool
	placementAlgorithm            *placement.BestOfK
	featureFlagsClient            *featureflags.Client
	enrichEgress                  EgressEnricher
	analytics                     *analyticscollector.Analytics
	posthogClient                 *analyticscollector.PosthogClient
	sqlcDB                        *sqlcdb.Client
	tel                           *telemetry.Client
	nodeCreds                     credentials.TransportCredentials
	clusters                      *clusters.Pool
	metricsRegistration           metric.Registration
	sandboxCountGaugeRegistration metric.Registration
	createdSandboxesCounter       metric.Int64Counter
	// memoryOverrideCounter replaces the package api.sandbox.memory_override
	// counter when set.
	memoryOverrideCounter metric.Int64Counter
	// cpuCountOverrideCounter replaces the package
	// api.sandbox.cpu_count_override counter when set.
	cpuCountOverrideCounter metric.Int64Counter
	// joinExtensionFailedCounter replaces the package
	// api.sandbox.connect_join_extension_failed counter when set.
	joinExtensionFailedCounter metric.Int64Counter
	// joinerRestartCounter replaces the package
	// api.sandbox.start_joiner_restart counter when set.
	joinerRestartCounter         metric.Int64Counter
	resumeOriginNodeRemapCounter metric.Int64Counter
	pauseRefusalRestoreCounter   metric.Int64Counter
	networkUpdateUnstoredCounter metric.Int64Counter
	noCeilingPlacementsCounter   metric.Int64Counter
	featureUnsupportedCounter    metric.Int64Counter
	teamMetricsObserver          *metrics.TeamObserver
	accessTokenGenerator         *sandbox.AccessTokenGenerator
	createdCounter               metric.Int64Counter
	listReadsCounter             metric.Int64Counter
	listAgeHistogram             metric.Int64Histogram
	teamLists                    teamListSnapshots
	snapshotCache                SnapshotCacheInvalidator

	snapshotUpsertSem *utils.AdjustableSemaphore
	redisStorage      *redisbackend.Storage

	// sandboxDataDeletionClusters is cfg.Config.SandboxDataDeletionClusters:
	// a sandbox on one of them is refused a save into a deleted record or
	// project.
	sandboxDataDeletionClusters []uuid.UUID

	// background runs the evictor and the node sync, and the evictions the
	// sync starts. They use Redis, so Drain stops them and waits before
	// shutdown closes it.
	background     sync.WaitGroup
	stopBackground context.CancelFunc

	// work tracks operations that continue after their caller is gone, so a
	// drain waits for them instead of killing them mid-write.
	work            sync.WaitGroup
	outstandingWork atomic.Int64
	drainMu         sync.RWMutex
	draining        bool
	scoreHugepages  bool

	// localClusterOwnsOrchestrators makes connectToClusterNode register
	// local-cluster instances that report the Orchestrator role as nodes.
	//
	// It is only set when the node discovery loop is disabled (see
	// skipNomadSync in New), which is the case in the local environment: there
	// the local clusters registry is the single source of orchestrator nodes.
	//
	// Otherwise local-cluster orchestrators are owned by the node discovery
	// path (connectToNode), which identifies nodes by the ID they report over
	// the Info RPC, while the clusters registry identifies instances by their
	// discovery item ID. An instance serving both the orchestrator and the
	// template-builder role would then register twice under two different node
	// IDs and have its capacity and sandboxes counted twice.
	localClusterOwnsOrchestrators bool

	// connectGroup deduplicates concurrent dial+register attempts for the same
	// physical node. It is keyed by WorkloadID (Nomad-managed nodes) or
	// scopedNodeID(clusterID, instanceNodeID) (cluster nodes) and is held inside
	// connectToNode / connectToClusterNode, so it guards every connection path
	// regardless of what triggered the attempt.
	connectGroup singleflight.Group

	// discoveryGroup deduplicates concurrent on-demand discovery attempts in
	// getOrConnectNode that target the same missing orchestrator node. It is
	// intentionally separate from connectGroup to avoid a deadlock: for cluster
	// nodes the outer discoveryGroup key and the inner connectGroup key are the
	// same string, and nesting Do calls for the same key on the same Group would
	// block forever.
	discoveryGroup singleflight.Group

	startup *startupGate
}

func New(
	ctx context.Context,
	config cfg.Config,
	tel *telemetry.Client,
	nodeDiscovery servicediscovery.Discoverer,
	localRegistryOwnsOrchestrators bool,
	posthogClient *analyticscollector.PosthogClient,
	redisClient redis.UniversalClient,
	sqlcDB *sqlcdb.Client,
	clusters *clusters.Pool,
	featureFlags *featureflags.Client,
	accessTokenGenerator *sandbox.AccessTokenGenerator,
	snapshotCache SnapshotCacheInvalidator,
	snapshotUpsertSem *utils.AdjustableSemaphore,
	analyticsCreds, nodeCreds credentials.TransportCredentials,
	// A concrete type: a nil *grpc.ClientConn in an interface would not be nil.
	schedulingConn *grpc.ClientConn,
	enrichEgress EgressEnricher,
) (*Orchestrator, error) {
	// A restarted API must know whether to tag its very first reservation.
	ownershipEnabled, err := reservationOwnershipEnabled(ctx, redisClient)
	if err != nil {
		return nil, fmt.Errorf("read reservation ownership marker: %w", err)
	}

	analyticsInstance, err := analyticscollector.NewAnalytics(
		config.AnalyticsCollectorHost,
		config.AnalyticsCollectorAPIToken,
		config.AnalyticsCollectorTLS,
		analyticsCreds,
	)
	if err != nil {
		logger.L().Error(ctx, "Error initializing Analytics client", zap.Error(err))

		return nil, err
	}
	analyticsInstance.Init(ctx)

	// We will need to either use Redis or Consul's KV for storing active sandboxes to keep everything in sync,
	// right now we load them from Orchestrator
	meter := tel.MeterProvider.Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator")

	createdCounter, err := telemetry.GetCounter(meter, telemetry.SandboxCreateMeterName)
	if err != nil {
		logger.L().Error(ctx, "error getting counter", zap.Error(err))

		return nil, err
	}

	httpClient := &http.Client{
		Timeout: nodeHealthCheckTimeout,
	}

	bestOfKAlgorithm := placement.NewBestOfK(getBestOfKConfig(ctx, featureFlags, config.BestOfKHugepageMemory)).(*placement.BestOfK)

	readers := expirationReaders(ctx, config)
	podName := config.PodName
	redisStorage, err := redisbackend.NewStorage(redisClient, tel.MeterProvider,
		redisbackend.WithFeatureFlags(featureFlags),
		redisbackend.WithExpirationReader(func(ctx context.Context) (int, int) {
			return readerPosition(ctx, readers, podName)
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create redis sandbox storage: %w", err)
	}
	go redisStorage.Start(ctx)

	// The local clusters registry is the only source of orchestrator nodes
	// exactly when the discovery provider is the static local one: there both
	// planes are the same single instance and the registry registers it. Under
	// nomad or kubernetes the node plane lists orchestrators itself, local
	// environment or not — deriving this from the environment instead of the
	// resolved provider builds a node plane nothing ever consults.
	skipNomadSync := localRegistryOwnsOrchestrators

	o := Orchestrator{
		httpClient:           httpClient,
		analytics:            analyticsInstance,
		posthogClient:        posthogClient,
		nodeDiscovery:        nodeDiscovery,
		nodes:                smap.New[*nodemanager.Node](),
		placementAlgorithm:   bestOfKAlgorithm,
		scoreHugepages:       config.BestOfKHugepageMemory,
		featureFlagsClient:   featureFlags,
		enrichEgress:         enrichEgress,
		accessTokenGenerator: accessTokenGenerator,
		sqlcDB:               sqlcDB,
		snapshotCache:        snapshotCache,
		tel:                  tel,
		nodeCreds:            nodeCreds,
		clusters:             clusters,
		redisStorage:         redisStorage,

		createdCounter: createdCounter,

		snapshotUpsertSem: snapshotUpsertSem,

		sandboxDataDeletionClusters: config.SandboxDataDeletionClusters,

		// Without the node discovery loop, the local clusters registry is the
		// only source of orchestrator nodes.
		localClusterOwnsOrchestrators: skipNomadSync,
	}

	var ownership atomic.Bool
	ownership.Store(ownershipEnabled)
	var schedulerTarget string
	storeOpts := []sandbox.Option{sandbox.WithReservationOwnership(ownership.Load)}
	if schedulingConn != nil {
		schedulerTarget = schedulingConn.CanonicalTarget()
		storeOpts = append(storeOpts, sandbox.WithRemoteBackend(remote.NewStorage(schedulingConn), remote.NewReservationStorage(schedulingConn), featureFlags))
	}
	teamSlotSharding := func(ctx context.Context, teamID uuid.UUID) bool {
		return featureFlags.BoolFlag(ctx, featureflags.ValkeyShardedTeamSlotsFlag, featureflags.TeamContext(teamID.String()))
	}
	o.sandboxStore = sandbox.NewStore(
		redisStorage,
		redisreservations.NewReservationStorage(redisClient, redisStorage.Notifier(), redisreservations.WithTeamSlotSharding(teamSlotSharding)),
		sandbox.Callbacks{
			AsyncNewlyCreatedSandbox: o.handleNewlyCreatedSandbox,
			KillOrphanSandbox:        o.killOrphanSandbox,
			EndPoweredOffSandbox: func(ctx context.Context, sbx sandbox.NodeSandbox) {
				o.background.Go(func() { o.endPoweredOffSandbox(ctx, sbx) })
			},
			EndEndedSandbox: o.endEndedSandbox,
			GoTracked:       o.GoTrackedTail,
		},
		storeOpts...,
	)

	o.startup = newStartupGate(clusters.StartupReady(), clusters.LocalInstanceJoined(), o.syncClusterDiscoveredNodes)
	o.startup.start(ctx)

	// Evict old sandboxes
	sandboxEvictor, err := evictor.New(ctx, o.sandboxStore, o.RemoveSandbox, o.featureFlagsClient, meter)
	if err != nil {
		return nil, fmt.Errorf("failed to create sandbox evictor: %w", err)
	}
	// Set before the sync starts, which is the only caller of
	// endPoweredOffSandbox.
	o.sandboxEvictor = sandboxEvictor
	backgroundCtx, stopBackground := context.WithCancel(ctx)
	o.stopBackground = stopBackground
	if !ownershipEnabled {
		o.background.Go(func() {
			if err := waitForReservationWriters(backgroundCtx, redisClient, config.PodNamespace, podName, schedulerTarget); err != nil {
				if backgroundCtx.Err() == nil {
					logger.L().Warn(backgroundCtx, "Keeping reservation ownership disabled", zap.Error(err))
				}

				return
			}

			ownership.Store(true)
			logger.L().Info(backgroundCtx, "Enabled reservation ownership")
		})
	}
	o.background.Go(func() {
		readers.Start(backgroundCtx)
		defer readers.Stop(backgroundCtx)
		sandboxEvictor.Start(backgroundCtx)
	})

	teamMetricsObserver, err := metrics.NewTeamObserver(ctx, o.sandboxStore)
	if err != nil {
		logger.L().Error(ctx, "Failed to create team metrics observer", zap.Error(err))

		return nil, fmt.Errorf("failed to create team metrics observer: %w", err)
	}

	o.teamMetricsObserver = teamMetricsObserver

	o.background.Go(func() { o.keepInSync(backgroundCtx, o.sandboxStore, skipNomadSync) })

	if err := o.setupMetrics(tel.MeterProvider); err != nil {
		logger.L().Error(ctx, "Failed to setup metrics", zap.Error(err))

		return nil, fmt.Errorf("failed to setup metrics: %w", err)
	}

	go o.refreshFlagConfig(ctx)

	return &o, nil
}

// StartupReady closes once startup has observed a local node, completed the
// initial cluster registry gate, and projected those snapshots into placement.
func (o *Orchestrator) StartupReady() <-chan struct{} {
	return o.startup.Ready()
}

// TrackWork registers an operation that outlives its caller. It reports false
// once the drain has started, so new work cannot be admitted behind a drain
// that already stopped waiting.
func (o *Orchestrator) TrackWork() (func(), bool) {
	o.drainMu.RLock()
	defer o.drainMu.RUnlock()

	if o.draining {
		return nil, false
	}

	o.work.Add(1)
	o.outstandingWork.Add(1)

	return func() {
		o.outstandingWork.Add(-1)
		o.work.Done()
	}, true
}

// GoTrackedTail runs fn in a background goroutine that is the tail of an
// already-admitted operation (a billing/analytics event, an orphan-sandbox
// kill, a volume cleanup) rather than new work. When the drain has not started
// the goroutine is registered with TrackWork, so Drain waits for it. Once the
// drain has started TrackWork refuses new counts (adding to the WaitGroup after
// Drain called Wait would panic), so fn still runs — untracked, fire-and-forget
// — because dropping it would lose a billing event or leak a sandbox. Callers
// must bind any request-scoped context with context.WithoutCancel before
// calling, since the caller may return first.
func (o *Orchestrator) GoTrackedTail(fn func()) {
	if release, ok := o.TrackWork(); ok {
		go func() {
			defer release()
			fn()
		}()

		return
	}

	go fn()
}

func (o *Orchestrator) OutstandingWork() int64 {
	return o.outstandingWork.Load()
}

// Drain stops admitting tracked work and stops the background loops, and
// waits for what is in flight, bounded by the budget that work stops itself
// at.
func (o *Orchestrator) Drain(ctx context.Context) error {
	o.drainMu.Lock()
	o.draining = true
	o.drainMu.Unlock()

	if o.stopBackground != nil {
		o.stopBackground()
	}

	ctx, cancel := context.WithTimeout(ctx, trackedWorkBound+workDrainGrace)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		o.work.Wait()
		o.background.Wait()
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (o *Orchestrator) Close(ctx context.Context) error {
	var errs []error

	connectedNodes := o.nodes.Items()
	for _, node := range connectedNodes {
		if err := node.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}

	logger.L().Info(ctx, "Shutting down node clients", zap.Int("error_count", len(errs)), zap.Int("node_count", len(connectedNodes)))

	if o.metricsRegistration != nil {
		if err := o.metricsRegistration.Unregister(); err != nil {
			errs = append(errs, fmt.Errorf("failed to unregister metrics: %w", err))
		}
	}

	if o.sandboxCountGaugeRegistration != nil {
		if err := o.sandboxCountGaugeRegistration.Unregister(); err != nil {
			errs = append(errs, fmt.Errorf("failed to unregister sandbox count gauge: %w", err))
		}
	}

	if o.teamMetricsObserver != nil {
		if err := o.teamMetricsObserver.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("failed to close team metrics observer: %w", err))
		}
	}

	if err := o.analytics.Close(); err != nil {
		errs = append(errs, err)
	}

	o.redisStorage.Close(ctx)

	return errors.Join(errs...)
}

// refreshFlagConfig re-reads the BestOfK placement configuration from its
// flags every 30 s.
func (o *Orchestrator) refreshFlagConfig(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.placementAlgorithm.UpdateConfig(getBestOfKConfig(ctx, o.featureFlagsClient, o.scoreHugepages))
		}
	}
}

func getBestOfKConfig(ctx context.Context, featureFlagsClient *featureflags.Client, scoreHugepages bool) placement.BestOfKConfig {
	k := featureFlagsClient.IntFlag(ctx, featureflags.BestOfKSampleSize)

	maxOvercommitPercent := featureFlagsClient.IntFlag(ctx, featureflags.BestOfKMaxOvercommit)

	alphaPercent := featureFlagsClient.IntFlag(ctx, featureflags.BestOfKAlpha)

	// Convert percentage to decimal
	alpha := float64(alphaPercent) / 100.0
	maxOvercommit := float64(maxOvercommitPercent) / 100.0

	return placement.BestOfKConfig{
		R:              maxOvercommit,
		K:              k,
		Alpha:          alpha,
		ScoreHugepages: scoreHugepages,
	}
}
