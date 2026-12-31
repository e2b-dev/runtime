//go:build linux

package server

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jellydator/ttlcache/v3"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/limit"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	catalog "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-catalog"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Matches the template cache TTL so entries live as long as the
// templates they refer to and are cleaned up automatically.
const uploadedBuildsTTL = 1 * time.Hour

// startingSandboxesLimitRefreshInterval is how often we re-read the
// MaxStartingInstancesPerNode feature flag and resize the semaphore.
const startingSandboxesLimitRefreshInterval = 30 * time.Second

// nodeLimitsRefreshInterval is how often we re-read the node's sandbox
// limit and its checkpoint receive budget.
const nodeLimitsRefreshInterval = 30 * time.Second

// checkpointReceiveLowMiBps is the receive budget below which a node warns
// as it applies the rate. A chunk fetch has 60 s for its 4 MiB, and at this
// rate sixteen concurrent fetches, a guess at a busy guest, take 4 s each.
// Concurrent fetches per guest are not measured yet.
const checkpointReceiveLowMiBps = 16

// uploadDrainLogInterval is how often Close logs progress while waiting for
// in-flight snapshot uploads to finish during shutdown.
const uploadDrainLogInterval = 10 * time.Second

// sandboxDrainPollInterval is how often the graceful sandbox drain re-checks
// the live sandbox count during shutdown.
const sandboxDrainPollInterval = 5 * time.Second

// sandboxDrainLogInterval backs off how often the graceful sandbox drain logs
// progress so a long-lived node draining for hours does not spam the logs.
func sandboxDrainLogInterval(elapsed time.Duration) time.Duration {
	switch {
	case elapsed < time.Minute:
		return 5 * time.Second
	case elapsed < time.Hour:
		return time.Minute
	default:
		return 15 * time.Minute
	}
}

type Server struct {
	orchestrator.UnimplementedSandboxServiceServer
	orchestrator.UnimplementedChunkServiceServer
	storagepb.UnimplementedSandboxStorageServiceServer

	config         cfg.Config
	sandboxFactory *sandbox.Factory
	// pauseReplyMargin overrides defaultPauseReplyMargin when positive (tests).
	pauseReplyMargin time.Duration
	// pauseCaptureBudget overrides defaultPauseCaptureBudget when positive (tests).
	pauseCaptureBudget time.Duration
	info               *service.ServiceInfo
	networkPool        network.PoolInterface
	templateCache      *template.Cache
	devicePool         *nbd.DevicePool
	persistence        storage.StorageProvider
	featureFlags       *featureflags.Client
	sbxEventsService   *events.EventsService
	startingSandboxes  *utils.AdjustableSemaphore
	peerRegistry       peerclient.Registry
	uploadedBuilds     *ttlcache.Cache[string, struct{}]
	uploads            *sandbox.Uploads

	// buildDisk is the filesystem holding the build directory, as the pause
	// disk admission sees it (pause_disk_admission.go).
	buildDisk *buildDisk

	// hugePages is nil when the node's host metrics are not wired in.
	hugePages *hugePageAdmission

	sandboxCreateDuration     metric.Int64Histogram
	startGateWaitDuration     metric.Int64Histogram
	sandboxExecutionDuration  metric.Int64Histogram
	sandboxPauseDuration      metric.Int64Histogram
	sandboxKilledCounter      metric.Int64Counter
	sandboxCrashedCounter     metric.Int64Counter
	guestRebootsCounter       metric.Int64Counter
	memoryHotplugRefused      metric.Int64Counter
	hugePagesRefused          metric.Int64Counter
	pluggedAboveRequested     metric.Int64Counter
	guestRebootDuration       metric.Int64Histogram
	sandboxCheckpointCounter  metric.Int64Counter
	sandboxCheckpointDuration metric.Int64Histogram
	uploadFailedCounter       metric.Int64Counter
	uploadJournalCounter      metric.Int64Counter
	envdUpgradeAttempts       metric.Int64Counter
	envdUpgradeGated          metric.Int64Counter
	envdUpgradeHandover       metric.Int64Counter
	envdUpgradeDuration       metric.Int64Histogram
	envdUpgradePhaseDuration  metric.Int64Histogram

	pauseAdmissionCounter      metric.Int64Counter
	pauseAdmissionWaitDuration metric.Int64Histogram

	// uploadsWG tracks in-flight async snapshot uploads so a graceful shutdown
	// can wait for them to finish instead of dropping them. uploadsInFlight is
	// the live count, used to log drain progress during shutdown.
	uploadsWG       sync.WaitGroup
	uploadsInFlight atomic.Int64
	// snapshotWrites lists the snapshots this process may still write to
	// storage (ListSnapshotWrites).
	snapshotWrites snapshotWrites
	// uploadJournal keeps the detached snapshot uploads that have not ended,
	// for the next process of this node to run again. Nil when the node keeps
	// none.
	uploadJournal *sandbox.UploadJournal

	// detachedCheckpoints are the resume-fresh checkpoints past their
	// reservation, by sandbox ID; Delete and Checkpoint consult them while
	// the sandbox is out of the live map.
	detachedCheckpointsMu sync.Mutex
	detachedCheckpoints   map[string]*detachedCheckpoint

	// checkpointOffers are the migration checkpoints this node holds for
	// their targets; checkpointPeers finds the peer a migration checkpoint
	// moves from; checkpointBandwidth bounds checkpoint reads, and
	// checkpointReceiveBandwidth the payload ranges this node receives,
	// set by updateNodeLimits.
	checkpointOffers           *checkpointOffers
	checkpointPeers            peerclient.Resolver
	checkpointBandwidth        *limit.ByteRate
	checkpointReceiveBandwidth *peerclient.CheckpointBandwidth

	// shutdownCtx ends when the server begins to shut down.
	shutdownCtx context.Context //nolint:containedctx // the detached checkpoints watch it with context.AfterFunc
	shutdown    context.CancelFunc
}

type ServiceConfig struct {
	Config           cfg.Config
	Tel              *telemetry.Client
	NetworkPool      network.PoolInterface
	DevicePool       *nbd.DevicePool
	TemplateCache    *template.Cache
	Info             *service.ServiceInfo
	SandboxFactory   *sandbox.Factory
	Persistence      storage.StorageProvider
	FeatureFlags     *featureflags.Client
	SbxEventsService *events.EventsService
	PeerRegistry     peerclient.Registry
	Uploads          *sandbox.Uploads
	// UploadJournal keeps unfinished snapshot uploads across a restart of the
	// node's process, nil for none.
	UploadJournal *sandbox.UploadJournal
	// TemplateStorage says where snapshots are uploaded; a directory on the
	// build filesystem means an upload writes a second copy there.
	TemplateStorage storage.Spec
	// HostMetrics reads the node's hugepage pool for the create admission.
	HostMetrics *metrics.HostMetrics
	// CheckpointPeers finds the peer holding a migration checkpoint, nil when
	// this node has no peer registry.
	CheckpointPeers peerclient.Resolver
}

func New(ctx context.Context, cfg ServiceConfig) (*Server, error) {
	uploadedBuilds := ttlcache.New[string, struct{}](
		ttlcache.WithTTL[string, struct{}](uploadedBuildsTTL),
	)
	go uploadedBuilds.Start()

	startingLimit := cfg.FeatureFlags.IntFlag(ctx, featureflags.MaxStartingInstancesPerNode)
	startingSandboxes, err := utils.NewAdjustableSemaphore(int64(startingLimit))
	if err != nil {
		return nil, fmt.Errorf("failed to create starting sandboxes semaphore: %w", err)
	}

	server := &Server{
		config:            cfg.Config,
		sandboxFactory:    cfg.SandboxFactory,
		info:              cfg.Info,
		networkPool:       cfg.NetworkPool,
		templateCache:     cfg.TemplateCache,
		devicePool:        cfg.DevicePool,
		persistence:       cfg.Persistence,
		featureFlags:      cfg.FeatureFlags,
		sbxEventsService:  cfg.SbxEventsService,
		startingSandboxes: startingSandboxes,
		peerRegistry:      cfg.PeerRegistry,
		uploadedBuilds:    uploadedBuilds,
		uploads:           cfg.Uploads,
		uploadJournal:     cfg.UploadJournal,

		detachedCheckpoints: map[string]*detachedCheckpoint{},

		checkpointOffers:           newCheckpointOffers(),
		checkpointPeers:            cfg.CheckpointPeers,
		checkpointBandwidth:        newCheckpointBandwidth(),
		checkpointReceiveBandwidth: peerclient.NewCheckpointBandwidth(),

		buildDisk: newBuildDisk(cfg.Config.DefaultCacheDir, cfg.TemplateStorage),
	}
	if cfg.HostMetrics != nil {
		server.hugePages = &hugePageAdmission{read: cfg.HostMetrics.GetMemoryMetrics}
	}
	server.shutdownCtx, server.shutdown = context.WithCancel(context.Background())
	server.refreshCheckpointBandwidth(ctx)
	server.updateNodeLimits(ctx)
	logger.L().Info(ctx, "node limits",
		zap.Int("max_starting_sandboxes", startingLimit),
		zap.Int64("max_sandboxes", server.info.MaxSandboxes.Load()),
		zap.Int("reused_network_slots", cfg.Config.NetworkConfig.ReusedPoolSize()))

	meter := cfg.Tel.MeterProvider.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/server")

	sandboxCreateDuration, err := telemetry.GetHistogram(meter, telemetry.OrchestratorSandboxCreateDurationName)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox create duration histogram: %w", err)
	}
	server.sandboxCreateDuration = sandboxCreateDuration

	startGateWaitDuration, err := telemetry.GetHistogram(meter, telemetry.OrchestratorSandboxStartGateWaitDurationName)
	if err != nil {
		return nil, fmt.Errorf("failed to register start gate wait duration histogram: %w", err)
	}
	server.startGateWaitDuration = startGateWaitDuration

	sandboxExecutionDuration, err := telemetry.GetHistogram(meter, telemetry.OrchestratorSandboxExecutionDurationName)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox execution duration histogram: %w", err)
	}
	server.sandboxExecutionDuration = sandboxExecutionDuration

	sandboxPauseDuration, err := telemetry.GetHistogram(meter, telemetry.PauseDurationHistogramName)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox pause duration histogram: %w", err)
	}
	server.sandboxPauseDuration = sandboxPauseDuration

	sandboxKilledCounter, err := telemetry.GetCounter(meter, telemetry.OrchestratorSandboxKilledCounterName)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox kills counter: %w", err)
	}
	server.sandboxKilledCounter = sandboxKilledCounter

	sandboxCrashedCounter, err := telemetry.GetCounter(meter, telemetry.OrchestratorSandboxCrashedCounterName)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox crashes counter: %w", err)
	}
	server.sandboxCrashedCounter = sandboxCrashedCounter

	guestRebootsCounter, err := telemetry.GetCounter(meter, telemetry.OrchestratorSandboxGuestRebootsCounterName)
	if err != nil {
		return nil, fmt.Errorf("failed to register guest reboots counter: %w", err)
	}
	server.guestRebootsCounter = guestRebootsCounter

	memoryHotplugRefused, err := telemetry.GetCounter(meter, telemetry.SandboxMemoryHotplugRefused)
	if err != nil {
		return nil, fmt.Errorf("failed to register memory hotplug refusals counter: %w", err)
	}
	server.memoryHotplugRefused = memoryHotplugRefused
	hugePagesRefused, err := telemetry.GetCounter(meter, telemetry.SandboxHugePagesRefused)
	if err != nil {
		return nil, fmt.Errorf("failed to register hugepage refusals counter: %w", err)
	}
	server.hugePagesRefused = hugePagesRefused
	pluggedAboveRequested, err := telemetry.GetCounter(meter, telemetry.SandboxMemoryHotplugPluggedAboveRequested)
	if err != nil {
		return nil, fmt.Errorf("failed to register the plugged-above-requested counter: %w", err)
	}
	server.pluggedAboveRequested = pluggedAboveRequested

	guestRebootDuration, err := telemetry.GetHistogram(meter, telemetry.GuestRebootDurationHistogramName)
	if err != nil {
		return nil, fmt.Errorf("failed to register guest reboot duration histogram: %w", err)
	}
	server.guestRebootDuration = guestRebootDuration

	sandboxCheckpointCounter, err := telemetry.GetCounter(meter, telemetry.OrchestratorSandboxCheckpointCounterName)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox checkpoint counter: %w", err)
	}
	server.sandboxCheckpointCounter = sandboxCheckpointCounter

	sandboxCheckpointDuration, err := telemetry.GetHistogram(meter, telemetry.CheckpointDurationName)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox checkpoint duration histogram: %w", err)
	}
	server.sandboxCheckpointDuration = sandboxCheckpointDuration

	pauseAdmissionCounter, err := telemetry.GetCounter(meter, telemetry.OrchestratorSandboxPauseAdmissionCounterName)
	if err != nil {
		return nil, fmt.Errorf("failed to register pause admission counter: %w", err)
	}
	server.pauseAdmissionCounter = pauseAdmissionCounter

	pauseAdmissionWaitDuration, err := telemetry.GetHistogram(meter, telemetry.OrchestratorSandboxPauseAdmissionWaitDurationName)
	if err != nil {
		return nil, fmt.Errorf("failed to register pause admission wait duration histogram: %w", err)
	}
	server.pauseAdmissionWaitDuration = pauseAdmissionWaitDuration

	uploadFailedCounter, err := telemetry.GetCounter(meter, telemetry.OrchestratorSnapshotUploadFailedCounterName)
	if err != nil {
		return nil, fmt.Errorf("failed to register snapshot upload failed counter: %w", err)
	}
	server.uploadFailedCounter = uploadFailedCounter

	uploadJournalCounter, err := telemetry.GetCounter(meter, telemetry.OrchestratorSnapshotUploadJournalCounterName)
	if err != nil {
		return nil, fmt.Errorf("failed to register snapshot upload journal counter: %w", err)
	}
	server.uploadJournalCounter = uploadJournalCounter

	envdUpgradeAttempts, err := telemetry.GetCounter(meter, telemetry.OrchestratorEnvdUpgradeAttempts)
	if err != nil {
		return nil, fmt.Errorf("failed to register envd upgrade attempts counter: %w", err)
	}
	server.envdUpgradeAttempts = envdUpgradeAttempts

	envdUpgradeGated, err := telemetry.GetCounter(meter, telemetry.OrchestratorEnvdUpgradeGated)
	if err != nil {
		return nil, fmt.Errorf("failed to register envd upgrade gated counter: %w", err)
	}
	server.envdUpgradeGated = envdUpgradeGated

	envdUpgradeHandover, err := telemetry.GetCounter(meter, telemetry.OrchestratorEnvdUpgradeHandover)
	if err != nil {
		return nil, fmt.Errorf("failed to register envd upgrade handover counter: %w", err)
	}
	server.envdUpgradeHandover = envdUpgradeHandover

	envdUpgradeDuration, err := telemetry.GetHistogram(meter, telemetry.OrchestratorEnvdUpgradeDurationName)
	if err != nil {
		return nil, fmt.Errorf("failed to register envd upgrade duration histogram: %w", err)
	}
	server.envdUpgradeDuration = envdUpgradeDuration

	envdUpgradePhaseDuration, err := telemetry.GetHistogram(meter, telemetry.OrchestratorEnvdUpgradePhaseDurationName)
	if err != nil {
		return nil, fmt.Errorf("failed to register envd upgrade phase duration histogram: %w", err)
	}
	server.envdUpgradePhaseDuration = envdUpgradePhaseDuration

	_, err = telemetry.GetObservableUpDownCounter(meter, telemetry.OrchestratorSandboxCountMeterName, func(_ context.Context, observer metric.Int64Observer) error {
		observer.Observe(int64(server.sandboxFactory.Sandboxes.Count()))

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox count metric: %w", err)
	}
	type sandboxGroup struct {
		teamID string
		mode   catalog.NetworkMode
		byop   bool
	}
	networkModes := []catalog.NetworkMode{catalog.NetworkModeLegacy, catalog.NetworkModeEgressRouter, catalog.NetworkModeFullRouter}
	_, err = telemetry.GetObservableUpDownCounter(meter, telemetry.OrchestratorSandboxNetworkModeCountMeterName, func(_ context.Context, observer metric.Int64Observer) error {
		// Every mode is observed without a project on each collection, so an idle
		// node keeps reporting. A project reports only the modes it runs; once it
		// has none it is no longer observed and the SDK drops its series.
		counts := make(map[sandboxGroup]int64)
		for _, mode := range networkModes {
			counts[sandboxGroup{mode: mode}] = 0
		}
		for _, sbx := range server.sandboxFactory.Sandboxes.Items() {
			group := sandboxGroup{teamID: sbx.Runtime.TeamID, mode: sbx.NetworkMode()}
			// A network update can publish a proxy before it commits or rolls back.
			sbx.ReadCommitted(func(uint64) {
				group.byop = sbx.Config.GetNetworkEgress().GetEgressProxyAddress() != ""
			})
			counts[group]++

			// Report both counts while this project and mode are active. Otherwise
			// a proxy change can leave the old count visible during query lookback.
			group.byop = !group.byop
			if _, seen := counts[group]; !seen {
				counts[group] = 0
			}
		}
		for group, count := range counts {
			observer.Observe(count, metric.WithAttributes(
				telemetry.WithTeamID(group.teamID),
				attribute.String("network_mode", string(group.mode)),
				attribute.Bool("byop", group.byop),
			))
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox network mode count metric: %w", err)
	}

	sandboxLimitGauge, err := telemetry.GetGaugeInt(meter, telemetry.OrchestratorSandboxLimitGaugeName)
	if err != nil {
		return nil, fmt.Errorf("failed to create sandbox limit gauge: %w", err)
	}

	_, err = meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		obs.ObserveInt64(sandboxLimitGauge, server.info.MaxSandboxes.Load())

		return nil
	}, sandboxLimitGauge)
	if err != nil {
		return nil, fmt.Errorf("failed to register sandbox limit gauge: %w", err)
	}

	statusGauge, err := telemetry.GetGaugeInt(meter, telemetry.OrchestratorStatusGaugeName)
	if err != nil {
		return nil, fmt.Errorf("failed to create orchestrator status gauge: %w", err)
	}

	_, err = meter.RegisterCallback(
		func(_ context.Context, obs metric.Observer) error {
			obs.ObserveInt64(statusGauge, 1, metric.WithAttributes(
				attribute.String("status", server.info.Snapshot().Status.String()),
				attribute.String("version", server.info.SourceVersion),
				attribute.String("commit", server.info.SourceCommit),
			))

			return nil
		}, statusGauge)
	if err != nil {
		return nil, fmt.Errorf("failed to register orchestrator status gauge: %w", err)
	}

	cpuAllocatedGauge, err := telemetry.GetGaugeInt(meter, telemetry.OrchestratorCpuAllocatedGaugeName)
	if err != nil {
		return nil, fmt.Errorf("failed to create orchestrator CPU allocated gauge: %w", err)
	}

	memoryAllocatedGauge, err := telemetry.GetGaugeInt(meter, telemetry.OrchestratorMemoryAllocatedGaugeName)
	if err != nil {
		return nil, fmt.Errorf("failed to create orchestrator memory allocated gauge: %w", err)
	}

	diskAllocatedGauge, err := telemetry.GetGaugeInt(meter, telemetry.OrchestratorDiskAllocatedGaugeName)
	if err != nil {
		return nil, fmt.Errorf("failed to create orchestrator disk allocated gauge: %w", err)
	}

	_, err = meter.RegisterCallback(
		func(_ context.Context, obs metric.Observer) error {
			var (
				cpuAllocated    int64
				memoryAllocated int64
				diskAllocated   int64
			)

			for _, item := range server.sandboxFactory.Sandboxes.Items() {
				cpuAllocated += item.Config.Vcpu
				memoryAllocated += item.MemoryMB() * 1024 * 1024
				diskAllocated += item.Config.TotalDiskSizeMB * 1024 * 1024
			}

			obs.ObserveInt64(cpuAllocatedGauge, cpuAllocated)
			obs.ObserveInt64(memoryAllocatedGauge, memoryAllocated)
			obs.ObserveInt64(diskAllocatedGauge, diskAllocated)

			return nil
		}, cpuAllocatedGauge, memoryAllocatedGauge, diskAllocatedGauge)
	if err != nil {
		return nil, fmt.Errorf("failed to register orchestrator sandbox resource gauges: %w", err)
	}

	err = registerGuestMemoryGauge(meter, server.sandboxFactory.Sandboxes.Items)
	if err != nil {
		return nil, err
	}

	if server.hugePages != nil {
		hugePagesFreeGauge, err := telemetry.GetGaugeInt(meter, telemetry.OrchestratorHugePagesFreeGaugeName)
		if err != nil {
			return nil, fmt.Errorf("failed to create free hugepages gauge: %w", err)
		}

		_, err = meter.RegisterCallback(func(ctx context.Context, obs metric.Observer) error {
			if memory, err := server.hugePages.read(ctx); err == nil {
				if free, ok := freeHugePages(memory); ok {
					obs.ObserveInt64(hugePagesFreeGauge, int64(free))
				}
			}

			return nil
		}, hugePagesFreeGauge)
		if err != nil {
			return nil, fmt.Errorf("failed to register free hugepages gauge: %w", err)
		}
	}

	go server.refreshStartingSandboxesLimit(ctx)
	go server.refreshNodeLimits(ctx)

	return server, nil
}

func (s *Server) Close(ctx context.Context) error {
	s.BeginShutdown()

	// Wait for in-flight snapshot uploads to finish so a graceful shutdown
	// doesn't drop a snapshot that is still uploading. ctx is cancelled on a
	// forced stop, in which case we stop waiting and let the process exit.
	uploadsDone := make(chan struct{})
	go func() {
		s.uploadsWG.Wait()
		close(uploadsDone)
	}()

	s.drainUploads(ctx, uploadsDone)

	s.uploadedBuilds.Stop()

	return nil
}

// drainUploads waits for in-flight snapshot uploads to finish, logging progress
// periodically, until they complete or ctx is cancelled (forced stop).
func (s *Server) drainUploads(ctx context.Context, uploadsDone <-chan struct{}) {
	inFlight := s.uploadsInFlight.Load()
	if inFlight == 0 {
		return
	}

	logger.L().Info(ctx, "waiting for in-flight snapshot uploads to finish", zap.Int64("uploads", inFlight))

	ticker := time.NewTicker(uploadDrainLogInterval)
	defer ticker.Stop()

	for {
		select {
		case <-uploadsDone:
			logger.L().Info(ctx, "all in-flight snapshot uploads finished")

			return
		case <-ctx.Done():
			logger.L().Warn(ctx, "shutting down with snapshot uploads still in flight",
				zap.Int64("uploads", s.uploadsInFlight.Load()),
				zap.Error(context.Cause(ctx)),
			)

			return
		case <-ticker.C:
			logger.L().Info(ctx, "still waiting for in-flight snapshot uploads",
				zap.Int64("uploads", s.uploadsInFlight.Load()),
			)
		}
	}
}

// DrainSandboxes waits for the live sandboxes on this node to exit on their own
// during a graceful shutdown, then waits for their lifecycle cleanup to finish.
// Creates are refused by the status gate in Create while the status is not
// Healthy. It returns ctx.Err() if ctx is cancelled before the node empties.
//
// The live count alone is not enough: a resume-fresh checkpoint takes its
// sandbox out of the live map before the resumed one goes in, and a create is
// not live until its VM is up, so the count reads 0 while either is under way.
// Every sandbox operation and lifecycle holds outstanding work for its whole
// run (ServiceInfo.TrackWork), so the node is empty only when both are 0.
func (s *Server) DrainSandboxes(ctx context.Context) error {
	logger.L().Info(ctx, "starting graceful sandbox drain",
		zap.Int("live_sandboxes", s.sandboxFactory.Sandboxes.Count()),
		zap.Int64("outstanding_work", s.info.OutstandingWork()),
	)

	ticker := time.NewTicker(sandboxDrainPollInterval)
	defer ticker.Stop()
	startedAt := time.Now()
	lastLoggedAt := startedAt

	for {
		remaining, work := s.sandboxFactory.Sandboxes.Count(), s.info.OutstandingWork()
		if remaining == 0 && work == 0 {
			logger.L().Info(ctx, "graceful sandbox drain complete", zap.Int("live_sandboxes", remaining))

			return s.waitSandboxLifecycles(ctx)
		}

		select {
		case <-ctx.Done():
			logger.L().Warn(ctx, "graceful sandbox drain timed out",
				zap.Int("remaining_sandboxes", remaining),
				zap.Int64("outstanding_work", work),
				zap.Error(ctx.Err()),
			)

			return ctx.Err()
		case <-ticker.C:
			now := time.Now()
			elapsed := now.Sub(startedAt)
			if now.Sub(lastLoggedAt) >= sandboxDrainLogInterval(elapsed) {
				logger.L().Info(ctx, "waiting for sandbox drain",
					zap.Int("remaining_sandboxes", s.sandboxFactory.Sandboxes.Count()),
					zap.Int64("outstanding_work", s.info.OutstandingWork()),
					zap.Duration("elapsed", elapsed),
				)
				lastLoggedAt = now
			}
		}
	}
}

func (s *Server) waitSandboxLifecycles(ctx context.Context) error {
	return s.sandboxFactory.Sandboxes.WaitLifecycles(ctx)
}

func (s *Server) refreshStartingSandboxesLimit(ctx context.Context) {
	ticker := time.NewTicker(startingSandboxesLimitRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.shutdownCtx.Done():
			return
		case <-ticker.C:
			limit := s.featureFlags.IntFlag(ctx, featureflags.MaxStartingInstancesPerNode)
			if limit <= 0 {
				continue
			}

			if err := s.startingSandboxes.SetLimit(int64(limit)); err != nil {
				logger.L().Error(ctx, "failed to adjust starting sandboxes semaphore",
					zap.Int("limit", limit), zap.Error(err))
			}
		}
	}
}

// updateNodeLimits reads the node's sandbox limit and its checkpoint receive
// budget. Checkpoint reads see the budget at their next range request,
// without a flag lookup of their own.
func (s *Server) updateNodeLimits(ctx context.Context) {
	s.info.MaxSandboxes.Store(int64(s.featureFlags.IntFlag(ctx, featureflags.MaxSandboxesPerNode)))

	mibps, err := s.featureFlags.IntFlagWithError(ctx, featureflags.MigrationCheckpointReceiveMiBps)
	if err != nil {
		logger.L().Warn(ctx, "checkpoint receive budget not updated", zap.Error(err))

		return
	}
	// A larger value would overflow the rate in bytes.
	mibps = min(mibps, math.MaxInt>>20)
	if !s.checkpointReceiveBandwidth.SetBytesPerSecond(mibps << 20) {
		return
	}
	switch {
	case mibps <= 0:
		logger.L().Info(ctx, "checkpoint receive budget turned off")
	case mibps < checkpointReceiveLowMiBps:
		logger.L().Warn(ctx, "checkpoint receive budget is low, chunk fetches may time out",
			zap.Int("receive_mibps", mibps), zap.Int("low_mibps", checkpointReceiveLowMiBps))
	default:
		logger.L().Info(ctx, "checkpoint receive budget changed", zap.Int("receive_mibps", mibps))
	}
}

func (s *Server) refreshNodeLimits(ctx context.Context) {
	ticker := time.NewTicker(nodeLimitsRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.shutdownCtx.Done():
			return
		case <-ticker.C:
			s.updateNodeLimits(ctx)
		}
	}
}
