package redis

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jellydator/ttlcache/v3"
	"github.com/launchdarkly/go-sdk-common/v3/ldcontext"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// TransitionKeyTTL bounds how long a removal owns its transition key. It must
// outlive the longest pause plus its terminal build-status write, or waiters
// read the vanished key as success while the owner is still committing.
const TransitionKeyTTL = 95 * time.Second

const (
	lockTimeout            = time.Minute
	transitionKeyTTL       = TransitionKeyTTL
	transitionResultKeyTTL = 30 * time.Second
	lockRetryMinInterval   = 200 * time.Millisecond
	lockRetryMaxInterval   = time.Second
	lockRetryJitter        = 0.25
	pollInterval           = 1 * time.Second // fallback polling interval; PubSub is the primary notification mechanism

	// orphanGracePeriod is the minimum age a sandbox must have before it can be
	// considered an orphan and killed. This prevents killing sandboxes that are
	// still in the process of being created (store write happens before the VM starts).
	orphanGracePeriod = time.Minute

	// maxConcurrentReconciles caps the orphan-check pipelines in flight. The
	// node sync reconciles every node at once, and unbounded those pipelines
	// fill the client's connection pool on every shard, queueing request-path
	// commands behind them.
	maxConcurrentReconciles = 64

	// globalTeamsRefreshInterval debounces redundant ZADD writes to global:teams
	// for an already-listed team while keeping scores well inside StaleCutoff.
	globalTeamsRefreshInterval  = min(time.Minute, sandboxtypes.StaleCutoff/4)
	globalTeamsDebounceCapacity = 100_000
)

var _ sandboxtypes.Storage = (*Storage)(nil)

type boolFlagClient interface {
	BoolFlag(ctx context.Context, flag featureflags.BoolFlag, contexts ...ldcontext.Context) bool
}

type noopBoolFlagClient struct{}

func (noopBoolFlagClient) BoolFlag(_ context.Context, flag featureflags.BoolFlag, _ ...ldcontext.Context) bool {
	return flag.Fallback()
}

type StorageOption func(*Storage)

// WithFeatureFlags provides the feature flag client used for gradual storage rollouts.
func WithFeatureFlags(ff *featureflags.Client) StorageOption {
	return func(s *Storage) {
		if ff != nil {
			s.featureFlags = ff
		}
	}
}

// WithExpirationReader partitions continuous eviction sweeps by zero-based reader position.
// A single reader, including one-shot callers, scans the entire index.
func WithExpirationReader(position func(context.Context) (index, count int)) StorageOption {
	return func(s *Storage) {
		if position != nil {
			s.readerPosition = position
		}
	}
}

type Storage struct {
	redisClient  redis.UniversalClient
	featureFlags boolFlagClient
	locker       *storageLocker
	subManager   *subscriptionManager
	publisher    *publisher

	reconcileSlots *semaphore.Weighted

	metrics expirationIndexMetrics
	// writeAnomalies counts writes that gave up after their retries, by kind.
	writeAnomalies metric.Int64Counter
	// listGets records the GETs one bulk record read issued.
	listGets metric.Int64Histogram
	// indexHeal counts the healer's repairs of records and index entries,
	// by kind.
	indexHeal metric.Int64Counter
	// heals is the last two index-consistency sweeps' reports, which the
	// census and sweep gauges observe; nil before the first sweep.
	heals atomic.Pointer[healHistory]
	// danglingSince is when the healer first saw each index entry without
	// a record, so it removes one only after a grace period.
	danglingSince map[recordRef]time.Time

	teamIndexListed       *ttlcache.Cache[string, struct{}]
	expirationSweepCursor [globalExpirationBuckets + 1]atomic.Uint32
	readerPosition        func(context.Context) (int, int)

	// faults is the test hook of faults.go; nil in production.
	faults func(faultPoint) error
}

// newTeamIndexListedCache is deliberately never started: Get treats expired
// entries as misses, Set refreshes them in place, and WithCapacity bounds
// memory without spawning an eviction goroutine that could race Close.
func newTeamIndexListedCache(ttl time.Duration) *ttlcache.Cache[string, struct{}] {
	return ttlcache.New(
		ttlcache.WithTTL[string, struct{}](ttl),
		ttlcache.WithDisableTouchOnHit[string, struct{}](),
		ttlcache.WithCapacity[string, struct{}](globalTeamsDebounceCapacity),
	)
}

func (s *Storage) shouldListTeam(teamID string) bool {
	return s.teamIndexListed.Get(teamID) == nil
}

func (s *Storage) markTeamListed(teamID string) {
	s.teamIndexListed.Set(teamID, struct{}{}, ttlcache.DefaultTTL)
}

func (s *Storage) shardedExpirationIndexEnabled(ctx context.Context) bool {
	return s.featureFlags.BoolFlag(ctx, featureflags.ValkeyShardedExpirationIndexFlag)
}

func (s *Storage) expirationWriteKey(ctx context.Context, sandboxID string) string {
	if s.shardedExpirationIndexEnabled(ctx) {
		return ExpirationSetKey(sandboxID)
	}

	return globalExpirationSet
}

// expirationIndexMetrics observes global expiration index consistency.
// indexHealed is the primary alert signal: healthy steady state is zero.
type expirationIndexMetrics struct {
	indexHealed   metric.Int64Counter
	indexRescored metric.Int64Counter
	indexDeferred metric.Int64Counter

	indexSwept         metric.Int64Counter
	sweptOrphan        metric.MeasurementOption
	sweptDeadExecution metric.MeasurementOption
	sweptInvalid       metric.MeasurementOption
}

const sweptReasonAttr = "reason"

func newExpirationIndexMetrics(meter metric.Meter) (expirationIndexMetrics, error) {
	healed, err := telemetry.GetCounter(meter, telemetry.ApiRedisStorageExpirationIndexHealed)
	if err != nil {
		return expirationIndexMetrics{}, fmt.Errorf("expiration index healed counter: %w", err)
	}

	rescored, err := telemetry.GetCounter(meter, telemetry.ApiRedisStorageExpirationIndexRescored)
	if err != nil {
		return expirationIndexMetrics{}, fmt.Errorf("expiration index rescored counter: %w", err)
	}

	deferred, err := telemetry.GetCounter(meter, telemetry.ApiRedisStorageExpirationIndexDeferred)
	if err != nil {
		return expirationIndexMetrics{}, fmt.Errorf("expiration index deferred counter: %w", err)
	}

	swept, err := telemetry.GetCounter(meter, telemetry.ApiRedisStorageExpirationIndexSwept)
	if err != nil {
		return expirationIndexMetrics{}, fmt.Errorf("expiration index swept counter: %w", err)
	}

	return expirationIndexMetrics{
		indexHealed:        healed,
		indexRescored:      rescored,
		indexDeferred:      deferred,
		indexSwept:         swept,
		sweptOrphan:        metric.WithAttributeSet(attribute.NewSet(attribute.String(sweptReasonAttr, "orphan"))),
		sweptDeadExecution: metric.WithAttributeSet(attribute.NewSet(attribute.String(sweptReasonAttr, "dead_execution"))),
		sweptInvalid:       metric.WithAttributeSet(attribute.NewSet(attribute.String(sweptReasonAttr, "invalid"))),
	}, nil
}

// Write anomaly kinds, the metric's kind attribute: a record left after its
// index entry was removed, when its delete kept failing,
// which the healer deletes once it is stale; a record written without its
// index entry, which the healer indexes once it is older than the grace
// period; a record write that failed and whose cleanup failed too, so a
// record of a killed VM may remain until the evictor removes it.
const (
	writeAnomalyKindAttr            = "kind"
	writeAnomalyRemoveStranded      = "remove_stranded"
	writeAnomalyAddUnindexed        = "add_unindexed"
	writeAnomalyAddWriteUnconfirmed = "add_write_unconfirmed"
)

// countWriteAnomaly records a write that gave up after its retries.
func (s *Storage) countWriteAnomaly(ctx context.Context, kind string) {
	s.writeAnomalies.Add(ctx, 1, metric.WithAttributes(attribute.String(writeAnomalyKindAttr, kind)))
}

const meterScope = "github.com/e2b-dev/infra/packages/api/internal/sandbox/storage/redis"

func NewStorage(
	redisClient redis.UniversalClient,
	meterProvider metric.MeterProvider,
	opts ...StorageOption,
) (*Storage, error) {
	meter := meterProvider.Meter(meterScope)

	subManager := newSubscriptionManager(redisClient, globalStorageNotifyChannel)
	pub, err := newPublisher(redisClient, globalStorageNotifyChannel, meter)
	if err != nil {
		return nil, fmt.Errorf("failed to create publisher: %w", err)
	}

	metrics, err := newExpirationIndexMetrics(meter)
	if err != nil {
		return nil, fmt.Errorf("failed to create expiration index metrics: %w", err)
	}

	// A misnamed instrument panics at construction, as the package-level
	// instruments do.
	s := &Storage{
		redisClient:     redisClient,
		featureFlags:    noopBoolFlagClient{},
		readerPosition:  func(context.Context) (int, int) { return 0, 1 },
		locker:          newStorageLocker(redisClient, subManager, pub),
		subManager:      subManager,
		publisher:       pub,
		reconcileSlots:  semaphore.NewWeighted(maxConcurrentReconciles),
		metrics:         metrics,
		writeAnomalies:  utils.Must(telemetry.GetCounter(meter, telemetry.ApiRedisStorageWriteAnomalies)),
		listGets:        utils.Must(telemetry.GetHistogram(meter, telemetry.ApiRedisStorageListGets)),
		indexHeal:       utils.Must(telemetry.GetCounter(meter, telemetry.ApiRedisStorageIndexHeal)),
		teamIndexListed: newTeamIndexListedCache(globalTeamsRefreshInterval),
	}
	for _, opt := range opts {
		opt(s)
	}

	// The census and the repairs of the last sweep, and the repairs of the
	// one before it; nothing before the first sweep.
	recordsForm := utils.Must(telemetry.GetGaugeInt(meter, telemetry.ApiRedisStorageRecordsForm))
	censusComplete := utils.Must(telemetry.GetGaugeInt(meter, telemetry.ApiRedisStorageCensusComplete))
	lastSweep := utils.Must(telemetry.GetGaugeInt(meter, telemetry.ApiRedisStorageIndexHealLastSweep))
	previousSweep := utils.Must(telemetry.GetGaugeInt(meter, telemetry.ApiRedisStorageIndexHealPreviousSweep))
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		heals := s.heals.Load()
		if heals == nil {
			return nil
		}
		report := heals.last
		o.ObserveInt64(recordsForm, int64(report.Records), metric.WithAttributes(attribute.String(recordsFormAttr, "sandbox")))
		var complete int64
		if report.Complete {
			complete = 1
		}
		o.ObserveInt64(censusComplete, complete)
		observeRepairs(o, lastSweep, report)
		if heals.previous != nil {
			observeRepairs(o, previousSweep, *heals.previous)
		}

		return nil
	}, recordsForm, censusComplete, lastSweep, previousSweep)
	if err != nil {
		return nil, fmt.Errorf("failed to register healer gauges: %w", err)
	}

	return s, nil
}

// observeRepairs observes a sweep's repairs on gauge, by kind.
func observeRepairs(o metric.Observer, gauge metric.Int64ObservableGauge, report healReport) {
	observe := func(kind healKind, repairs int) {
		o.ObserveInt64(gauge, int64(repairs), metric.WithAttributes(attribute.String(indexHealKindAttr, string(kind))))
	}
	observe(healReadded, report.Readded)
	observe(healRemoved, report.Removed)
	observe(healDeletedStale, report.DeletedStale)
}

// Start writes the scheme marker, subscribes to the global PubSub channel
// and launches the publish worker and the healer. Blocks until the context
// is cancelled or Close is called.
func (s *Storage) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	s.initCounters(ctx)
	s.markScheme(ctx)

	pubDone := make(chan struct{})
	go func() {
		defer close(pubDone)
		s.publisher.run(ctx)
	}()

	go s.startHealer(ctx)

	s.subManager.start(ctx)
	<-pubDone
}

// markScheme writes the scheme marker unless it is there. Its absence means
// no release that reads sandbox-form records has run on this store, and a
// replica of an older one kills every such record's sandbox as an orphan; a
// fresh store has nothing to lose, so this warns and goes on.
func (s *Storage) markScheme(ctx context.Context) {
	absent, err := s.redisClient.SetNX(ctx, SchemeMarkerKey, SchemeMinRelease, 0).Result()
	switch {
	case err != nil:
		logger.L().Warn(ctx, "Failed to write the sandbox store scheme marker", zap.Error(err))
	case absent:
		logger.L().Warn(ctx, "Sandbox store scheme marker was absent: no release that reads sandbox-form records had started on this store, and a replica of an older one kills their sandboxes as orphans")
	}
}

// initCounters records every kind of the errors, write anomaly and index
// heal counters at zero, so a kind's first event moves a series the alert
// rules already see instead of starting one they would count whole.
func (s *Storage) initCounters(ctx context.Context) {
	for _, kind := range []string{errorKindCrossSlot, errorKindMovedExhausted, errorKindTryAgain, errorKindOther} {
		defaultErrors.Add(ctx, 0, metric.WithAttributes(attribute.String(errorKindAttr, kind)))
	}
	for _, kind := range []string{writeAnomalyRemoveStranded, writeAnomalyAddUnindexed, writeAnomalyAddWriteUnconfirmed} {
		s.writeAnomalies.Add(ctx, 0, metric.WithAttributes(attribute.String(writeAnomalyKindAttr, kind)))
	}
	for _, kind := range healKinds {
		s.indexHeal.Add(ctx, 0, metric.WithAttributes(attribute.String(indexHealKindAttr, string(kind))))
	}
}

// Close shuts down the subscription manager and the publish worker.
func (s *Storage) Close(ctx context.Context) {
	s.subManager.close()
	s.publisher.close(ctx)
	s.teamIndexListed.DeleteAll()
}

// Reconcile returns a list of sandboxes that are considered orphans on the current node.
func (s *Storage) Reconcile(ctx context.Context, sbxs []sandboxtypes.NodeSandbox, nodeID string) []sandboxtypes.NodeSandbox {
	if len(sbxs) == 0 {
		return nil
	}

	now := time.Now()

	// Filter out sandboxes that are too young to be considered orphans.
	refs := make([]recordRef, 0, len(sbxs))
	candidates := make(map[recordRef]sandboxtypes.NodeSandbox, len(sbxs))
	for _, sbx := range sbxs {
		if now.Sub(sbx.StartTime) < orphanGracePeriod {
			continue
		}

		ref := recordRef{TeamID: sbx.TeamID.String(), SandboxID: sbx.SandboxID}
		refs = append(refs, ref)
		candidates[ref] = sbx
	}
	if len(refs) == 0 {
		return nil
	}

	// Read the records in chunks of sandboxScanBatchSize, so every pipeline's
	// work and reply size stay bounded.
	var orphans []sandboxtypes.NodeSandbox
	for start := 0; start < len(refs); start += sandboxScanBatchSize {
		chunk := refs[start:min(start+sandboxScanBatchSize, len(refs))]

		if err := s.reconcileSlots.Acquire(ctx, 1); err != nil {
			logger.L().Error(ctx, "Gave up waiting to run the orphan sync, skipping",
				zap.Error(err),
				logger.WithNodeID(nodeID),
			)

			return nil
		}
		_, absent, err := s.fetchRecords(ctx, chunk)
		s.reconcileSlots.Release(1)
		if err != nil {
			// Read error — skip the whole node to avoid mass kills.
			logger.L().Error(ctx, "Redis pipeline error during orphan sync, skipping",
				zap.Error(err),
				logger.WithNodeID(nodeID),
			)

			return nil
		}

		for _, ref := range absent {
			sbx := candidates[ref]
			logger.L().Warn(ctx, "Killing orphaned sandbox not found in store",
				logger.WithSandboxID(sbx.SandboxID),
				logger.WithNodeID(nodeID),
			)

			orphans = append(orphans, sbx)
		}
	}

	return orphans
}
