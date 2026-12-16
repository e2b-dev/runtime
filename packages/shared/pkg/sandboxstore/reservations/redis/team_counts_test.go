package redis

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"golang.org/x/sync/errgroup"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (s *ReservationStorage) cachedTeamCounts(ctx context.Context, teamID string) (teamCountsSnapshot, error) {
	entry, err := s.ensureTeamCountsFresh(ctx, teamID, -1, false)
	if err != nil {
		return teamCountsSnapshot{}, err
	}

	entry.mu.Lock()
	snap := entry.totals()
	entry.mu.Unlock()

	return snap, nil
}

func TestShardedReservations_QuotaExcessAtRefresh(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(ctx))) })
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true }))
	hist, err := telemetry.GetHistogram(provider.Meter("github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"), telemetry.ApiRedisReservationQuotaExcess)
	require.NoError(t, err)
	rs.quotaExcess = hist

	team := uuid.New()
	const limit = defaultMinShardedTeamLimit
	seedShardedIndex(t, client, team, limit+2, "running")
	pending := teamindex.PrefixForLayout(team.String(), "running-0000", teamindex.LayoutSharded).PendingKey()
	require.NoError(t, client.ZAdd(ctx, pending, redis.Z{Score: float64(time.Now().Unix()), Member: "running-0000"}).Err())
	_, err = rs.Reserve(ctx, team, "over-cap", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))
	require.Len(t, data.ScopeMetrics, 1)
	require.Len(t, data.ScopeMetrics[0].Metrics, 1)
	recorded, ok := data.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[int64])
	require.True(t, ok)
	excess := map[string]int64{}
	for _, point := range recorded.DataPoints {
		basis, ok := point.Attributes.Value("basis")
		require.True(t, ok)
		excess[basis.AsString()] = point.Sum
	}
	require.Equal(t, map[string]int64{"charged": 3, "running": 2}, excess)
}

func TestShardedReservations_StalePendingIgnoredByCachedTotal(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	notifier := noopNotifier{}
	rs := NewReservationStorage(client, notifier, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.minShardedLimit = 0

	teamID := uuid.New()
	staleScore := float64(time.Now().Add(-StaleTTL - 5*time.Second).Unix())
	for i := range 10 {
		sbxID := fmt.Sprintf("sbx-stale-%02d", i)
		require.NoError(t, client.ZAdd(ctx, teamindex.PrefixForLayout(teamID.String(), sbxID, teamindex.LayoutSharded).PendingKey(), redis.Z{
			Score:  staleScore,
			Member: sbxID,
		}).Err())
	}
	require.NoError(t, client.ZAdd(ctx, getPendingSetKey(teamID.String()), redis.Z{
		Score:  staleScore,
		Member: "sbx-stale-legacy",
	}).Err())

	reserved, err := rs.Reserve(ctx, teamID, "sbx-fresh-1", testExecutionID, 1)
	require.NoError(t, err)
	assert.True(t, reserved)
}

type blockingReserveHook struct {
	armed      atomic.Bool
	entered    chan struct{}
	continueCh chan struct{}
}

func (h *blockingReserveHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *blockingReserveHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && cmd.Name() == "evalsha" && len(cmd.Args()) > 1 && cmd.Args()[1] == reserveScript.Hash() {
			if h.armed.CompareAndSwap(true, false) {
				close(h.entered)
				<-h.continueCh
			}
		}

		return err
	}
}

func (h *blockingReserveHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestShardedReservations_OverlappingRefreshNeverDoubleCountsDelta(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	require.NoError(t, reserveScript.Load(ctx, client).Err())

	hook := &blockingReserveHook{
		entered:    make(chan struct{}),
		continueCh: make(chan struct{}),
	}
	client.AddHook(hook)

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.minShardedLimit = 0

	teamID := uuid.New()
	const limit = 100

	for i := range 98 {
		reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-epoch-%03d", i), testExecutionID, limit)
		require.NoError(t, err)
		require.True(t, reserved)
	}

	hook.armed.Store(true)
	res99Done := make(chan error, 1)
	go func() {
		reserved, err := rs.Reserve(ctx, teamID, "sbx-epoch-098", testExecutionID, limit)
		if err != nil {
			res99Done <- err

			return
		}
		if !reserved {
			res99Done <- errors.New("expected reserve #99 to succeed")

			return
		}
		res99Done <- nil
	}()

	<-hook.entered

	entry := rs.getTeamCountEntry(teamID.String())
	entry.mu.Lock()
	entry.fetchedAt = time.Now().Add(-time.Second)
	entry.mu.Unlock()

	snap, err := rs.cachedTeamCounts(ctx, teamID.String())
	require.NoError(t, err)
	assert.Equal(t, int64(100), snap.total)

	close(hook.continueCh)
	require.NoError(t, <-res99Done)

	snap, err = rs.cachedTeamCounts(ctx, teamID.String())
	require.NoError(t, err)
	assert.Equal(t, int64(99), snap.total)

	reserved, err := rs.Reserve(ctx, teamID, "sbx-epoch-099", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-epoch-100", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

func waitForReserveHook(t *testing.T, entered <-chan struct{}, done <-chan error) {
	t.Helper()

	select {
	case <-entered:
	case err := <-done:
		require.Failf(t, "A finished before hook fired", "err=%v", err)
	case <-time.After(waitTimeout):
		require.Fail(t, "timed out waiting for A to reach hook")
	}
}

func waitForReconciliation(t *testing.T, entry *teamCountEntry) {
	t.Helper()

	require.Eventually(t, func() bool {
		entry.mu.Lock()
		defer entry.mu.Unlock()

		return entry.inFlightChanged != nil
	}, waitTimeout, time.Millisecond, "B did not start waiting for A")
}

func TestShardedReservations_OverlappingReplyReconcilesAndAdmitsFinalSlot(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		keepDirty bool
	}{
		{name: "clean", keepDirty: false},
		{name: "dirty", keepDirty: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			require.NoError(t, reserveScript.Load(ctx, client).Err())

			hook := &blockingReserveHook{
				entered:    make(chan struct{}),
				continueCh: make(chan struct{}),
			}
			releaseA := sync.OnceFunc(func() { close(hook.continueCh) })
			t.Cleanup(releaseA)
			client.AddHook(hook)

			var rs *ReservationStorage
			teamID := uuid.New()
			var keepDirty atomic.Bool
			if tc.keepDirty {
				client.AddHook(&completionDuringFetchHook{
					onFetch: func(_ context.Context) error {
						if keepDirty.Load() {
							rs.markTeamCountsDirty(teamID.String())
						}

						return nil
					},
				})
			}

			rs = NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
				return true
			}))
			rs.reconcileWaitTimeout = time.Hour

			const limit = 1000
			seedShardedIndex(t, client, teamID, limit-2, "sbx-reconcile-seed-"+tc.name)

			hook.armed.Store(true)
			aDone := make(chan error, 1)
			go func() {
				reserved, err := rs.Reserve(ctx, teamID, "sbx-reconcile-a-"+tc.name, testExecutionID, limit)
				if err == nil && !reserved {
					err = errors.New("expected A to reserve")
				}
				aDone <- err
			}()

			waitForReserveHook(t, hook.entered, aDone)

			entry := rs.getTeamCountEntry(teamID.String())
			entry.mu.Lock()
			entry.fetchedAt = time.Now().Add(-time.Second)
			entry.mu.Unlock()
			if tc.keepDirty {
				keepDirty.Store(true)
			}

			bReserved := make(chan bool, 1)
			bErr := make(chan error, 1)
			go func() {
				ok, err := rs.Reserve(ctx, teamID, "sbx-reconcile-b-"+tc.name, testExecutionID, limit)
				bErr <- err
				bReserved <- ok
			}()

			waitForReconciliation(t, entry)

			select {
			case err := <-bErr:
				require.Failf(t, "B finished before A released", "err=%v", err)
			default:
			}

			keepDirty.Store(false)
			releaseA()
			require.NoError(t, <-aDone)
			require.NoError(t, <-bErr)
			assert.True(t, <-bReserved)

			reserved, err := rs.Reserve(ctx, teamID, "sbx-reconcile-c-"+tc.name, testExecutionID, limit)
			var limitErr *sandboxtypes.LimitExceededError
			require.ErrorAs(t, err, &limitErr)
			assert.False(t, reserved)
		})
	}
}

func TestShardedReservations_ReconciliationRespectsContextCancellation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	require.NoError(t, reserveScript.Load(ctx, client).Err())

	hook := &blockingReserveHook{
		entered:    make(chan struct{}),
		continueCh: make(chan struct{}),
	}
	releaseA := sync.OnceFunc(func() { close(hook.continueCh) })
	t.Cleanup(releaseA)
	client.AddHook(hook)

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.reconcileWaitTimeout = time.Hour

	teamID := uuid.New()
	const limit = 1000
	seedShardedIndex(t, client, teamID, limit-2, "sbx-reccancel-seed")

	hook.armed.Store(true)
	aDone := make(chan error, 1)
	go func() {
		reserved, err := rs.Reserve(ctx, teamID, "sbx-reccancel-a", testExecutionID, limit)
		if err == nil && !reserved {
			err = errors.New("expected A to reserve")
		}
		aDone <- err
	}()

	waitForReserveHook(t, hook.entered, aDone)

	entry := rs.getTeamCountEntry(teamID.String())
	entry.mu.Lock()
	entry.fetchedAt = time.Now().Add(-time.Second)
	entry.mu.Unlock()

	bCtx, bCancel := context.WithCancel(ctx)
	defer bCancel()
	bDone := make(chan error, 1)
	go func() {
		reserved, err := rs.Reserve(bCtx, teamID, "sbx-reccancel-b", testExecutionID, limit)
		if reserved {
			err = errors.New("B reserved despite cancellation")
		}
		bDone <- err
	}()

	waitForReconciliation(t, entry)
	bCancel()
	select {
	case err := <-bDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(waitTimeout):
		require.Fail(t, "B stayed blocked after cancellation")
	}

	releaseA()
	require.NoError(t, <-aDone)
}

func TestShardedReservations_NonOverlappingInFlightRejectsImmediately(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	require.NoError(t, reserveScript.Load(ctx, client).Err())

	hook := &preReserveBlockHook{
		entered:    make(chan struct{}),
		continueCh: make(chan struct{}),
	}
	releaseA := sync.OnceFunc(func() { close(hook.continueCh) })
	t.Cleanup(releaseA)
	client.AddHook(hook)

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	// Keep the snapshot fresh and make any reconciliation outlast the watchdog.
	rs.teamCountCacheTTL = time.Hour
	rs.reconcileWaitTimeout = time.Hour

	teamID := uuid.New()
	const limit = 1000
	seedShardedIndex(t, client, teamID, limit-2, "sbx-nonoverlap-seed")

	first, err := rs.Reserve(ctx, teamID, "sbx-nonoverlap-first", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, first)

	hook.armed.Store(true)
	aDone := make(chan error, 1)
	go func() {
		reserved, rErr := rs.Reserve(ctx, teamID, "sbx-nonoverlap-a", testExecutionID, limit)
		if rErr == nil && !reserved {
			rErr = errors.New("expected A to reserve")
		}
		aDone <- rErr
	}()

	waitForReserveHook(t, hook.entered, aDone)

	bCtx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()
	reserved, err := rs.Reserve(bCtx, teamID, "sbx-nonoverlap-b", testExecutionID, limit)

	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)

	releaseA()
	require.NoError(t, <-aDone)
}

func TestShardedReservations_SinglePodParallelBurstAdmitsExactLimit(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.minShardedLimit = 0

	teamID := uuid.New()
	const limit = 20
	const attempts = 200

	var admitted atomic.Int64
	var rejected atomic.Int64
	start := make(chan struct{})
	var eg errgroup.Group
	for i := range attempts {
		eg.Go(func() error {
			<-start
			reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-exact-burst-%04d", i), testExecutionID, limit)
			if err != nil {
				if _, ok := errors.AsType[*sandboxtypes.LimitExceededError](err); ok {
					rejected.Add(1)

					return nil
				}

				return err
			}
			if reserved {
				admitted.Add(1)
			}

			return nil
		})
	}
	close(start)
	require.NoError(t, eg.Wait())

	assert.Equal(t, int64(limit), admitted.Load())
	assert.Equal(t, int64(attempts-limit), rejected.Load())
}

func TestShardedReservations_CountReadFailureFailsClosed(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		sharded     bool
		markSharded bool
	}{
		{name: "sharded mode fails closed", sharded: true},
		{name: "marked legacy mode fails closed", sharded: false, markSharded: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			teamID := uuid.New()
			if tc.markSharded {
				require.NoError(t, client.Set(ctx, teamindex.ShardedUsedKey(teamID.String()), "1", 0).Err())
			}
			const id = "sbx-fail-closed"
			otherBucket := (teamindex.BucketForSandbox(id) + 1) % teamindex.BucketCount
			broken := teamindex.BucketPrefix(teamID.String(), otherBucket).IndexKey()
			require.NoError(t, client.Set(ctx, broken, "wrong-type", 0).Err())

			rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
				return tc.sharded
			}))
			reserved, err := rs.Reserve(ctx, teamID, id, testExecutionID, defaultMinShardedTeamLimit)
			require.ErrorContains(t, err, "failed to fetch team sandbox total")
			require.ErrorContains(t, err, "WRONGTYPE")
			require.False(t, reserved)

			require.NoError(t, client.Del(ctx, broken).Err())
			reserved, err = rs.Reserve(ctx, teamID, id, testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, reserved)
		})
	}
}

type preReserveBlockHook struct {
	armed      atomic.Bool
	entered    chan struct{}
	continueCh chan struct{}
}

func (h *preReserveBlockHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *preReserveBlockHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "evalsha" && len(cmd.Args()) > 1 && cmd.Args()[1] == reserveScript.Hash() {
			if h.armed.CompareAndSwap(true, false) {
				close(h.entered)
				<-h.continueCh
			}
		}

		return next(ctx, cmd)
	}
}

func (h *preReserveBlockHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestShardedReservations_InFlightPreservedAcrossCacheRefresh(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	require.NoError(t, reserveScript.Load(ctx, client).Err())

	hook := &preReserveBlockHook{
		entered:    make(chan struct{}),
		continueCh: make(chan struct{}),
	}
	client.AddHook(hook)

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.teamCountCacheTTL = 30 * time.Millisecond

	teamID := uuid.New()
	const limit = 1600
	seedShardedIndex(t, client, teamID, limit-1, "sbx-inflight-seed")

	hook.armed.Store(true)
	s0Reserved := make(chan bool, 1)
	s0Err := make(chan error, 1)
	go func() {
		ok, err := rs.Reserve(ctx, teamID, "sbx-inflight-0", testExecutionID, limit)
		s0Err <- err
		s0Reserved <- ok
	}()

	<-hook.entered
	time.Sleep(50 * time.Millisecond)

	reserved, err := rs.Reserve(ctx, teamID, "sbx-inflight-1", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)

	close(hook.continueCh)
	require.NoError(t, <-s0Err)
	assert.True(t, <-s0Reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-inflight-2", testExecutionID, limit)
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

func TestShardedReservations_DoubleReleaseDoesNotUnderCount(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	const limit = 1600
	seedShardedIndex(t, client, teamID, limit-2, "sbx-dblrel-seed")

	reserved, err := rs.Reserve(ctx, teamID, "sbx-dblrel-0", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-dblrel-1", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	require.NoError(t, rs.Release(ctx, teamID, "sbx-dblrel-1", testExecutionID))
	require.NoError(t, rs.Release(ctx, teamID, "sbx-dblrel-1", testExecutionID))

	reserved, err = rs.Reserve(ctx, teamID, "sbx-dblrel-2", testExecutionID, limit)
	require.NoError(t, err)
	assert.True(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-dblrel-3", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

func TestShardedReservations_FailedFinishStartAllowsImmediateRetryAtCap(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	const limit = 1600
	seedShardedIndex(t, client, teamID, limit-1, "sbx-retrycap-seed")

	reserved, err := rs.Reserve(ctx, teamID, "sbx-retrycap-0", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	require.NoError(t, rs.FinishStart(ctx, teamID, "sbx-retrycap-0", testExecutionID, []byte(`{"error":"failed"}`)))

	reserved, err = rs.Reserve(ctx, teamID, "sbx-retrycap-0", "retry", limit)
	require.NoError(t, err)
	assert.True(t, reserved)
}

type symmetricRefreshRaceHook struct {
	blockReserve  atomic.Bool
	reservePaused chan struct{}
	resumeReserve chan struct{}

	blockFetch  atomic.Bool
	fetchPaused chan struct{}
	resumeFetch chan struct{}
}

func (h *symmetricRefreshRaceHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *symmetricRefreshRaceHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "evalsha" && len(cmd.Args()) > 1 && cmd.Args()[1] == reserveScript.Hash() {
			if h.blockReserve.CompareAndSwap(true, false) {
				close(h.reservePaused)
				<-h.resumeReserve
			}
		}

		return next(ctx, cmd)
	}
}

func (h *symmetricRefreshRaceHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		if err == nil && len(cmds) > 1 && cmds[0].Name() == "scard" {
			if h.blockFetch.CompareAndSwap(true, false) {
				close(h.fetchPaused)
				<-h.resumeFetch
			}
		}

		return err
	}
}

func TestShardedReservations_StaleRefreshDiscardedWhenReserveCompletesDuringFetch(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	require.NoError(t, reserveScript.Load(ctx, client).Err())

	hook := &symmetricRefreshRaceHook{
		reservePaused: make(chan struct{}),
		resumeReserve: make(chan struct{}),
		fetchPaused:   make(chan struct{}),
		resumeFetch:   make(chan struct{}),
	}
	client.AddHook(hook)

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.teamCountCacheTTL = 30 * time.Millisecond

	teamID := uuid.New()
	const limit = 1600
	seedShardedIndex(t, client, teamID, limit-1, "sbx-sym-seed")

	_, err := rs.cachedTeamCounts(ctx, teamID.String())
	require.NoError(t, err)

	hook.blockReserve.Store(true)
	aReserved := make(chan bool, 1)
	aErr := make(chan error, 1)
	go func() {
		ok, err := rs.Reserve(ctx, teamID, "sbx-sym-a", testExecutionID, limit)
		aErr <- err
		aReserved <- ok
	}()

	<-hook.reservePaused
	time.Sleep(50 * time.Millisecond)

	hook.blockFetch.Store(true)
	bReserved := make(chan bool, 1)
	bErr := make(chan error, 1)
	go func() {
		ok, err := rs.Reserve(ctx, teamID, "sbx-sym-b", testExecutionID, limit)
		bErr <- err
		bReserved <- ok
	}()

	<-hook.fetchPaused

	close(hook.resumeReserve)
	require.NoError(t, <-aErr)
	assert.True(t, <-aReserved)

	close(hook.resumeFetch)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, <-bErr, &limitErr)
	assert.False(t, <-bReserved)

	reserved, err := rs.Reserve(ctx, teamID, "sbx-sym-c", testExecutionID, limit)
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

type completionDuringFetchHook struct {
	onFetch func(ctx context.Context) error
}

func (h *completionDuringFetchHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *completionDuringFetchHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return next
}

func (h *completionDuringFetchHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		if err == nil && len(cmds) > 1 && cmds[0].Name() == "scard" && h.onFetch != nil {
			if hookErr := h.onFetch(ctx); hookErr != nil {
				return hookErr
			}
		}

		return err
	}
}

func TestShardedReservations_RefreshUnderSustainedCompletionsNeverRejectsBelowCap(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)

	var rs *ReservationStorage
	teamID := uuid.New()
	pendingIDs := []string{"sbx-comp-p1", "sbx-comp-p2"}
	var armed atomic.Bool
	var nextPending atomic.Int32

	client.AddHook(&completionDuringFetchHook{
		onFetch: func(ctx context.Context) error {
			if !armed.Load() {
				return nil
			}
			idx := int(nextPending.Add(1) - 1)
			if idx < len(pendingIDs) {
				return rs.FinishStart(ctx, teamID, pendingIDs[idx], testExecutionID, []byte(`{"error":"failed mid-fetch"}`))
			}

			return nil
		},
	})

	rs = NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	const limit = 1600
	seedShardedIndex(t, client, teamID, limit-3, "sbx-comp-seed")

	for _, id := range []string{"sbx-comp-p0", "sbx-comp-p1", "sbx-comp-p2"} {
		reserved, err := rs.Reserve(ctx, teamID, id, testExecutionID, limit)
		require.NoError(t, err)
		require.True(t, reserved)
	}

	require.NoError(t, rs.FinishStart(ctx, teamID, "sbx-comp-p0", testExecutionID, []byte(`{"error":"failed"}`)))
	armed.Store(true)

	reserved, err := rs.Reserve(ctx, teamID, "sbx-comp-new", testExecutionID, limit)
	require.NoError(t, err)
	assert.True(t, reserved)
	assert.GreaterOrEqual(t, nextPending.Load(), int32(1))
}

func TestShardedReservations_DirtyAtCapAfterRetriesReturnsLimitExceeded(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)

	var rs *ReservationStorage
	teamID := uuid.New()
	var armed atomic.Bool

	client.AddHook(&completionDuringFetchHook{
		onFetch: func(_ context.Context) error {
			if armed.Load() {
				rs.markTeamCountsDirty(teamID.String())
			}

			return nil
		},
	})

	rs = NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	const limit = 1600
	seedShardedIndex(t, client, teamID, limit, "sbx-dirtycap-seed")

	_, err := rs.cachedTeamCounts(ctx, teamID.String())
	require.NoError(t, err)

	rs.markTeamCountsDirty(teamID.String())
	armed.Store(true)

	reserved, err := rs.Reserve(ctx, teamID, "sbx-dirtycap-over", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

type cancelFetchHook struct {
	held       chan struct{}
	release    chan struct{}
	holdOnce   sync.Once
	reserveRan atomic.Bool
}

func (h *cancelFetchHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *cancelFetchHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "evalsha" && len(cmd.Args()) > 1 && cmd.Args()[1] == reserveScript.Hash() {
			h.reserveRan.Store(true)
		}

		return next(ctx, cmd)
	}
}

func (h *cancelFetchHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) > 1 && cmds[0].Name() == "scard" {
			h.holdOnce.Do(func() { close(h.held) })
			<-h.release
		}

		return next(ctx, cmds)
	}
}

func TestShardedReservations_CanceledContextUnblocksDuringCountFetch(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	require.NoError(t, reserveScript.Load(ctx, client).Err())

	hook := &cancelFetchHook{
		held:    make(chan struct{}),
		release: make(chan struct{}),
	}
	t.Cleanup(func() { close(hook.release) })
	client.AddHook(hook)

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	resErr := make(chan error, 1)
	resOK := make(chan bool, 1)
	go func() {
		ok, err := rs.Reserve(cancelCtx, uuid.New(), "sbx-ctx-cancel", testExecutionID, 1600)
		resErr <- err
		resOK <- ok
	}()

	waitForReserveHook(t, hook.held, resErr)
	cancel()

	select {
	case err := <-resErr:
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, <-resOK)
	case <-time.After(waitTimeout):
		require.Fail(t, "Reserve stayed blocked past caller context cancellation")
	}
	assert.False(t, hook.reserveRan.Load())
}

type contendedDrainHook struct {
	mu          sync.Mutex
	holds       map[string]struct{ paused, release chan struct{} }
	armedFetch  atomic.Bool
	fetchPaused chan struct{}
	resumeFetch chan struct{}
}

func (h *contendedDrainHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *contendedDrainHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if cmd.Name() == "evalsha" && len(args) > 2 && args[1] == reserveScript.Hash() {
			n, ok := args[2].(int)
			if !ok || len(args) <= 3+n {
				return next(ctx, cmd)
			}
			if sbxID, ok := args[3+n].(string); ok {
				h.mu.Lock()
				gate, found := h.holds[sbxID]
				delete(h.holds, sbxID)
				h.mu.Unlock()
				if found {
					close(gate.paused)
					<-gate.release
				}
			}
		}

		return next(ctx, cmd)
	}
}

func (h *contendedDrainHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		if err == nil && len(cmds) > 1 && cmds[0].Name() == "scard" {
			if h.armedFetch.CompareAndSwap(true, false) {
				close(h.fetchPaused)
				<-h.resumeFetch
			}
		}

		return err
	}
}

type drainWaitContext struct {
	context.Context //nolint:containedctx // This test context signals when admission waits for a drain.

	waiting func()
}

func (c drainWaitContext) Done() <-chan struct{} {
	c.waiting()

	return c.Context.Done()
}

func TestShardedReservations_ContendedRefreshDrainsAndMakesProgress(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	require.NoError(t, reserveScript.Load(ctx, client).Err())

	aPaused, aRelease := make(chan struct{}), make(chan struct{})
	bPaused, bRelease := make(chan struct{}), make(chan struct{})
	hook := &contendedDrainHook{
		holds: map[string]struct{ paused, release chan struct{} }{
			"sbx-drain-a": {paused: aPaused, release: aRelease},
			"sbx-drain-b": {paused: bPaused, release: bRelease},
		},
		fetchPaused: make(chan struct{}),
		resumeFetch: make(chan struct{}),
	}
	releaseA := sync.OnceFunc(func() { close(aRelease) })
	releaseB := sync.OnceFunc(func() { close(bRelease) })
	releaseFetch := sync.OnceFunc(func() { close(hook.resumeFetch) })
	releaseAll := func() {
		releaseA()
		releaseB()
		releaseFetch()
	}
	t.Cleanup(releaseAll)
	waitGate := func(ch <-chan struct{}, step string) {
		t.Helper()
		timer := time.NewTimer(waitTimeout)
		defer timer.Stop()
		select {
		case <-ch:
		case <-timer.C:
			releaseAll()
			require.Failf(t, "timed out", "timed out waiting for %s", step)
		}
	}
	client.AddHook(hook)

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	rs.teamCountCacheTTL = time.Hour
	teamID := uuid.New()
	const limit = 1600

	reserved, err := rs.Reserve(ctx, teamID, "sbx-drain-warm", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	aErr := make(chan error, 1)
	bErr := make(chan error, 1)
	go func() {
		ok, rErr := rs.Reserve(ctx, teamID, "sbx-drain-a", testExecutionID, limit)
		if rErr == nil && !ok {
			rErr = errors.New("expected A to reserve")
		}
		aErr <- rErr
	}()
	go func() {
		ok, rErr := rs.Reserve(ctx, teamID, "sbx-drain-b", testExecutionID, limit)
		if rErr == nil && !ok {
			rErr = errors.New("expected B to reserve")
		}
		bErr <- rErr
	}()

	waitGate(aPaused, "reserve A pause")
	waitGate(bPaused, "reserve B pause")

	entry := rs.getTeamCountEntry(teamID.String())
	entry.mu.Lock()
	entry.fetchedAt = time.Time{}
	entry.mu.Unlock()
	hook.armedFetch.Store(true)

	cRes := make(chan bool, 1)
	cErr := make(chan error, 1)
	go func() {
		ok, rErr := rs.Reserve(ctx, teamID, "sbx-drain-c", testExecutionID, limit)
		cErr <- rErr
		cRes <- ok
	}()

	waitGate(hook.fetchPaused, "team count refresh")
	releaseA()
	require.NoError(t, <-aErr)
	releaseFetch()

	require.Eventually(t, func() bool {
		entry.mu.Lock()
		defer entry.mu.Unlock()

		return entry.drainDone != nil
	}, waitTimeout, time.Millisecond)

	// Give D a fresh count so it waits on the drain instead of joining C's fetch.
	entry.mu.Lock()
	entry.fetchedAt = time.Now()
	entry.mu.Unlock()
	dCtx, dCancel := context.WithCancel(ctx)
	defer dCancel()
	dWaiting := make(chan struct{})
	waitCtx := drainWaitContext{Context: dCtx, waiting: sync.OnceFunc(func() { close(dWaiting) })}
	dErr := make(chan error, 1)
	go func() {
		_, _, rErr := rs.beginAdmission(waitCtx, teamID.String(), teamindex.LayoutSharded, limit)
		dErr <- rErr
	}()
	waitGate(dWaiting, "admission D drain wait")
	dCancel()

	select {
	case err := <-dErr:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(waitTimeout):
		require.Fail(t, "waiter D did not honor cancellation while draining")
	}

	releaseB()
	require.NoError(t, <-bErr)
	require.NoError(t, <-cErr)
	assert.True(t, <-cRes)
}

func TestShardedReservations_SustainedOverlapAdmitsExactLimit(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	const (
		limit    = 1600
		seeded   = 1000
		attempts = 800
		workers  = 16
	)
	seedShardedIndex(t, client, teamID, seeded, "sbx-sustained-seed")

	var admitted atomic.Int64
	var rejected atomic.Int64
	jobs := make(chan int, attempts)
	for i := range attempts {
		jobs <- i
	}
	close(jobs)

	var eg errgroup.Group
	for range workers {
		eg.Go(func() error {
			for idx := range jobs {
				if idx%64 == 0 {
					time.Sleep(15 * time.Millisecond)
				}
				reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-sustained-%04d", idx), testExecutionID, limit)
				if err != nil {
					if _, ok := errors.AsType[*sandboxtypes.LimitExceededError](err); ok {
						rejected.Add(1)

						continue
					}

					return err
				}
				if reserved {
					admitted.Add(1)
				}
			}

			return nil
		})
	}
	require.NoError(t, eg.Wait())

	assert.Equal(t, int64(limit-seeded), admitted.Load())
	assert.Equal(t, int64(attempts-(limit-seeded)), rejected.Load())
}

func TestShardedReservations_RemoteReleaseAtCap(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	var reads atomic.Int32
	client.AddHook(&completionDuringFetchHook{
		onFetch: func(context.Context) error {
			reads.Add(1)

			return nil
		},
	})
	enabled := WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true })
	a := NewReservationStorage(client, noopNotifier{}, enabled)
	b := NewReservationStorage(client, noopNotifier{}, enabled)
	a.teamCountCacheTTL = time.Minute
	team := uuid.New()
	const limit = 1000
	seedShardedIndex(t, client, team, limit-2, "seed")

	for _, id := range []string{"first", "last"} {
		reserved, err := a.Reserve(ctx, team, id, testExecutionID, limit)
		require.NoError(t, err)
		require.True(t, reserved)
	}
	require.Equal(t, int32(1), reads.Load())

	require.NoError(t, b.Release(ctx, team, "last", testExecutionID))
	reserved, err := a.Reserve(ctx, team, "replacement", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	for _, id := range []string{"extra", "retry"} {
		reserved, err = a.Reserve(ctx, team, id, testExecutionID, limit)
		var limitErr *sandboxtypes.LimitExceededError
		require.ErrorAs(t, err, &limitErr)
		require.False(t, reserved)
	}
	require.Equal(t, int32(3), reads.Load())
}

func BenchmarkShardedReservations_SustainedOverlap(b *testing.B) {
	if testing.Short() {
		b.Skip("skipping Redis benchmark in short mode")
	}

	rawURL := os.Getenv(redis_utils.EnvTestDatabaseURL)
	if rawURL == "" {
		b.Skip("REDIS_TEST_DATABASE_URL is not set")
	}

	opts, err := redis.ParseURL(rawURL)
	require.NoError(b, err)
	client := redis.NewClient(opts)
	b.Cleanup(func() { _ = client.Close() })

	ctx := b.Context()
	teamID := uuid.New()
	teamIDStr := teamID.String()
	sbxPrefix := "sbx-bench-" + teamIDStr[:8] + "-"
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	var seq atomic.Int64
	b.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(b.Context()), 10*time.Second)
		defer cancel()

		keys := make([]string, 0, 1+3*(teamindex.BucketCount+1)+int(seq.Load()))
		keys = append(keys, teamindex.ShardedUsedKey(teamIDStr))
		keys = append(keys, teamindex.AllPendingKeys(teamIDStr)...)
		keys = append(keys, teamindex.AllIndexKeys(teamIDStr)...)
		keys = append(keys, teamindex.LegacyPrefix(teamIDStr).PendingOwnersKey())
		for bucket := range teamindex.BucketCount {
			keys = append(keys, teamindex.BucketPrefix(teamIDStr, bucket).PendingOwnersKey())
		}
		for n := int64(1); n <= seq.Load(); n++ {
			keys = append(keys, teamindex.LayoutKey(fmt.Sprintf("%s%d", sbxPrefix, n)))
		}

		const batchSize = 256
		for start := 0; start < len(keys); start += batchSize {
			pipe := client.Pipeline()
			for _, k := range keys[start:min(start+batchSize, len(keys))] {
				pipe.Unlink(cleanCtx, k)
			}
			_, _ = pipe.Exec(cleanCtx)
		}
	})

	var reportErr sync.Once
	var mu sync.Mutex
	latencies := make([]time.Duration, 0, b.N)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		local := make([]time.Duration, 0, 64)
		for pb.Next() {
			n := seq.Add(1)
			t0 := time.Now()
			reserved, rErr := rs.Reserve(ctx, teamID, fmt.Sprintf("%s%d", sbxPrefix, n), testExecutionID, 1_000_000)
			local = append(local, time.Since(t0))
			if rErr == nil && !reserved {
				rErr = errors.New("expected reservation to succeed")
			}
			if rErr != nil {
				reportErr.Do(func() { assert.NoError(b, rErr, "Reserve failed") })

				return
			}
		}
		mu.Lock()
		latencies = append(latencies, local...)
		mu.Unlock()
	})
	b.StopTimer()

	if !b.Failed() && len(latencies) > 0 {
		slices.Sort(latencies)
		b.ReportMetric(float64(latencies[len(latencies)*50/100].Microseconds()), "p50-us")
		b.ReportMetric(float64(latencies[len(latencies)*95/100].Microseconds()), "p95-us")
		b.ReportMetric(float64(latencies[len(latencies)*99/100].Microseconds()), "p99-us")
	}
}
