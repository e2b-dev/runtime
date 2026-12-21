package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	storage_redis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
)

const (
	testPersistedStoragePrefix   = "sandbox:storage"
	testPersistedPendingSuffix   = "reservations:pending"
	testPersistedLayoutPinSuffix = "slot_mode"
	testPersistedShardedMarker   = "sharded_used"
)

func TestShardedReservations_LiveFlagFlip_PreExistingLegacyRunning(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	notifier := noopNotifier{}
	shardedPod := NewReservationStorage(client, notifier, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	shardedPod.minShardedLimit = 0

	teamID := uuid.New()
	require.NoError(t, client.Set(ctx, teamindex.ShardedUsedKey(teamID.String()), time.Now().Add(-time.Hour).UnixMilli(), 0).Err())
	sandboxID := "sbx-legacy-live"
	sbx := sandboxtypes.Sandbox{
		SandboxID:   sandboxID,
		TeamID:      teamID,
		ExecutionID: uuid.NewString(),
		State:       sandboxtypes.StateRunning,
		StartTime:   time.Now(),
		EndTime:     time.Now().Add(time.Hour),
	}
	raw, err := json.Marshal(sbx)
	require.NoError(t, err)
	require.NoError(t, client.Set(ctx, teamindex.RecordKey(sandboxID), raw, 0).Err())
	require.NoError(t, client.SAdd(ctx, storage_redis.GetSandboxStorageTeamIndexKey(teamID.String()), sandboxID).Err())

	reserved, err := shardedPod.Reserve(ctx, teamID, sandboxID, testExecutionID, 100)
	require.ErrorIs(t, err, sandboxtypes.ErrAlreadyExists)
	assert.False(t, reserved)

	claimID, claimed, err := shardedPod.ClaimKill(ctx, teamID, sandboxID)
	require.NoError(t, err)
	assert.False(t, claimed)
	assert.Empty(t, claimID)
}

func TestShardedReservations_LegacyProbeAfterTransition(t *testing.T) {
	t.Parallel()
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending=%t", pending), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			team := uuid.New()
			legacy := teamindex.LegacyPrefix(team.String())
			require.NoError(t, client.Set(ctx, teamindex.ShardedUsedKey(team.String()), time.Now().Add(-time.Hour).UnixMilli(), 0).Err())
			require.NoError(t, client.SAdd(ctx, legacy.IndexKey(), "running").Err())
			if pending {
				require.NoError(t, client.ZAdd(ctx, legacy.PendingKey(), redis.Z{Score: float64(time.Now().Unix()), Member: "target"}).Err())
			}
			hook := &readerSCardHook{teamID: team.String()}
			client.AddHook(hook)
			rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true }))
			hook.armed.Store(true)
			won, err := rs.Reserve(ctx, team, "target", testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.Equal(t, !pending, won)
			require.Equal(t, pending, hook.legacyChecks.Load() > 0)
		})
	}
}

func TestShardedReservations_LiveFlagFlip_ConcurrentReserveAndWait(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	storage, err := storage_redis.NewStorage(client, noop.NewMeterProvider())
	require.NoError(t, err)
	go storage.Start(ctx)
	t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })
	waitForNotifierLive(t, storage.Notifier())

	podLegacy := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return false
	}))
	podSharded := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	for i := range 50 {
		sandboxID := fmt.Sprintf("sbx-flip-reserve-%03d", i)
		start := make(chan struct{})

		type res struct {
			pod         *ReservationStorage
			executionID string
			reserved    bool
			err         error
		}
		results := make(chan res, 2)

		run := func(pod *ReservationStorage) {
			<-start
			executionID := uuid.NewString()
			ok, rErr := pod.Reserve(ctx, teamID, sandboxID, executionID, 1000)
			results <- res{pod: pod, executionID: executionID, reserved: ok, err: rErr}
		}
		go run(podLegacy)
		go run(podSharded)
		close(start)

		r1 := <-results
		r2 := <-results
		require.NoError(t, r1.err)
		require.NoError(t, r2.err)
		require.NotEqual(t, r1.reserved, r2.reserved, "iteration %d: exactly one pod must win Reserve", i)

		winner, loser := r1, r2
		if r2.reserved {
			winner, loser = r2, r1
		}

		want := fmt.Appendf(nil, `{"attempt":%d}`, i)
		waitDone := make(chan []byte, 1)
		waitErr := make(chan error, 1)
		go func() {
			got, wErr := loser.pod.WaitForStart(ctx, teamID, sandboxID)
			waitErr <- wErr
			waitDone <- got
		}()

		require.NoError(t, winner.pod.FinishStart(ctx, teamID, sandboxID, winner.executionID, want))
		require.NoError(t, <-waitErr)
		assert.Equal(t, want, <-waitDone)
	}
}

func TestShardedReservations_LiveFlagFlip_ConcurrentClaimKillAndReserve(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	notifier := noopNotifier{}

	podLegacy := NewReservationStorage(client, notifier, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return false
	}))
	podSharded := NewReservationStorage(client, notifier, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	for i := range 120 {
		sandboxID := fmt.Sprintf("sbx-flip-kill-%03d", i)
		claimer, reserver := podLegacy, podSharded
		if i%2 == 1 {
			claimer, reserver = podSharded, podLegacy
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		var claimed bool
		var claimID string
		var claimErr error
		go func() {
			defer wg.Done()
			<-start
			claimID, claimed, claimErr = claimer.ClaimKill(ctx, teamID, sandboxID)
		}()

		var reserved bool
		var reserveErr error
		go func() {
			defer wg.Done()
			<-start
			reserved, reserveErr = reserver.Reserve(ctx, teamID, sandboxID, testExecutionID, 1000)
		}()

		close(start)
		wg.Wait()

		require.NoError(t, claimErr)
		if claimed {
			require.ErrorIs(t, reserveErr, sandboxtypes.ErrSandboxKilled, "iteration %d: Reserve must see ErrSandboxKilled when ClaimKill won", i)
			assert.False(t, reserved)
			require.NoError(t, claimer.ReleaseKillClaim(ctx, teamID, sandboxID, claimID))
		} else {
			require.NoError(t, reserveErr)
			assert.True(t, reserved, "iteration %d: Reserve must win when ClaimKill backed off", i)
			require.NoError(t, reserver.Release(ctx, teamID, sandboxID, testExecutionID))
		}
	}
}

func TestShardedReservations_LiveFlagFlip_RollbackAndRetryAfterFailure(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	shardedFlag := atomic.Bool{}
	shardedFlag.Store(true)

	storage, err := storage_redis.NewStorage(client, noop.NewMeterProvider())
	require.NoError(t, err)
	go storage.Start(ctx)
	t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })
	waitForNotifierLive(t, storage.Notifier())

	rs := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return shardedFlag.Load()
	}))
	rs.minShardedLimit = 0

	teamID := uuid.New()
	now := time.Now()

	running := sandboxtypes.Sandbox{
		SandboxID:   "sbx-sharded-rollback",
		TeamID:      teamID,
		ExecutionID: uuid.NewString(),
		State:       sandboxtypes.StateRunning,
		StartTime:   now,
		EndTime:     now.Add(time.Hour),
	}
	reserved, err := rs.Reserve(ctx, teamID, running.SandboxID, running.ExecutionID, 100)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, storage.Add(ctx, running))
	require.NoError(t, rs.FinishStart(ctx, teamID, running.SandboxID, running.ExecutionID, []byte(`{"status":"ok"}`)))

	shardedFlag.Store(false)

	claimID, claimed, err := rs.ClaimKill(ctx, teamID, running.SandboxID)
	require.NoError(t, err)
	assert.False(t, claimed)
	assert.Empty(t, claimID)

	reserved, err = rs.Reserve(ctx, teamID, running.SandboxID, testExecutionID, 100)
	require.ErrorIs(t, err, sandboxtypes.ErrAlreadyExists)
	assert.False(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-new-after-rollback", testExecutionID, 100)
	require.NoError(t, err)
	assert.True(t, reserved)
	layout, ok, err := teamindex.ReadLayout(ctx, client, "sbx-new-after-rollback")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, teamindex.LayoutLegacy, layout)

	retryID := "sbx-retry-after-fail"
	reserved, err = rs.Reserve(ctx, teamID, retryID, "first", 100)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, rs.FinishStart(ctx, teamID, retryID, "first", []byte(`{"error":"first attempt failed"}`)))

	shardedFlag.Store(true)

	reserved, err = rs.Reserve(ctx, teamID, retryID, testExecutionID, 100)
	require.NoError(t, err)
	require.True(t, reserved)

	waitDone := make(chan []byte, 1)
	waitErr := make(chan error, 1)
	go func() {
		got, wErr := rs.WaitForStart(ctx, teamID, retryID)
		waitErr <- wErr
		waitDone <- got
	}()

	time.Sleep(50 * time.Millisecond)
	select {
	case got := <-waitDone:
		require.Failf(t, "waiter returned stale result", "got %s", string(got))
	default:
	}

	want := []byte(`{"status":"ok"}`)
	require.NoError(t, rs.FinishStart(ctx, teamID, retryID, testExecutionID, want))
	require.NoError(t, <-waitErr)
	assert.Equal(t, want, <-waitDone)
}

func TestShardedReservations_RollbackCountsShardedSandboxesOnLegacyAdmission(t *testing.T) {
	t.Parallel()

	t.Run("team at full sharded limit cannot admit legacy sandboxes after rollback", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		shardedFlag := atomic.Bool{}
		shardedFlag.Store(true)

		rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return shardedFlag.Load()
		}))
		rs.minShardedLimit = 0

		teamID := uuid.New()
		const limit = 40
		for i := range limit {
			reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-rb-full-%03d", i), testExecutionID, limit)
			require.NoError(t, err)
			require.True(t, reserved)
		}

		shardedFlag.Store(false)
		rs.teamCountCacheTTL = 0

		for i := range 5 {
			reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-rb-legacy-%03d", i), testExecutionID, limit)
			var limitErr *sandboxtypes.LimitExceededError
			require.ErrorAs(t, err, &limitErr)
			assert.False(t, reserved)
		}
	})

	t.Run("partial sharded occupancy caps remaining legacy admissions exactly", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		shardedFlag := atomic.Bool{}
		shardedFlag.Store(true)

		rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return shardedFlag.Load()
		}))
		rs.minShardedLimit = 0

		teamID := uuid.New()
		const limit = 40
		const shardedCount = 25
		for i := range shardedCount {
			reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-rb-part-s-%03d", i), testExecutionID, limit)
			require.NoError(t, err)
			require.True(t, reserved)
		}

		shardedFlag.Store(false)
		rs.teamCountCacheTTL = 0

		for i := range limit - shardedCount {
			reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-rb-part-l-%03d", i), testExecutionID, limit)
			require.NoError(t, err)
			require.True(t, reserved)
		}

		reserved, err := rs.Reserve(ctx, teamID, "sbx-rb-part-over", testExecutionID, limit)
		var limitErr *sandboxtypes.LimitExceededError
		require.ErrorAs(t, err, &limitErr)
		assert.False(t, reserved)
	})
}

func TestShardedReservations_RemoveRetainsSlotModeForInFlightCleanup(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	now := time.Now()

	t.Run("Release cleans original sharded pending entry after Remove and flag flip", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		shardedFlag := atomic.Bool{}
		shardedFlag.Store(true)

		storage, sErr := storage_redis.NewStorage(client, noop.NewMeterProvider())
		require.NoError(t, sErr)
		go storage.Start(ctx)
		t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })
		waitForNotifierLive(t, storage.Notifier())

		rs := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return shardedFlag.Load()
		}))
		rs.minShardedLimit = 0

		sandboxID := "sbx-remove-release-flip"
		reserved, rErr := rs.Reserve(ctx, teamID, sandboxID, testExecutionID, 100)
		require.NoError(t, rErr)
		require.True(t, reserved)

		sbx := sandboxtypes.Sandbox{
			SandboxID:   sandboxID,
			TeamID:      teamID,
			ExecutionID: testExecutionID,
			State:       sandboxtypes.StateRunning,
			StartTime:   now,
			EndTime:     now.Add(time.Hour),
		}
		require.NoError(t, storage.Add(ctx, sbx))

		shardedFlag.Store(false)
		require.NoError(t, storage.Remove(ctx, teamID, sandboxID, sbx.ExecutionID))

		pinned, ok, lErr := teamindex.ReadLayout(ctx, client, sandboxID)
		require.NoError(t, lErr)
		require.True(t, ok)
		assert.Equal(t, teamindex.LayoutSharded, pinned)
		assert.Greater(t, client.TTL(ctx, teamindex.LayoutKey(sandboxID)).Val(), time.Duration(0))

		require.NoError(t, rs.Release(ctx, teamID, sandboxID, testExecutionID))
		err := client.ZScore(ctx, teamindex.PrefixForLayout(teamID.String(), sandboxID, teamindex.LayoutSharded).PendingKey(), sandboxID).Err()
		require.ErrorIs(t, err, redis.Nil)
	})

	t.Run("FinishStart wakes waiter on original sharded slot after Remove and flag flip", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		localFlag := atomic.Bool{}
		localFlag.Store(true)
		localStorage, sErr := storage_redis.NewStorage(client, noop.NewMeterProvider())
		require.NoError(t, sErr)
		go localStorage.Start(ctx)
		t.Cleanup(func() { localStorage.Close(context.WithoutCancel(ctx)) })
		waitForNotifierLive(t, localStorage.Notifier())

		localRS := NewReservationStorage(client, localStorage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return localFlag.Load()
		}))
		localRS.minShardedLimit = 0

		sandboxID := "sbx-remove-finish-flip"
		reserved, rErr := localRS.Reserve(ctx, teamID, sandboxID, testExecutionID, 100)
		require.NoError(t, rErr)
		require.True(t, reserved)

		sbx := sandboxtypes.Sandbox{
			SandboxID:   sandboxID,
			TeamID:      teamID,
			ExecutionID: testExecutionID,
			State:       sandboxtypes.StateRunning,
			StartTime:   now,
			EndTime:     now.Add(time.Hour),
		}
		require.NoError(t, localStorage.Add(ctx, sbx))

		localFlag.Store(false)
		require.NoError(t, localStorage.Remove(ctx, teamID, sandboxID, sbx.ExecutionID))

		waitDone := make(chan []byte, 1)
		waitErr := make(chan error, 1)
		go func() {
			got, wErr := localRS.WaitForStart(ctx, teamID, sandboxID)
			waitErr <- wErr
			waitDone <- got
		}()

		want := []byte(`{"error":"start failed after cleanupAdd"}`)
		require.NoError(t, localRS.FinishStart(ctx, teamID, sandboxID, testExecutionID, want))
		require.NoError(t, <-waitErr)
		assert.Equal(t, want, <-waitDone)
	})
}

func TestShardedReservations_LegacyRetryAfterFlipChargesAggregateDelta(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	shardedFlag := atomic.Bool{}

	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return shardedFlag.Load()
	}))

	teamID := uuid.New()
	const limit = 1600

	pipe := client.Pipeline()
	legacyIndex := storage_redis.GetSandboxStorageTeamIndexKey(teamID.String())
	for i := range limit - 2 {
		pipe.SAdd(ctx, legacyIndex, fmt.Sprintf("sbx-legacy-seed-%04d", i))
	}
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)

	reserved, err := rs.Reserve(ctx, teamID, "sbx-legacy-retry-x", "first", limit)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, rs.FinishStart(ctx, teamID, "sbx-legacy-retry-x", "first", []byte(`{"error":"failed"}`)))

	shardedFlag.Store(true)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-sharded-1", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-legacy-retry-x", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-sharded-2", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

func TestShardedReservations_ClaimKillDoesNotPinSmallLimitTeamToSharded(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	alwaysSharded := WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true })
	podA := NewReservationStorage(client, noopNotifier{}, alwaysSharded)
	podB := NewReservationStorage(client, noopNotifier{}, alwaysSharded)

	teamID := uuid.New()
	const limit = 20

	pipe := client.Pipeline()
	legacyIndex := storage_redis.GetSandboxStorageTeamIndexKey(teamID.String())
	for i := range limit - 2 {
		pipe.SAdd(ctx, legacyIndex, fmt.Sprintf("sbx-ck-small-seed-%02d", i))
	}
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)

	claimID, claimed, err := podA.ClaimKill(ctx, teamID, "sbx-ck-small-x")
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, podA.ReleaseKillClaim(ctx, teamID, "sbx-ck-small-x", claimID))

	reserved, err := podA.Reserve(ctx, teamID, "sbx-ck-small-y", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = podB.Reserve(ctx, teamID, "sbx-ck-small-z", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = podA.Reserve(ctx, teamID, "sbx-ck-small-x", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

func TestShardedReservations_PersistedBucketWireFormat(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	sandboxID := "sbx-wire-check"

	layoutPinKey := redis_utils.CreateKey(testPersistedStoragePrefix, redis_utils.SameSlot(sandboxID), testPersistedLayoutPinSuffix)
	shardedMarkerKey := redis_utils.CreateKey(testPersistedStoragePrefix, redis_utils.SameSlot(teamID.String()), testPersistedShardedMarker)
	persistedPendingKey := redis_utils.CreateKey(testPersistedStoragePrefix, teamID.String(), redis_utils.SameSlot("by"), testPersistedPendingSuffix)

	require.NoError(t, client.Set(ctx, layoutPinKey, "sharded", 0).Err())
	require.NoError(t, client.Set(ctx, shardedMarkerKey, "1", 0).Err())
	require.NoError(t, client.ZAdd(ctx, persistedPendingKey, redis.Z{
		Score:  float64(time.Now().Unix()),
		Member: sandboxID,
	}).Err())

	reserved, err := rs.Reserve(ctx, teamID, sandboxID, testExecutionID, defaultMinShardedTeamLimit)
	require.NoError(t, err)
	assert.False(t, reserved)

	snap, err := rs.cachedTeamCounts(ctx, teamID.String())
	require.NoError(t, err)
	assert.Equal(t, int64(1), snap.total)
	assert.Equal(t, int64(1), snap.sharded)

	require.NoError(t, rs.Release(ctx, teamID, sandboxID, testExecutionID))
	require.NoError(t, client.ZScore(ctx, persistedPendingKey, sandboxID).Err())
	require.NoError(t, rs.Release(ctx, teamID, sandboxID, ""))
	require.ErrorIs(t, client.ZScore(ctx, persistedPendingKey, sandboxID).Err(), redis.Nil)
}

func TestShardedReservations_LiveFlagFlip_UsesFirstLayout(t *testing.T) {
	t.Parallel()

	t.Run("legacy-first reserve is seen by post-flip sharded pod without duplicate", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		storage, err := storage_redis.NewStorage(client, noop.NewMeterProvider())
		require.NoError(t, err)
		go storage.Start(ctx)
		t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })
		waitForNotifierLive(t, storage.Notifier())

		podLegacy := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return false
		}))
		podSharded := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return true
		}))

		teamID := uuid.New()
		sandboxID := "sbx-fastpath-legacy-first"

		reserved, err := podLegacy.Reserve(ctx, teamID, sandboxID, testExecutionID, defaultMinShardedTeamLimit)
		require.NoError(t, err)
		require.True(t, reserved)

		layout, pinned, err := teamindex.ReadLayout(ctx, client, sandboxID)
		require.NoError(t, err)
		require.True(t, pinned)
		assert.Equal(t, teamindex.LayoutLegacy, layout)

		dupReserved, err := podSharded.Reserve(ctx, teamID, sandboxID, "joiner", defaultMinShardedTeamLimit)
		require.NoError(t, err)
		assert.False(t, dupReserved)

		shardedPending := teamindex.PrefixForLayout(teamID.String(), sandboxID, teamindex.LayoutSharded).PendingKey()
		require.ErrorIs(t, client.ZScore(ctx, shardedPending, sandboxID).Err(), redis.Nil)

		want := []byte(`{"status":"from-legacy-fastpath"}`)
		waitCh := make(chan []byte, 1)
		waitErr := make(chan error, 1)
		go func() {
			got, wErr := podSharded.WaitForStart(ctx, teamID, sandboxID)
			waitErr <- wErr
			waitCh <- got
		}()
		require.NoError(t, podLegacy.FinishStart(ctx, teamID, sandboxID, testExecutionID, want))
		require.NoError(t, <-waitErr)
		assert.Equal(t, want, <-waitCh)
	})

	t.Run("flip-first reserve makes the legacy pod join the sharded bucket", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		storage, err := storage_redis.NewStorage(client, noop.NewMeterProvider())
		require.NoError(t, err)
		go storage.Start(ctx)
		t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })
		waitForNotifierLive(t, storage.Notifier())

		podLegacy := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return false
		}))
		podSharded := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return true
		}))

		teamID := uuid.New()
		sandboxID := "sbx-fastpath-flip-first"

		reserved, err := podSharded.Reserve(ctx, teamID, sandboxID, testExecutionID, defaultMinShardedTeamLimit)
		require.NoError(t, err)
		require.True(t, reserved)

		dupReserved, err := podLegacy.Reserve(ctx, teamID, sandboxID, "joiner", defaultMinShardedTeamLimit)
		require.NoError(t, err)
		assert.False(t, dupReserved)

		legacyPending := teamindex.LegacyPrefix(teamID.String()).PendingKey()
		require.ErrorIs(t, client.ZScore(ctx, legacyPending, sandboxID).Err(), redis.Nil)

		want := []byte(`{"status":"from-sharded-winner"}`)
		waitCh := make(chan []byte, 1)
		waitErr := make(chan error, 1)
		go func() {
			got, wErr := podLegacy.WaitForStart(ctx, teamID, sandboxID)
			waitErr <- wErr
			waitCh <- got
		}()
		require.NoError(t, podSharded.FinishStart(ctx, teamID, sandboxID, testExecutionID, want))
		require.NoError(t, <-waitErr)
		assert.Equal(t, want, <-waitCh)
	})
}

func TestShardedReservations_LiveFlagFlip_KillAndRemoveSafety(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	storage, err := storage_redis.NewStorage(client, noop.NewMeterProvider())
	require.NoError(t, err)
	go storage.Start(ctx)
	t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })

	podLegacy := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return false
	}))
	podSharded := NewReservationStorage(client, storage.Notifier(), WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	now := time.Now()

	execLegacy := uuid.NewString()
	legacySbx := "sbx-kill-pre-flip"
	reserved, err := podLegacy.Reserve(ctx, teamID, legacySbx, execLegacy, defaultMinShardedTeamLimit)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, storage.Add(ctx, sandboxtypes.Sandbox{
		SandboxID: legacySbx, TeamID: teamID, ExecutionID: execLegacy,
		State: sandboxtypes.StateRunning, StartTime: now, EndTime: now.Add(time.Hour),
	}))
	require.NoError(t, podLegacy.FinishStart(ctx, teamID, legacySbx, execLegacy, []byte(`{"ok":true}`)))
	require.NoError(t, storage.Remove(ctx, teamID, legacySbx, execLegacy))
	require.NoError(t, podSharded.Release(ctx, teamID, legacySbx, execLegacy))
	assert.False(t, client.SIsMember(ctx, teamindex.LegacyPrefix(teamID.String()).IndexKey(), legacySbx).Val())

	execSharded := uuid.NewString()
	shardedSbx := "sbx-kill-post-flip"
	reserved, err = podSharded.Reserve(ctx, teamID, shardedSbx, execSharded, defaultMinShardedTeamLimit)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, storage.Add(ctx, sandboxtypes.Sandbox{
		SandboxID: shardedSbx, TeamID: teamID, ExecutionID: execSharded,
		State: sandboxtypes.StateRunning, StartTime: now, EndTime: now.Add(time.Hour),
	}))
	require.Equal(t, time.Duration(-1), client.TTL(ctx, teamindex.LayoutKey(shardedSbx)).Val())
	require.NoError(t, podSharded.FinishStart(ctx, teamID, shardedSbx, execSharded, []byte(`{"ok":true}`)))
	require.Equal(t, time.Duration(-1), client.TTL(ctx, teamindex.LayoutKey(shardedSbx)).Val())
	require.NoError(t, storage.Remove(ctx, teamID, shardedSbx, execSharded))
	require.NoError(t, podLegacy.Release(ctx, teamID, shardedSbx, execSharded))
	shardedIdx := teamindex.PrefixForLayout(teamID.String(), shardedSbx, teamindex.LayoutSharded).IndexKey()
	assert.False(t, client.SIsMember(ctx, shardedIdx, shardedSbx).Val())
}

func TestShardedReservations_CrossPodFinishStartAndRelease(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		sharded bool
		layout  teamindex.Layout
	}{
		{name: "unmarked legacy sandbox", sharded: false, layout: teamindex.LayoutLegacy},
		{name: "sharded sandbox", sharded: true, layout: teamindex.LayoutSharded},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client := redis_utils.SetupInstance(t)
			pod1 := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
				return tc.sharded
			}))
			pod2 := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
				return tc.sharded
			}))

			teamID := uuid.New()
			finishSbx := "sbx-crosspod-finish-" + string(tc.layout)
			reserved, err := pod1.Reserve(ctx, teamID, finishSbx, testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, reserved)

			want := []byte(`{"cross_pod":true}`)
			prefix := teamindex.PrefixForLayout(teamID.String(), finishSbx, tc.layout)
			require.Equal(t, testExecutionID, client.HGet(ctx, prefix.PendingOwnersKey(), finishSbx).Val())
			require.NoError(t, client.ZAddXX(ctx, prefix.PendingKey(), redis.Z{
				Score: float64(time.Now().Add(-StaleTTL - time.Second).Unix()), Member: finishSbx,
			}).Err())
			pin := teamindex.LayoutKey(finishSbx)
			require.True(t, client.Expire(ctx, pin, 5*time.Second).Val())
			require.NoError(t, pod2.FinishStart(ctx, teamID, finishSbx, testExecutionID, want))
			require.GreaterOrEqual(t, client.TTL(ctx, pin).Val(), resultTTL)
			require.NoError(t, pod1.FinishStart(ctx, teamID, finishSbx, testExecutionID, []byte("duplicate")))
			require.NoError(t, pod1.Release(ctx, teamID, finishSbx, "stale"))
			require.Equal(t, testExecutionID, client.Get(ctx, prefix.ResultOwnerKey(finishSbx)).Val())
			require.ErrorIs(t, client.HGet(ctx, prefix.PendingOwnersKey(), finishSbx).Err(), redis.Nil)
			got, err := pod1.WaitForStart(ctx, teamID, finishSbx)
			require.NoError(t, err)
			assert.Equal(t, want, got)
			require.ErrorIs(t, client.ZScore(ctx, prefix.PendingKey(), finishSbx).Err(), redis.Nil)
			require.NoError(t, pod1.Release(ctx, teamID, finishSbx, testExecutionID))
			require.ErrorIs(t, client.Get(ctx, prefix.ResultKey(finishSbx)).Err(), redis.Nil)
			require.ErrorIs(t, client.Get(ctx, prefix.ResultOwnerKey(finishSbx)).Err(), redis.Nil)

			releaseSbx := "sbx-crosspod-release-" + string(tc.layout)
			reserved, err = pod1.Reserve(ctx, teamID, releaseSbx, testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, reserved)

			require.NoError(t, pod2.Release(ctx, teamID, releaseSbx, testExecutionID))
			relPrefix := teamindex.PrefixForLayout(teamID.String(), releaseSbx, tc.layout)
			require.ErrorIs(t, client.ZScore(ctx, relPrefix.PendingKey(), releaseSbx).Err(), redis.Nil)
			require.ErrorIs(t, client.HGet(ctx, relPrefix.PendingOwnersKey(), releaseSbx).Err(), redis.Nil)
		})
	}
}

func TestShardedReservations_CrossPodReReserveUpdatesLayoutForAllOps(t *testing.T) {
	t.Parallel()

	setupReReserved := func(t *testing.T, sbxID string) (redis.UniversalClient, *ReservationStorage, *ReservationStorage, uuid.UUID, teamindex.TeamPrefix) {
		t.Helper()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		podA := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return false
		}))
		podB := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
			return true
		}))

		teamID := uuid.New()
		reserved, err := podA.Reserve(ctx, teamID, sbxID, "first", defaultMinShardedTeamLimit)
		require.NoError(t, err)
		require.True(t, reserved)

		require.NoError(t, podB.Release(ctx, teamID, sbxID, "first"))
		// Release keeps the pin for late callbacks. The retry can switch layouts only after expiry.
		require.True(t, client.Expire(ctx, teamindex.LayoutKey(sbxID), 0).Val())

		reserved, err = podB.Reserve(ctx, teamID, sbxID, testExecutionID, defaultMinShardedTeamLimit)
		require.NoError(t, err)
		require.True(t, reserved)

		shardedPrefix := teamindex.PrefixForLayout(teamID.String(), sbxID, teamindex.LayoutSharded)
		require.NoError(t, client.ZScore(ctx, shardedPrefix.PendingKey(), sbxID).Err())

		return client, podA, podB, teamID, shardedPrefix
	}

	t.Run("FinishStart writes sharded result and clears sharded pending", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		sbxID := "sbx-rereserve-finish"
		client, podA, _, teamID, shardedPrefix := setupReReserved(t, sbxID)

		require.NoError(t, podA.FinishStart(ctx, teamID, sbxID, "first", []byte("late")))
		require.NoError(t, podA.Release(ctx, teamID, sbxID, "first"))
		require.Equal(t, testExecutionID, client.HGet(ctx, shardedPrefix.PendingOwnersKey(), sbxID).Val())

		want := []byte(`{"status":"sharded-finish"}`)
		require.NoError(t, podA.FinishStart(ctx, teamID, sbxID, testExecutionID, want))

		got, err := client.Get(ctx, shardedPrefix.ResultKey(sbxID)).Bytes()
		require.NoError(t, err)
		assert.Equal(t, want, got)
		require.ErrorIs(t, client.ZScore(ctx, shardedPrefix.PendingKey(), sbxID).Err(), redis.Nil)
		require.ErrorIs(t, client.Get(ctx, teamindex.LegacyPrefix(teamID.String()).ResultKey(sbxID)).Err(), redis.Nil)
	})

	t.Run("Release removes sharded pending", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		sbxID := "sbx-rereserve-release"
		client, podA, _, teamID, shardedPrefix := setupReReserved(t, sbxID)

		require.NoError(t, podA.Release(ctx, teamID, sbxID, testExecutionID))
		require.ErrorIs(t, client.ZScore(ctx, shardedPrefix.PendingKey(), sbxID).Err(), redis.Nil)
	})

	t.Run("WaitForStart observes sharded result", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		sbxID := "sbx-rereserve-wait"
		_, podA, podB, teamID, _ := setupReReserved(t, sbxID)

		want := []byte(`{"status":"sharded-wait"}`)
		require.NoError(t, podB.FinishStart(ctx, teamID, sbxID, testExecutionID, want))

		got, err := podA.WaitForStart(ctx, teamID, sbxID)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("ReleaseKillClaim removes sharded kill claim", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		sbxID := "sbx-rereserve-killclaim"
		client, podA, podB, teamID, shardedPrefix := setupReReserved(t, sbxID)

		require.NoError(t, podB.Release(ctx, teamID, sbxID, testExecutionID))
		claimID, claimed, err := podB.ClaimKill(ctx, teamID, sbxID)
		require.NoError(t, err)
		require.True(t, claimed)
		assert.True(t, client.SIsMember(ctx, shardedPrefix.KillClaimKey(sbxID), claimID).Val())

		require.NoError(t, podA.ReleaseKillClaim(ctx, teamID, sbxID, claimID))
		assert.False(t, client.SIsMember(ctx, shardedPrefix.KillClaimKey(sbxID), claimID).Val())
	})
}

func TestShardedReservations_ZeroShardedSinceStillChecksLegacyDuringTransition(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)

	var podAFlag atomic.Bool
	podA := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return podAFlag.Load()
	}))
	podA.teamCountCacheTTL = 5 * time.Second

	teamID := uuid.New()
	flip := time.Now().Add(-75 * time.Second)
	require.NoError(t, client.Set(ctx, teamindex.ShardedUsedKey(teamID.String()), flip.UnixMilli(), 0).Err())

	reserved, err := podA.Reserve(ctx, teamID, "sbx-observe-sharded-used", testExecutionID, defaultMinShardedTeamLimit)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, podA.Release(ctx, teamID, "sbx-observe-sharded-used", testExecutionID))

	_, err = podA.cachedTeamCounts(ctx, teamID.String())
	require.NoError(t, err)

	targetSbx := "sbx-unpinned-legacy-pending"
	legacyPending := teamindex.LegacyPrefix(teamID.String()).PendingKey()
	require.NoError(t, client.ZAdd(ctx, legacyPending, redis.Z{
		Score:  float64(flip.Add(-time.Second).Unix()),
		Member: targetSbx,
	}).Err())

	podAFlag.Store(true)
	reserved, err = podA.Reserve(ctx, teamID, targetSbx, testExecutionID, defaultMinShardedTeamLimit)
	require.NoError(t, err)
	assert.False(t, reserved)

	shardedPending := teamindex.PrefixForLayout(teamID.String(), targetSbx, teamindex.LayoutSharded).PendingKey()
	require.ErrorIs(t, client.ZScore(ctx, shardedPending, targetSbx).Err(), redis.Nil)
}

func TestShardedReservations_WaitForStartReResolvesLayoutAfterReReserve(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	reader, counter := setupParkingReservationStorage(t)
	owner := NewReservationStorage(reader.redisClient, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true }))
	team := uuid.New()
	id := "sbx-wait-rereserve"
	reserved, err := reader.Reserve(ctx, team, id, "first", defaultMinShardedTeamLimit)
	require.NoError(t, err)
	require.True(t, reserved)
	waiter := startWaiter(ctx, reader, team, id)
	waitForParkedWaiters(t, counter, 1)

	// Deliver the first owner's notification only after its sharded successor finishes.
	require.NoError(t, owner.Release(ctx, team, id, "first"))
	require.True(t, reader.redisClient.Expire(ctx, teamindex.LayoutKey(id), 0).Val())
	reserved, err = owner.Reserve(ctx, team, id, testExecutionID, defaultMinShardedTeamLimit)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, owner.FinishStart(ctx, team, id, testExecutionID, testResult))

	reader.notifier.Publish(ctx, getReservationRoutingKey(team.String(), id))
	got := requireOutcome(t, waiter)
	require.NoError(t, got.err)
	require.Equal(t, testResult, got.result)
}
