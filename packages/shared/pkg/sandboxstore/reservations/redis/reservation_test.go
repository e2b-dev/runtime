package redis

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"golang.org/x/sync/errgroup"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	storage_redis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
)

const (
	testSandboxID   = "test-sandbox-id"
	testExecutionID = "test-execution-id"
)

var (
	testTeamID = uuid.New()
	testResult = []byte("result")
)

func setupTestReservationStorage(t *testing.T) (*ReservationStorage, goredis.UniversalClient) {
	t.Helper()
	client := redis_utils.SetupInstance(t)

	return startTestReservationStorage(t, client), client
}

// startTestReservationStorage returns a reservation store on client whose
// notifier already delivers publishes.
func startTestReservationStorage(t *testing.T, client goredis.UniversalClient) *ReservationStorage {
	t.Helper()

	storageInstance := newTestSandboxStorage(t, client)
	go storageInstance.Start(t.Context())
	t.Cleanup(func() { storageInstance.Close(context.WithoutCancel(t.Context())) })

	notifier := storageInstance.Notifier()
	waitForNotifierLive(t, notifier)

	return NewReservationStorage(client, notifier)
}

// waitForNotifierLive blocks until a publish reaches an in-process subscriber.
// Storage.Start subscribes to Redis asynchronously; without this, a test's
// first publish can land before the subscription and be dropped.
func waitForNotifierLive(t *testing.T, notifier Notifier) {
	t.Helper()

	probeKey := "notifier-probe:" + uuid.NewString()
	ch, cleanup := notifier.Subscribe(probeKey)
	defer cleanup()

	require.Eventually(t, func() bool {
		notifier.Publish(t.Context(), probeKey)

		select {
		case <-ch:
			return true
		case <-time.After(50 * time.Millisecond):
			return false
		}
	}, 10*time.Second, time.Millisecond, "storage notifier never delivered a publish")
}

func newTestSandboxStorage(t *testing.T, client goredis.UniversalClient) *storage_redis.Storage {
	t.Helper()

	storageInstance, err := storage_redis.NewStorage(client, noop.NewMeterProvider())
	require.NoError(t, err)

	return storageInstance
}

func TestReservation(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	reserved, err := storage.Reserve(t.Context(), testTeamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	assert.True(t, reserved)
}

func TestReservation_Exceeded(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	_, err := storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	_, err = storage.Reserve(t.Context(), teamID, "sandbox-2", testExecutionID, 1)
	require.ErrorAs(t, err, new(&sandboxtypes.LimitExceededError{}))
}

func TestReservation_SameSandbox(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	_, err := storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)

	reserved, err := storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	assert.False(t, reserved)
}

func TestReservation_Release(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	_, err := storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	err = storage.Release(t.Context(), teamID, testSandboxID, testExecutionID)
	require.NoError(t, err)

	_, err = storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	assert.NoError(t, err)
}

func TestWaitForStart_ReleasedStartIsResultMissing(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	reserved, err := storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, storage.Release(t.Context(), teamID, testSandboxID, testExecutionID))

	_, err = storage.WaitForStart(t.Context(), teamID, testSandboxID)
	require.Error(t, err)
	assert.Equal(t, "sandbox "+testSandboxID+" is no longer pending and has no result", err.Error())
	missing, ok := errors.AsType[*sandboxtypes.StartResultMissingError](err)
	require.True(t, ok)
	assert.Equal(t, testSandboxID, missing.SandboxID)
}

func TestReservation_MultipleWaiters(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	reserved, err := storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 10)
	require.NoError(t, err)
	require.True(t, reserved)

	// Multiple calls should all join the pending start
	reserved, err = storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 10)
	require.NoError(t, err)
	require.False(t, reserved)

	reserved, err = storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 10)
	require.NoError(t, err)
	require.False(t, reserved)

	// Finish the start operation
	require.NoError(t, storage.FinishStart(t.Context(), teamID, testSandboxID, testExecutionID, testResult))

	// All waiters should get the result
	result1, err := storage.WaitForStart(t.Context(), teamID, testSandboxID)
	require.NoError(t, err)
	assert.Equal(t, testResult, result1)

	result2, err := storage.WaitForStart(t.Context(), teamID, testSandboxID)
	require.NoError(t, err)
	assert.Equal(t, testResult, result2)
}

func TestReservation_Remove(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	reserved, err := storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	require.True(t, reserved)

	require.NoError(t, storage.FinishStart(t.Context(), teamID, testSandboxID, testExecutionID, testResult))

	// Remove the reservation
	err = storage.Release(t.Context(), teamID, testSandboxID, testExecutionID)
	require.NoError(t, err)

	// Should be able to reserve again
	reserved, err = storage.Reserve(t.Context(), teamID, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	require.True(t, reserved)
}

func TestReservation_MultipleTeams(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	team1 := uuid.New()
	team2 := uuid.New()
	sandbox1 := "sandbox-1"
	sandbox2 := "sandbox-2"

	// Reserve for team1
	_, err := storage.Reserve(t.Context(), team1, sandbox1, testExecutionID, 1)
	require.NoError(t, err)

	// Should not affect team2's limit
	_, err = storage.Reserve(t.Context(), team2, sandbox2, testExecutionID, 1)
	require.NoError(t, err)

	// team1 should be at limit
	_, err = storage.Reserve(t.Context(), team1, "sandbox-3", testExecutionID, 1)
	require.ErrorAs(t, err, new(&sandboxtypes.LimitExceededError{}))

	// team2 should also be at limit
	_, err = storage.Reserve(t.Context(), team2, "sandbox-4", testExecutionID, 1)
	require.ErrorAs(t, err, new(&sandboxtypes.LimitExceededError{}))
}

func TestReservation_FailedStart(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	sbxID := "failed-sandbox"

	// Reserve sandbox
	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.True(t, reserved)

	// Finish with a failure result — this should auto-release
	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, []byte("start failed")))

	// After failed start, should be able to reserve again
	reserved, err = storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.True(t, reserved)
}

func TestReservation_FailedStartWithWaiters(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	sbxID := "failed-with-waiters"
	numWaiters := 10
	failure := []byte("start failed")

	// First reservation
	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 100)
	require.NoError(t, err)
	require.True(t, reserved)

	var wg errgroup.Group

	// Multiple waiters
	for range numWaiters {
		wg.Go(func() error {
			reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 100)
			if err != nil {
				return err
			}
			if reserved {
				return errors.New("waiter should not own the start")
			}

			return nil
		})
	}

	err = wg.Wait()
	require.NoError(t, err)

	// Finish with a failure result
	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, failure))

	// All waiters should receive the failure result
	var wg2 sync.WaitGroup
	var failureCount atomic.Int32

	for range numWaiters {
		wg2.Go(func() {
			result, err := storage.WaitForStart(t.Context(), teamID, sbxID)
			if err == nil && string(result) == string(failure) {
				failureCount.Add(1)
			}
		})
	}

	wg2.Wait()
	assert.Equal(t, int32(numWaiters), failureCount.Load())
}

func TestReservation_ConcurrentReservations(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	concurrency := 100
	limit := 50

	var wg sync.WaitGroup
	var successCount atomic.Int32
	var limitExceededCount atomic.Int32

	for i := range concurrency {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sandboxID := fmt.Sprintf("sandbox-%d", idx)
			_, err := storage.Reserve(t.Context(), teamID, sandboxID, testExecutionID, limit)
			if err == nil {
				successCount.Add(1)
			} else {
				if _, ok := errors.AsType[*sandboxtypes.LimitExceededError](err); ok {
					limitExceededCount.Add(1)
				}
			}
		}(i)
	}

	wg.Wait()

	// Should have exactly 50 successful reservations and 50 limit exceeded errors
	assert.Equal(t, int32(limit), successCount.Load())
	assert.Equal(t, int32(concurrency)-int32(limit), limitExceededCount.Load())
}

func TestReservation_ConcurrentSameSandbox(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	sbxID := "concurrent-sandbox"
	concurrency := 50

	var wg errgroup.Group
	var reservedCount atomic.Int32
	var pendingCount atomic.Int32

	// Multiple goroutines try to reserve the same sandbox
	for range concurrency {
		wg.Go(func() error {
			reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
			if err != nil {
				return err
			}

			if reserved {
				reservedCount.Add(1)
			} else {
				pendingCount.Add(1)
			}

			return nil
		})
	}

	err := wg.Wait()
	require.NoError(t, err)

	// Only one should own the start, all others should join it
	assert.Equal(t, int32(1), reservedCount.Load())
	assert.Equal(t, int32(concurrency-1), pendingCount.Load())
}

func TestReservation_ConcurrentWaitAndFinish(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	sbxID := "wait-finish-sandbox"
	numWaiters := 20

	// First goroutine reserves
	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 1)
	require.NoError(t, err)
	require.True(t, reserved)

	var wg errgroup.Group

	// Multiple waiters
	for range numWaiters {
		wg.Go(func() error {
			reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 1)
			if err != nil {
				return err
			}
			if reserved {
				return errors.New("waiter should not own the start")
			}

			return nil
		})
	}

	err = wg.Wait()
	require.NoError(t, err)

	// Finish the start operation
	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, testResult))

	// All waiters should receive the result
	var wg2 sync.WaitGroup
	var successCount atomic.Int32

	for range numWaiters {
		wg2.Go(func() {
			result, err := storage.WaitForStart(t.Context(), teamID, sbxID)
			if err == nil && string(result) == string(testResult) {
				successCount.Add(1)
			}
		})
	}

	wg2.Wait()
	assert.Equal(t, int32(numWaiters), successCount.Load())
}

func TestReservation_RaceConditionStressTest(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)

	teamID := uuid.New()
	numOperations := 2000
	numSandboxes := 100
	limit := 5

	var wg sync.WaitGroup
	var operationCount atomic.Int32

	// Mix of reserve, remove, and finish operations
	for i := range numOperations {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sbxID := fmt.Sprintf("sandbox-%d", idx%numSandboxes)

			switch idx % 3 {
			case 0:
				// Reserve
				reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, limit)
				if err == nil {
					operationCount.Add(1)
					if reserved {
						// Immediately finish
						go func() {
							time.Sleep(time.Millisecond)
							_ = storage.FinishStart(context.WithoutCancel(t.Context()), teamID, sbxID, testExecutionID, testResult)
						}()
					}
				} else {
					var limitExceededError *sandboxtypes.LimitExceededError
					if errors.As(err, &limitExceededError) || errors.Is(err, sandboxtypes.ErrAlreadyExists) {
						operationCount.Add(1)
					}
				}
			case 1:
				// Remove
				_ = storage.Release(t.Context(), teamID, sbxID, testExecutionID)
				operationCount.Add(1)
			case 2:
				// Reserve again
				_, _ = storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, limit)
				operationCount.Add(1)
			}
		}(i)
	}

	wg.Wait()
	assert.Equal(t, int32(numOperations), operationCount.Load())
}

func TestReservation_ResultKeyTTL(t *testing.T) {
	t.Parallel()
	storage, client := setupTestReservationStorage(t)

	teamID := uuid.New()
	sbxID := "ttl-test"

	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.True(t, reserved)

	owners := getPendingOwnersKey(teamID.String())
	owner, err := client.HGet(t.Context(), owners, sbxID).Result()
	require.NoError(t, err)
	assert.Equal(t, testExecutionID, owner)
	// No second clock can expire the owner while the score is still pending.
	ttl, err := client.TTL(t.Context(), owners).Result()
	require.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl)

	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, testResult))
	require.ErrorIs(t, client.HGet(t.Context(), owners, sbxID).Err(), goredis.Nil)

	for _, key := range []string{getResultKey(teamID.String(), sbxID), getResultOwnerKey(teamID.String(), sbxID)} {
		ttl, err = client.TTL(t.Context(), key).Result()
		require.NoError(t, err)
		assert.Positive(t, ttl)
		assert.LessOrEqual(t, ttl, resultTTL)
	}
}

// Simulate a clock on which the start is just past its cutoff. No test
// should have to sleep through StaleTTL to reach this state.
func ageStart(t *testing.T, storage *ReservationStorage, team uuid.UUID) {
	t.Helper()

	won, err := storage.Reserve(t.Context(), team, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	require.True(t, won)
	require.NoError(t, storage.redisClient.ZAdd(t.Context(), getPendingSetKey(team.String()), goredis.Z{
		Score: float64(time.Now().Add(-StaleTTL - time.Second).Unix()), Member: testSandboxID,
	}).Err())
}

func TestReservation_LateFinish(t *testing.T) {
	t.Parallel()
	storage, counter := setupParkingReservationStorage(t)
	team := uuid.New()
	ctx := t.Context()
	ageStart(t, storage, team)

	// The start published its record, but has not sent its result. Both
	// reserve and kill clean the team while that result is in flight.
	require.NoError(t, storage.redisClient.SAdd(ctx, getStorageIndexKey(team.String()), testSandboxID).Err())
	won, err := storage.Reserve(ctx, team, "other", "other-execution", 2)
	require.NoError(t, err)
	require.True(t, won, "the expired start must not count against the limit")
	_, claimed, err := storage.ClaimKill(ctx, team, testSandboxID)
	require.NoError(t, err)
	require.False(t, claimed, "the published record still blocks deletion")

	require.NoError(t, storage.Release(ctx, team, testSandboxID, ""))
	require.NoError(t, storage.FinishStart(ctx, team, testSandboxID, "", []byte("legacy")))
	waiter := startWaiter(ctx, storage, team, testSandboxID)
	waitForParkedWaiters(t, counter, 1)
	require.NoError(t, storage.FinishStart(ctx, team, testSandboxID, testExecutionID, testResult))
	outcome := requireOutcome(t, waiter)
	require.NoError(t, outcome.err)
	assert.Equal(t, testResult, outcome.result)
}

func TestReservation_StaleStartCanBeReplaced(t *testing.T) {
	t.Parallel()
	storage, _ := setupTestReservationStorage(t)
	team := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ageStart(t, storage, team)

	won, err := storage.Reserve(ctx, team, testSandboxID, "replacement", 1)
	require.NoError(t, err)
	require.True(t, won)
	require.NoError(t, storage.FinishStart(ctx, team, testSandboxID, testExecutionID, []byte("late")))
	_, claimed, err := storage.ClaimKill(ctx, team, testSandboxID)
	require.NoError(t, err)
	require.False(t, claimed)

	require.NoError(t, storage.FinishStart(ctx, team, testSandboxID, "replacement", testResult))
	got, err := storage.WaitForStart(ctx, team, testSandboxID)
	require.NoError(t, err)
	assert.Equal(t, testResult, got)
}

func TestReservation_ClaimCancelsStaleStart(t *testing.T) {
	t.Parallel()
	storage, client := setupTestReservationStorage(t)
	team := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ageStart(t, storage, team)

	claim, claimed, err := storage.ClaimKill(ctx, team, testSandboxID)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, storage.ReleaseKillClaim(ctx, team, testSandboxID, claim))
	require.NoError(t, storage.FinishStart(ctx, team, testSandboxID, testExecutionID, testResult))
	require.ErrorIs(t, client.HGet(ctx, getPendingOwnersKey(team.String()), testSandboxID).Err(), goredis.Nil)
	_, err = storage.WaitForStart(ctx, team, testSandboxID)
	require.ErrorAs(t, err, new(*sandboxtypes.StartResultMissingError))
}

func TestReservation_StaleCompletion(t *testing.T) {
	t.Parallel()
	store, _ := setupTestReservationStorage(t)
	team := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	won, err := store.Reserve(ctx, team, testSandboxID, "first", 1)
	require.NoError(t, err)
	require.True(t, won)
	require.NoError(t, store.Release(ctx, team, testSandboxID, "first"))
	require.NoError(t, store.FinishStart(ctx, team, testSandboxID, "first", []byte("late")))
	_, err = store.WaitForStart(ctx, team, testSandboxID)
	require.ErrorAs(t, err, new(*sandboxtypes.StartResultMissingError))

	won, err = store.Reserve(ctx, team, testSandboxID, "second", 1)
	require.NoError(t, err)
	require.True(t, won)
	won, err = store.Reserve(ctx, team, testSandboxID, "joiner", 1)
	require.NoError(t, err)
	require.False(t, won)
	require.NoError(t, store.FinishStart(ctx, team, testSandboxID, "first", []byte("late")))
	_, claimed, err := store.ClaimKill(ctx, team, testSandboxID)
	require.NoError(t, err)
	require.False(t, claimed)

	require.NoError(t, store.FinishStart(ctx, team, testSandboxID, "second", testResult))
	require.NoError(t, store.FinishStart(ctx, team, testSandboxID, "second", []byte("duplicate")))
	require.NoError(t, store.Release(ctx, team, testSandboxID, "first"))
	got, err := store.WaitForStart(ctx, team, testSandboxID)
	require.NoError(t, err)
	assert.Equal(t, testResult, got)
	require.NoError(t, store.Release(ctx, team, testSandboxID, "second"))
	_, err = store.WaitForStart(ctx, team, testSandboxID)
	require.ErrorAs(t, err, new(*sandboxtypes.StartResultMissingError))
}

func TestReservation_FinishesLegacyStartDuringUpgrade(t *testing.T) {
	t.Parallel()
	store, client := setupTestReservationStorage(t)
	team := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// An old server can admit the next start during a rolling upgrade.
	// It clears the previous result, but knows nothing of its owner key.
	won, err := store.Reserve(ctx, team, testSandboxID, testExecutionID, 1)
	require.NoError(t, err)
	require.True(t, won)
	require.NoError(t, store.FinishStart(ctx, team, testSandboxID, testExecutionID, testResult))
	reserveLegacyStart(t, client, team, time.Now())
	require.NoError(t, store.Release(ctx, team, testSandboxID, testExecutionID))
	require.NoError(t, store.FinishStart(ctx, team, testSandboxID, "", testResult))
	got, err := store.WaitForStart(ctx, team, testSandboxID)
	require.NoError(t, err)
	assert.Equal(t, testResult, got)
}

func TestReservation_StalePendingCleanup(t *testing.T) {
	t.Parallel()
	_, client := setupTestReservationStorage(t)

	teamID := uuid.New()
	pendingSetKey := getPendingSetKey(teamID.String())

	// More than one batch of abandoned starts. Even the first reserve
	// must see all the free capacity before physical cleanup completes.
	ctx := t.Context()
	owners := getPendingOwnersKey(teamID.String())
	stale := float64(time.Now().Add(-3 * time.Minute).Unix())
	pipe := client.Pipeline()
	for i := range 300 {
		id := fmt.Sprintf("abandoned-%d", i)
		pipe.ZAdd(ctx, pendingSetKey, goredis.Z{Score: stale, Member: id})
		pipe.HSet(ctx, owners, id, testExecutionID)
	}
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)

	// Create a new storage instance (simulating a fresh/restarted API)
	storageInstance := newTestSandboxStorage(t, client)
	go storageInstance.Start(t.Context())
	t.Cleanup(func() { storageInstance.Close(context.WithoutCancel(t.Context())) })
	storage := NewReservationStorage(client, storageInstance.Notifier())

	reserved, err := storage.Reserve(ctx, teamID, "new-sandbox", testExecutionID, 1)
	require.NoError(t, err)
	require.True(t, reserved)
	_, claimed, err := storage.ClaimKill(ctx, teamID, "new-sandbox")
	require.NoError(t, err)
	require.False(t, claimed)

	count, err := client.ZCard(ctx, pendingSetKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)
	remaining, err := client.HGetAll(ctx, owners).Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"new-sandbox": testExecutionID}, remaining)
}

func TestCountActiveIncludesRunningAndLivePendingAcrossLegacyAndShardedLayouts(t *testing.T) {
	t.Parallel()
	storage, client := setupTestReservationStorage(t)
	teamID := uuid.New()
	teamIDStr := teamID.String()

	indexKey := storage_redis.GetSandboxStorageTeamIndexKey(teamIDStr)
	require.NoError(t, client.SAdd(t.Context(), indexKey, "sbx-run-1", "sbx-run-2").Err())

	reserved, err := storage.Reserve(t.Context(), teamID, "sbx-pending-1", "exec-pending-1", 10)
	require.NoError(t, err)
	require.True(t, reserved)

	staleTimestamp := float64(time.Now().Add(-3 * time.Minute).Unix())
	require.NoError(t, client.ZAdd(t.Context(), getPendingSetKey(teamIDStr), goredis.Z{
		Score:  staleTimestamp,
		Member: "sbx-stale-1",
	}).Err())

	count, err := CountActive(t.Context(), client, teamID)
	require.NoError(t, err)
	assert.EqualValues(t, 3, count)

	require.NoError(t, client.Set(t.Context(), teamindex.ShardedUsedKey(teamIDStr), "1", 0).Err())
	bucket0 := teamindex.BucketPrefix(teamIDStr, 0)
	bucket7 := teamindex.BucketPrefix(teamIDStr, 7)
	require.NoError(t, client.SAdd(t.Context(), bucket0.IndexKey(), "sbx-shard-run-1").Err())
	require.NoError(t, client.ZAdd(t.Context(), bucket7.PendingKey(),
		goredis.Z{Score: float64(time.Now().Unix()), Member: "sbx-shard-pending-1"},
		goredis.Z{Score: staleTimestamp, Member: "sbx-shard-stale-1"},
	).Err())

	shardedCount, err := CountActive(t.Context(), client, teamID)
	require.NoError(t, err)
	assert.EqualValues(t, 5, shardedCount)
}

func TestCountActiveCountsEachStartOnce(t *testing.T) {
	t.Parallel()

	for _, layout := range []teamindex.Layout{teamindex.LayoutLegacy, teamindex.LayoutSharded} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			storage := newTestSandboxStorage(t, client)
			t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })
			teamID := uuid.New()
			sbx := reserveUsageSandbox(t, client, teamID, usageSandboxOpts{
				sharded: layout == teamindex.LayoutSharded,
				limit:   defaultMinShardedTeamLimit,
				want:    layout,
			})
			count, err := CountActive(ctx, client, teamID)
			require.NoError(t, err)
			require.EqualValues(t, 1, count)

			require.NoError(t, storage.Add(ctx, sbx))
			count, err = CountActive(ctx, client, teamID)
			require.NoError(t, err)
			assert.EqualValues(t, 1, count, "the running sandbox and its unfinished reservation occupy one slot")

			rs := NewReservationStorage(client, noopNotifier{})
			require.NoError(t, rs.FinishStart(ctx, teamID, sbx.SandboxID, sbx.ExecutionID, testResult))
			count, err = CountActive(ctx, client, teamID)
			require.NoError(t, err)
			assert.EqualValues(t, 1, count)
		})
	}
}

func TestCountActiveAcrossShardingRollout(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	teamID := uuid.New()
	const limit = defaultMinShardedTeamLimit
	reserveUsageSandbox(t, client, teamID, usageSandboxOpts{sharded: false, limit: limit, want: teamindex.LayoutLegacy})
	reserveUsageSandbox(t, client, teamID, usageSandboxOpts{sharded: true, limit: limit - 1, want: teamindex.LayoutLegacy})
	reserveUsageSandbox(t, client, teamID, usageSandboxOpts{sharded: true, limit: limit, want: teamindex.LayoutSharded})
	reserveUsageSandbox(t, client, teamID, usageSandboxOpts{sharded: false, limit: limit, want: teamindex.LayoutLegacy})

	rs := NewReservationStorage(client, noopNotifier{})
	reserved, err := rs.Reserve(ctx, teamID, uuid.NewString(), testExecutionID, 0)
	require.ErrorAs(t, err, new(*sandboxtypes.LimitExceededError))
	require.False(t, reserved)
	count, err := CountActive(ctx, client, teamID)
	require.NoError(t, err)
	assert.EqualValues(t, 4, count)
}

func TestCountActiveAfterShardedMarkerLoss(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	storage := newTestSandboxStorage(t, client)
	t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })
	teamID := uuid.New()
	sbx := reserveUsageSandbox(t, client, teamID, usageSandboxOpts{
		sharded: true,
		limit:   defaultMinShardedTeamLimit,
		want:    teamindex.LayoutSharded,
	})
	require.NoError(t, storage.Add(ctx, sbx))
	rs := NewReservationStorage(client, noopNotifier{})
	require.NoError(t, rs.FinishStart(ctx, teamID, sbx.SandboxID, sbx.ExecutionID, testResult))
	count, err := CountActive(ctx, client, teamID)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)

	// The team slot can lose the marker while a running sandbox survives in another slot.
	removed, err := client.Del(ctx, teamindex.ShardedUsedKey(teamID.String())).Result()
	require.NoError(t, err)
	require.EqualValues(t, 1, removed)
	count, err = CountActive(ctx, client, teamID)
	require.NoError(t, err)
	assert.EqualValues(t, 1, count)
}

type usageSandboxOpts struct {
	sharded bool
	limit   int
	want    teamindex.Layout
}

func reserveUsageSandbox(t *testing.T, client goredis.UniversalClient, teamID uuid.UUID, opts usageSandboxOpts) sandboxtypes.Sandbox {
	t.Helper()

	ctx := t.Context()
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return opts.sharded
	}))
	id := uuid.NewString()
	reserved, err := rs.Reserve(ctx, teamID, id, testExecutionID, opts.limit)
	require.NoError(t, err)
	require.True(t, reserved)
	layout, ok, err := teamindex.ReadLayout(ctx, client, id)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, opts.want, layout)

	now := time.Now()

	return sandboxtypes.Sandbox{
		SandboxID:   id,
		TeamID:      teamID,
		ExecutionID: testExecutionID,
		State:       sandboxtypes.StateRunning,
		StartTime:   now,
		EndTime:     now.Add(time.Hour),
	}
}
