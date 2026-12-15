package redis

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	storage_redis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
)

// setupReservationStorageWithoutSubManager wires the reservation store so that
// PubSub messages are never delivered in-process. Used to exercise the safety-net path.
func setupReservationStorageWithoutSubManager(t *testing.T) *ReservationStorage {
	t.Helper()

	client := redis_utils.SetupInstance(t)

	storageInstance := newTestSandboxStorage(t, client)
	t.Cleanup(func() { storageInstance.Close(context.WithoutCancel(t.Context())) })

	return NewReservationStorage(client, storageInstance.Notifier())
}

const (
	// neverPoll is a fallback poll interval that outlasts the test binary.
	neverPoll = 24 * time.Hour

	// waitTimeout bounds a wait for something the test expects to happen. A
	// passing run never waits it out.
	waitTimeout = 30 * time.Second
)

// setupParkingReservationStorage returns a reservation store whose waiters
// wake only on a notification or a done context, and the counter that
// waitForParkedWaiters reads.
func setupParkingReservationStorage(t *testing.T) (*ReservationStorage, *cmdCounter) {
	t.Helper()

	client := redis_utils.SetupInstance(t)

	counter := &cmdCounter{}
	client.AddHook(counter)

	storage := startTestReservationStorage(t, client)
	storage.pollInterval = neverPoll

	return storage, counter
}

// waitForParkedWaiters blocks until count waiters on a store built by
// setupParkingReservationStorage have each finished the probe that found the
// reservation pending, whose last read is the ZSCORE. From then on a waiter
// sees a later write only when something wakes it.
func waitForParkedWaiters(t *testing.T, counter *cmdCounter, count int) {
	t.Helper()

	require.Eventually(t, func() bool {
		return counter.ZScores() >= count
	}, waitTimeout, time.Millisecond, "waiters did not finish their first probe")
}

type waitOutcome struct {
	result []byte
	err    error
}

func startWaiter(ctx context.Context, storage *ReservationStorage, teamID uuid.UUID, sandboxID string) <-chan waitOutcome {
	outcome := make(chan waitOutcome, 1)
	go func() {
		result, err := storage.WaitForStart(ctx, teamID, sandboxID)
		outcome <- waitOutcome{result: result, err: err}
	}()

	return outcome
}

func requireOutcome(t *testing.T, waiter <-chan waitOutcome) waitOutcome {
	t.Helper()

	select {
	case outcome := <-waiter:
		return outcome
	case <-time.After(waitTimeout):
		require.Fail(t, "waiter did not return")

		return waitOutcome{}
	}
}

func TestWaitForStart_WokenByFinishStartPublish(t *testing.T) {
	t.Parallel()

	storage, counter := setupParkingReservationStorage(t)
	teamID := uuid.New()
	sbxID := "pubsub-finish"

	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.False(t, reserved)

	waiter := startWaiter(t.Context(), storage, teamID, sbxID)
	waitForParkedWaiters(t, counter, 1)

	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, testResult))

	outcome := requireOutcome(t, waiter)
	require.NoError(t, outcome.err)
	assert.Equal(t, testResult, outcome.result)
}

func TestWaitForStart_WokenByReleasePublish(t *testing.T) {
	t.Parallel()

	storage, counter := setupParkingReservationStorage(t)
	teamID := uuid.New()
	sbxID := "pubsub-release"

	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.False(t, reserved)

	waiter := startWaiter(t.Context(), storage, teamID, sbxID)
	waitForParkedWaiters(t, counter, 1)

	require.NoError(t, storage.Release(t.Context(), teamID, sbxID, testExecutionID))

	outcome := requireOutcome(t, waiter)
	require.Error(t, outcome.err)
	assert.Contains(t, outcome.err.Error(), "no longer pending")
}

func TestWaitForStart_WakesAfterSandboxIDReuse(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	storage, counter := setupParkingReservationStorage(t)
	team := uuid.New()
	id := "re-reserve"
	reserved, err := storage.Reserve(ctx, team, id, "previous", 10)
	require.NoError(t, err)
	require.True(t, reserved)
	waiter := startWaiter(ctx, storage, team, id)
	waitForParkedWaiters(t, counter, 2)

	// A delayed release notification can arrive after the next owner has reserved the same ID.
	delayed := NewReservationStorage(storage.redisClient, &countingNotifier{})
	require.NoError(t, delayed.Release(ctx, team, id, "previous"))
	reserved, err = storage.Reserve(ctx, team, id, "current", 10)
	require.NoError(t, err)
	require.True(t, reserved)
	storage.notifier.Publish(ctx, getReservationRoutingKey(team.String(), id))
	require.Eventually(t, func() bool {
		return storage.redisClient.Exists(ctx, getWaiterKey(team.String(), id)).Val() == 1
	}, 2*time.Second, time.Millisecond, "successor has no waiter marker")

	require.NoError(t, storage.FinishStart(ctx, team, id, "current", testResult))
	got := requireOutcome(t, waiter)
	require.NoError(t, got.err)
	require.Equal(t, testResult, got.result)
}

func TestWaitForStart_FallbackTickerWhenPubSubMissed(t *testing.T) {
	t.Parallel()

	storage := setupReservationStorageWithoutSubManager(t)
	teamID := uuid.New()
	sbxID := "pubsub-fallback"

	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.False(t, reserved)

	// Set the result directly via the finishStartScript path; with the
	// subManager not running, no fan-out occurs. The waiter must rely on
	// the fallback ticker.
	teamIDStr := teamID.String()
	err = finishStartScript.Run(t.Context(), storage.redisClient,
		[]string{getPendingSetKey(teamIDStr), getPendingOwnersKey(teamIDStr), getResultKey(teamIDStr, sbxID), getResultOwnerKey(teamIDStr, sbxID), getWaiterKey(teamIDStr, sbxID)},
		sbxID, testResult, int(resultTTL.Seconds()), testExecutionID,
	).Err()
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := storage.WaitForStart(t.Context(), teamID, sbxID)
		done <- err
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(fallbackPollInterval + 2*time.Second):
		require.Fail(t, "fallback ticker did not resolve the wait")
	}
}

// TestWaitForStart_ResultLandedBeforeSubscribe covers the race where the
// producer finishes BEFORE the waiter calls WaitForStart. The initial
// post-subscribe GET must catch the already-present result rather than
// blocking until a wakeup that will never come.
func TestWaitForStart_ResultLandedBeforeSubscribe(t *testing.T) {
	t.Parallel()

	// No notification is delivered and no fallback poll comes, so only the
	// initial probe can return the result.
	storage := setupReservationStorageWithoutSubManager(t)
	storage.pollInterval = neverPoll

	teamID := uuid.New()
	sbxID := "pubsub-race"

	_, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)

	_, err = storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)

	// Finish BEFORE the waiter ever subscribes.
	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, testResult))

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	got, err := storage.WaitForStart(ctx, teamID, sbxID)
	require.NoError(t, err)
	assert.Equal(t, testResult, got)
}

// TestWaitForStart_ContextCancellation asserts that cancelling the context
// ends a wait that nothing else wakes.
func TestWaitForStart_ContextCancellation(t *testing.T) {
	t.Parallel()

	storage, counter := setupParkingReservationStorage(t)
	teamID := uuid.New()
	sbxID := "pubsub-cancel"

	_, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)

	reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)
	require.False(t, reserved)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	waiter := startWaiter(ctx, storage, teamID, sbxID)
	waitForParkedWaiters(t, counter, 1)

	cancel()

	require.ErrorIs(t, requireOutcome(t, waiter).err, context.Canceled)
}

// TestWaitForStart_MultipleWaitersOnePublish confirms the fan-out wakes
// every concurrent waiter from a single producer publish.
func TestWaitForStart_MultipleWaitersOnePublish(t *testing.T) {
	t.Parallel()

	storage, counter := setupParkingReservationStorage(t)
	teamID := uuid.New()
	sbxID := "pubsub-multi"
	const numWaiters = 10

	_, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 50)
	require.NoError(t, err)

	for range numWaiters {
		reserved, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 50)
		require.NoError(t, err)
		require.False(t, reserved)
	}

	waiters := make([]<-chan waitOutcome, numWaiters)
	for i := range waiters {
		waiters[i] = startWaiter(t.Context(), storage, teamID, sbxID)
	}

	waitForParkedWaiters(t, counter, numWaiters)
	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, testResult))

	for i, waiter := range waiters {
		outcome := requireOutcome(t, waiter)
		require.NoError(t, outcome.err, "waiter %d", i)
		assert.Equal(t, testResult, outcome.result, "waiter %d", i)
	}
}

func TestWaitForStart_RedisOpsBounded(t *testing.T) {
	t.Parallel()

	client := redis_utils.SetupInstance(t)

	counter := &cmdCounter{}
	client.AddHook(counter)

	storageInstance := newTestSandboxStorage(t, client)
	go storageInstance.Start(t.Context())
	t.Cleanup(func() { storageInstance.Close(context.WithoutCancel(t.Context())) })

	storage := NewReservationStorage(client, storageInstance.Notifier())

	teamID := uuid.New()
	sbxID := "pubsub-bounded"

	_, err := storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)

	_, err = storage.Reserve(t.Context(), teamID, sbxID, testExecutionID, 10)
	require.NoError(t, err)

	waiterDone := make(chan error, 1)
	go func() {
		_, err := storage.WaitForStart(t.Context(), teamID, sbxID)
		waiterDone <- err
	}()

	time.Sleep(50 * time.Millisecond)
	counter.Reset() // start counting from after the waiter has subscribed

	time.Sleep(1500 * time.Millisecond)
	require.NoError(t, storage.FinishStart(t.Context(), teamID, sbxID, testExecutionID, testResult))

	select {
	case err := <-waiterDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		require.Fail(t, "waiter did not return")
	}

	// Allow at most a handful of read ops: initial GET (+ ZSCORE legacy
	// safety net), maybe one fallback tick if it fired just before the
	// publish landed, and the post-wakeup GET. 10 is a generous ceiling
	// for the new design; the old design would blow past 50.
	got := counter.Reads()
	assert.LessOrEqual(t, got, 10,
		"expected bounded reads; got %d (regression: polling is back)", got)
}

// cmdCounter is a redis.Hook that counts the read-side operations the client
// has completed. We only care about the waiter's reads, not the producer's
// writes, so we only count GET and ZSCORE.
type cmdCounter struct {
	mu  sync.Mutex
	get int
	zs  int
}

func (c *cmdCounter) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.get = 0
	c.zs = 0
}

func (c *cmdCounter) Reads() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.get + c.zs
}

func (c *cmdCounter) ZScores() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.zs
}

func (c *cmdCounter) DialHook(next goredis.DialHook) goredis.DialHook {
	return next
}

func (c *cmdCounter) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		err := next(ctx, cmd)
		c.record(cmd)

		return err
	}
}

func (c *cmdCounter) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		err := next(ctx, cmds)
		c.record(cmds...)

		return err
	}
}

func (c *cmdCounter) record(cmds ...goredis.Cmder) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, cmd := range cmds {
		switch cmd.Name() {
		case "get":
			c.get++
		case "zscore":
			c.zs++
		}
	}
}

// Compile-time assertion that the storage Notifier satisfies the local
// Notifier seam. If this breaks, the orchestrator wiring needs to change too.
var _ Notifier = (*storage_redis.Notifier)(nil)

type countingNotifier struct {
	mu        sync.Mutex
	published int
}

func (*countingNotifier) Subscribe(string) (<-chan struct{}, func()) {
	return make(chan struct{}), func() {}
}

func (n *countingNotifier) Publish(context.Context, string) {
	n.mu.Lock()
	n.published++
	n.mu.Unlock()
}

func TestFinishStartAndRelease_UncontendedSkipPublish(t *testing.T) {
	t.Parallel()

	client := redis_utils.SetupInstance(t)
	notifier := &countingNotifier{}
	storage := NewReservationStorage(client, notifier)
	teamID := uuid.New()

	reserved, err := storage.Reserve(t.Context(), teamID, "sbx-uncontended-finish", "exec-1", 10)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, storage.FinishStart(t.Context(), teamID, "sbx-uncontended-finish", "exec-1", []byte("ok")))
	require.NoError(t, storage.Release(t.Context(), teamID, "sbx-uncontended-finish", "exec-1"))
	require.Zero(t, notifier.published)

	reserved, err = storage.Reserve(t.Context(), teamID, "sbx-uncontended-release", "exec-2", 10)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, storage.Release(t.Context(), teamID, "sbx-uncontended-release", "exec-2"))
	require.Zero(t, notifier.published)

	reserved, err = storage.Reserve(t.Context(), teamID, "sbx-contended-finish", "exec-3", 10)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, client.Set(t.Context(), getWaiterKey(teamID.String(), "sbx-contended-finish"), "1", time.Minute).Err())
	require.NoError(t, storage.FinishStart(t.Context(), teamID, "sbx-contended-finish", "exec-3", []byte("ok")))
	require.Equal(t, 1, notifier.published)

	reserved, err = storage.Reserve(t.Context(), teamID, "sbx-contended-release", "exec-4", 10)
	require.NoError(t, err)
	require.True(t, reserved)
	require.NoError(t, client.Set(t.Context(), getWaiterKey(teamID.String(), "sbx-contended-release"), "1", time.Minute).Err())
	require.NoError(t, storage.Release(t.Context(), teamID, "sbx-contended-release", "exec-4"))
	require.Equal(t, 2, notifier.published)
}

func TestFinishStartAndRelease_NonOwnerPreservesWaiterMarkerAndSkipsPublish(t *testing.T) {
	t.Parallel()

	t.Run("FinishStart", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		notifier := &countingNotifier{}
		storage := NewReservationStorage(client, notifier)
		teamID := uuid.New()
		sbxID := "sbx-nonowner-finish"

		reserved, err := storage.Reserve(ctx, teamID, sbxID, "owner-exec", 10)
		require.NoError(t, err)
		require.True(t, reserved)

		waiterKey := getWaiterKey(teamID.String(), sbxID)
		require.NoError(t, client.Set(ctx, waiterKey, "1", time.Minute).Err())

		require.NoError(t, storage.FinishStart(ctx, teamID, sbxID, "other-exec", []byte("stale")))
		require.Zero(t, notifier.published)
		require.Equal(t, int64(1), client.Exists(ctx, waiterKey).Val())

		require.NoError(t, storage.FinishStart(ctx, teamID, sbxID, "owner-exec", []byte("ok")))
		require.Equal(t, 1, notifier.published)
		require.Zero(t, client.Exists(ctx, waiterKey).Val())
	})

	t.Run("Release", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		notifier := &countingNotifier{}
		storage := NewReservationStorage(client, notifier)
		teamID := uuid.New()
		sbxID := "sbx-nonowner-release"

		reserved, err := storage.Reserve(ctx, teamID, sbxID, "owner-exec", 10)
		require.NoError(t, err)
		require.True(t, reserved)

		waiterKey := getWaiterKey(teamID.String(), sbxID)
		require.NoError(t, client.Set(ctx, waiterKey, "1", time.Minute).Err())

		require.NoError(t, storage.Release(ctx, teamID, sbxID, "other-exec"))
		require.Zero(t, notifier.published)
		require.Equal(t, int64(1), client.Exists(ctx, waiterKey).Val())

		require.NoError(t, storage.Release(ctx, teamID, sbxID, "owner-exec"))
		require.Equal(t, 1, notifier.published)
		require.Zero(t, client.Exists(ctx, waiterKey).Val())
	})
}
