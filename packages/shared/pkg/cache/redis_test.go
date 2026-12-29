package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

type testValue struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func newTestRedisCache(t *testing.T, redisClient redis.UniversalClient) *RedisCache[testValue] {
	t.Helper()

	return NewRedisCache[testValue](RedisConfig[testValue]{
		TTL:         30 * time.Second,
		RedisClient: redisClient,
		RedisPrefix: fmt.Sprintf("test:%s", t.Name()),
	})
}

func TestRedisNoPTTL_MatchesRedisBehavior(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)

	// Set a key with no expiration
	err := redisClient.Set(t.Context(), "test:no-ttl", "value", 0).Err()
	require.NoError(t, err)

	pttl := redisClient.PTTL(t.Context(), "test:no-ttl").Val()
	assert.Equal(t, redisNoPTTL, pttl, "redisNoPTTL constant should match PTTL result for a key with no expiration")
}

func TestRedisCache_RedisHit(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	key := "key1"
	expected := testValue{ID: "2", Name: "Bob"}

	// Store directly in Redis
	data, err := json.Marshal(expected)
	require.NoError(t, err)
	err = redisClient.Set(t.Context(), rc.RedisKey(key), data, 30*time.Second).Err()
	require.NoError(t, err)

	callbackCalled := false
	result, err := rc.GetOrSet(t.Context(), key, func(_ context.Context, _ string) (testValue, error) {
		callbackCalled = true

		return testValue{}, nil
	})

	require.NoError(t, err)
	assert.Equal(t, expected, result)
	assert.False(t, callbackCalled, "callback should not be called on Redis hit")
}

func TestRedisCache_CallbackFallback(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	key := "key1"
	expected := testValue{ID: "3", Name: "Charlie"}

	result, err := rc.GetOrSet(t.Context(), key, func(_ context.Context, _ string) (testValue, error) {
		return expected, nil
	})

	require.NoError(t, err)
	assert.Equal(t, expected, result)

	// Verify Redis was populated
	data, err := redisClient.Get(t.Context(), rc.RedisKey(key)).Bytes()
	require.NoError(t, err)

	var redisValue testValue
	err = json.Unmarshal(data, &redisValue)
	require.NoError(t, err)
	assert.Equal(t, expected, redisValue)
}

func TestRedisCache_RedisErrorFallthrough(t *testing.T) {
	t.Parallel()
	// Use a client pointing to a non-existent Redis
	badClient := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1", // invalid port, use IP to avoid DNS lookup
		DialTimeout: 100 * time.Millisecond,
	})
	defer badClient.Close()

	rc := NewRedisCache[testValue](RedisConfig[testValue]{
		TTL:          30 * time.Second,
		RedisClient:  badClient,
		RedisPrefix:  "test:bad",
		RedisTimeout: 200 * time.Millisecond,
	})
	defer rc.Close(t.Context())

	expected := testValue{ID: "4", Name: "Diana"}

	result, err := rc.GetOrSet(t.Context(), "key1", func(_ context.Context, _ string) (testValue, error) {
		return expected, nil
	})

	require.NoError(t, err)
	assert.Equal(t, expected, result)
}

func TestRedisCache_Delete(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	key := "key1"
	value := testValue{ID: "5", Name: "Eve"}

	// Populate Redis
	rc.Set(t.Context(), key, value)

	// Verify populated
	_, err := redisClient.Get(t.Context(), rc.RedisKey(key)).Bytes()
	require.NoError(t, err)

	// Delete
	rc.Delete(t.Context(), key)

	// Verify cleared
	_, err = redisClient.Get(t.Context(), rc.RedisKey(key)).Result()
	assert.ErrorIs(t, err, redis.Nil)
}

func TestRedisCache_TryDeleteReportsAFailedEviction(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	rc.Set(t.Context(), "key1", testValue{ID: "5", Name: "Eve"})
	require.NoError(t, rc.TryDelete(t.Context(), "key1"))

	unreachable := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	t.Cleanup(func() { _ = unreachable.Close() })
	broken := NewRedisCache[testValue](RedisConfig[testValue]{
		TTL: 30 * time.Second, RedisClient: unreachable, RedisPrefix: t.Name(),
		RedisTimeout: 200 * time.Millisecond, LockTTL: RedisLockOff,
	})
	defer broken.Close(t.Context())

	require.Error(t, broken.TryDelete(t.Context(), "key1"))
}

// A writer (GetOrSet backfill) holds the per-key lock across its SET. Delete
// must wait for that lock — even past the 5s acquire timeout used by writers —
// so the DEL is ordered after the in-flight write and stale data cannot be
// repopulated for a full TTL (e.g. a revoked API key resurrected into the auth
// cache).
func TestRedisCache_DeleteWaitsForInflightWriter(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	key := "key1"
	callbackStarted := make(chan struct{})
	writerDone := make(chan struct{})

	var eg errgroup.Group
	eg.Go(func() error {
		defer close(writerDone)
		_, err := rc.GetOrSet(t.Context(), key, func(_ context.Context, _ string) (testValue, error) {
			close(callbackStarted)
			// Hold the write lock longer than the acquire timeout writers use,
			// simulating a callback stalled on a slow backing store.
			time.Sleep(acquireLockTimeout + time.Second)

			return testValue{ID: "9", Name: "stale"}, nil
		})

		return err
	})

	<-callbackStarted
	rc.Delete(t.Context(), key)

	// Delete must have waited for the writer's lock, so by the time it
	// returns the writer's SET has already happened and been removed.
	select {
	case <-writerDone:
	default:
		require.Fail(t, "Delete returned while the writer still held the lock; the writer's SET could repopulate stale data")
	}

	require.NoError(t, eg.Wait())

	_, err := redisClient.Get(t.Context(), rc.RedisKey(key)).Result()
	assert.ErrorIs(t, err, redis.Nil, "the DEL must be ordered after the in-flight writer's SET")
}

func TestRedisCache_SetWritesRedis(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	key := "key1"
	value := testValue{ID: "7", Name: "Grace"}

	rc.Set(t.Context(), key, value)

	// Verify Redis
	data, err := redisClient.Get(t.Context(), rc.RedisKey(key)).Bytes()
	require.NoError(t, err)

	var redisValue testValue
	err = json.Unmarshal(data, &redisValue)
	require.NoError(t, err)
	assert.Equal(t, value, redisValue)
}

func TestRedisCache_Singleflight(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	var callCount atomic.Int32
	expected := testValue{ID: "8", Name: "Hank"}
	callback := func(_ context.Context, _ string) (testValue, error) { //nolint:unparam
		time.Sleep(100 * time.Millisecond)
		callCount.Add(1)

		return expected, nil
	}

	var wg errgroup.Group
	results := make([]testValue, 10)
	for i := range 10 {
		wg.Go(func() error {
			val, err := rc.GetOrSet(t.Context(), "key1", callback)
			if err != nil {
				return err
			}
			results[i] = val

			return nil
		})
	}

	err := wg.Wait()
	require.NoError(t, err)

	// All should return the same value
	for i, result := range results {
		assert.Equal(t, expected, result, "result %d mismatch", i)
	}

	// Callback should only be called once due to singleflight
	assert.Equal(t, int32(1), callCount.Load())
}

func TestRedisCache_RedisRefresh_TriggeredWhenStale(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)

	redisTTL := 10 * time.Second
	refreshInterval := 100 * time.Millisecond

	rc := NewRedisCache[testValue](RedisConfig[testValue]{
		TTL:             redisTTL,
		RefreshInterval: refreshInterval,
		RefreshTimeout:  5 * time.Second,
		RedisClient:     redisClient,
		RedisPrefix:     fmt.Sprintf("test:%s", t.Name()),
	})
	defer rc.Close(t.Context())

	key := "key1"
	staleValue := testValue{ID: "stale", Name: "StaleData"}
	freshValue := testValue{ID: "fresh", Name: "FreshData"}

	// Populate Redis with a value that has a short remaining TTL (simulating age)
	data, err := json.Marshal(staleValue)
	require.NoError(t, err)
	// Set with a TTL such that age = redisTTL - remainingTTL > refreshInterval
	remainingTTL := redisTTL - refreshInterval - 50*time.Millisecond
	err = redisClient.Set(t.Context(), rc.RedisKey(key), data, remainingTTL).Err()
	require.NoError(t, err)

	var callCount atomic.Int32
	result, err := rc.GetOrSet(t.Context(), key, func(_ context.Context, _ string) (testValue, error) {
		callCount.Add(1)

		return freshValue, nil
	})

	require.NoError(t, err)
	// Should return the stale value immediately
	assert.Equal(t, staleValue, result)

	// Wait for background refresh to complete
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		redisData, err := redisClient.Get(t.Context(), rc.RedisKey(key)).Bytes()
		if !assert.NoError(c, err) {
			return
		}
		var redisValue testValue
		err = json.Unmarshal(redisData, &redisValue)
		assert.NoError(c, err)
		assert.Equal(c, freshValue, redisValue)
	}, 2*time.Second, 50*time.Millisecond)

	assert.GreaterOrEqual(t, callCount.Load(), int32(1))
}

func TestRedisCache_RedisRefresh_UpdatesRedis(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)

	redisTTL := 10 * time.Second
	refreshInterval := 100 * time.Millisecond

	rc := NewRedisCache[testValue](RedisConfig[testValue]{
		TTL:             redisTTL,
		RefreshInterval: refreshInterval,
		RefreshTimeout:  5 * time.Second,
		RedisClient:     redisClient,
		RedisPrefix:     fmt.Sprintf("test:%s", t.Name()),
	})
	defer rc.Close(t.Context())

	key := "key1"
	staleValue := testValue{ID: "stale", Name: "StaleData"}
	freshValue := testValue{ID: "fresh", Name: "FreshData"}

	// Populate Redis with a stale entry
	data, err := json.Marshal(staleValue)
	require.NoError(t, err)
	remainingTTL := redisTTL - refreshInterval - 100*time.Millisecond
	err = redisClient.Set(t.Context(), rc.RedisKey(key), data, remainingTTL).Err()
	require.NoError(t, err)

	_, err = rc.GetOrSet(t.Context(), key, func(_ context.Context, _ string) (testValue, error) {
		return freshValue, nil
	})
	require.NoError(t, err)

	// Wait for background refresh
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		redisData, err := redisClient.Get(t.Context(), rc.RedisKey(key)).Bytes()
		if !assert.NoError(c, err) {
			return
		}
		var redisValue testValue
		err = json.Unmarshal(redisData, &redisValue)
		assert.NoError(c, err)
		assert.Equal(c, freshValue, redisValue)
	}, 2*time.Second, 50*time.Millisecond)
}

func TestRedisCache_RefreshDoesNotRecreateEvictedEntry(t *testing.T) {
	t.Parallel()
	client := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, client)
	ctx := t.Context()
	key := "key"
	rc.Set(ctx, key, testValue{Name: "cached"})

	rc.refreshRedis(ctx, key, func(ctx context.Context, key string) (testValue, error) {
		deleted, err := client.Del(ctx, rc.RedisKey(key)).Result()
		require.NoError(t, err)
		require.Equal(t, int64(1), deleted)

		return testValue{Name: "refreshed"}, nil
	})

	assert.ErrorIs(t, client.Get(ctx, rc.RedisKey(key)).Err(), redis.Nil)
}

func TestRedisCache_RedisRefresh_ErrorKeepsStaleValue(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)

	redisTTL := 10 * time.Second
	refreshInterval := 100 * time.Millisecond

	rc := NewRedisCache[testValue](RedisConfig[testValue]{
		TTL:             redisTTL,
		RefreshInterval: refreshInterval,
		RefreshTimeout:  5 * time.Second,
		RedisClient:     redisClient,
		RedisPrefix:     fmt.Sprintf("test:%s", t.Name()),
	})
	defer rc.Close(t.Context())

	key := "key1"
	staleValue := testValue{ID: "stale", Name: "StaleData"}

	// Populate Redis with a stale entry
	data, err := json.Marshal(staleValue)
	require.NoError(t, err)
	remainingTTL := redisTTL - refreshInterval - 50*time.Millisecond
	err = redisClient.Set(t.Context(), rc.RedisKey(key), data, remainingTTL).Err()
	require.NoError(t, err)

	var callCount atomic.Int32
	result, err := rc.GetOrSet(t.Context(), key, func(_ context.Context, _ string) (testValue, error) {
		callCount.Add(1)

		return testValue{}, errors.New("database unavailable")
	})

	require.NoError(t, err)
	assert.Equal(t, staleValue, result)

	// Wait for background refresh attempt to complete
	time.Sleep(200 * time.Millisecond)

	// Redis should still have the stale value (not deleted)
	redisData, err := redisClient.Get(t.Context(), rc.RedisKey(key)).Bytes()
	require.NoError(t, err)
	var redisValue testValue
	err = json.Unmarshal(redisData, &redisValue)
	require.NoError(t, err)
	assert.Equal(t, staleValue, redisValue)

	assert.GreaterOrEqual(t, callCount.Load(), int32(1))
}

func TestRedisCache_RedisRefresh_Disabled(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)

	// No RedisRefreshInterval set (defaults to 0)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	key := "key1"
	expected := testValue{ID: "no-refresh", Name: "NoRefresh"}

	// Store in Redis
	data, err := json.Marshal(expected)
	require.NoError(t, err)
	err = redisClient.Set(t.Context(), rc.RedisKey(key), data, 30*time.Second).Err()
	require.NoError(t, err)

	var callCount atomic.Int32
	result, err := rc.GetOrSet(t.Context(), key, func(_ context.Context, _ string) (testValue, error) {
		callCount.Add(1)

		return testValue{ID: "different", Name: "Different"}, nil
	})

	require.NoError(t, err)
	assert.Equal(t, expected, result)

	// Wait to make sure no background refresh happens
	time.Sleep(200 * time.Millisecond)

	// Callback should not have been called (Redis hit, no refresh)
	assert.Equal(t, int32(0), callCount.Load())
}

func TestRedisCache_DeleteByPrefix(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupContainerInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	// Populate keys with a shared prefix and one without
	rc.Set(t.Context(), "team1:sandbox-a", testValue{ID: "a", Name: "A"})
	rc.Set(t.Context(), "team1:sandbox-b", testValue{ID: "b", Name: "B"})
	rc.Set(t.Context(), "team2:sandbox-c", testValue{ID: "c", Name: "C"})

	// Delete by prefix
	deleted := rc.DeleteByPrefix(t.Context(), "team1:")

	// Should have deleted exactly the two team1 keys
	assert.Len(t, deleted, 2)
	assert.ElementsMatch(t, []string{"team1:sandbox-a", "team1:sandbox-b"}, deleted)

	// Verify team1 keys are gone
	_, err := redisClient.Get(t.Context(), rc.RedisKey("team1:sandbox-a")).Result()
	require.ErrorIs(t, err, redis.Nil)
	_, err = redisClient.Get(t.Context(), rc.RedisKey("team1:sandbox-b")).Result()
	require.ErrorIs(t, err, redis.Nil)

	// Verify team2 key still exists
	_, err = redisClient.Get(t.Context(), rc.RedisKey("team2:sandbox-c")).Result()
	assert.NoError(t, err)
}

func TestRedisCache_DeleteByPrefixDuringColdFill(t *testing.T) {
	t.Parallel()
	client := redis_utils.SetupContainerInstance(t)
	reader := newTestRedisCache(t, client)
	invalidator := newTestRedisCache(t, client)
	ctx := t.Context()
	key := "{template}:default"
	evicted := make(chan struct{})

	_, err := reader.GetOrSet(ctx, key, func(context.Context, string) (testValue, error) {
		go func() {
			invalidator.DeleteByPrefix(ctx, "{template}:")
			close(evicted)
		}()
		// Let eviction finish if it can; otherwise let the pending read finish first.
		select {
		case <-evicted:
		case <-time.After(250 * time.Millisecond):
		}

		return testValue{Name: "before"}, nil
	})
	require.NoError(t, err)
	<-evicted

	current := testValue{Name: "after"}
	got, err := reader.GetOrSet(ctx, key, func(context.Context, string) (testValue, error) { return current, nil })
	require.NoError(t, err)
	assert.Equal(t, current, got)
}

func TestRedisCache_DeleteByPrefix_NoMatches(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupContainerInstance(t)
	rc := newTestRedisCache(t, redisClient)
	defer rc.Close(t.Context())

	rc.Set(t.Context(), "key1", testValue{ID: "1", Name: "One"})

	deleted := rc.DeleteByPrefix(t.Context(), "nonexistent:")

	assert.Empty(t, deleted)

	// Original key untouched
	_, err := redisClient.Get(t.Context(), rc.RedisKey("key1")).Result()
	assert.NoError(t, err)
}

func newTestRedisCacheWithLock(t *testing.T, redisClient redis.UniversalClient) *RedisCache[testValue] {
	t.Helper()

	return NewRedisCache(RedisConfig[testValue]{
		TTL:         30 * time.Second,
		RedisClient: redisClient,
		RedisPrefix: fmt.Sprintf("test:%s", t.Name()),
	})
}

func TestRedisCache_Lock_PreventsParallelCallbacks(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)

	// Two independent cache instances (simulating two service instances) sharing the same Redis
	rc1 := newTestRedisCacheWithLock(t, redisClient)
	defer rc1.Close(t.Context())
	rc2 := newTestRedisCacheWithLock(t, redisClient)
	defer rc2.Close(t.Context())

	var callCount atomic.Int32
	expected := testValue{ID: "locked", Name: "LockedValue"}
	callback := func(_ context.Context, _ string) (testValue, error) { //nolint:unparam
		callCount.Add(1)
		// Simulate slow data fetch so the second instance has time to acquire (and wait for) the lock
		time.Sleep(200 * time.Millisecond)

		return expected, nil
	}

	var wg errgroup.Group
	var result1, result2 testValue
	wg.Go(func() error {
		v, err := rc1.GetOrSet(t.Context(), "key1", callback)
		result1 = v

		return err
	})
	wg.Go(func() error {
		// Small delay to ensure rc1 acquires the lock first
		time.Sleep(20 * time.Millisecond)
		v, err := rc2.GetOrSet(t.Context(), "key1", callback)
		result2 = v

		return err
	})

	err := wg.Wait()
	require.NoError(t, err)

	assert.Equal(t, expected, result1)
	assert.Equal(t, expected, result2)
	// Callback should only be called once — the second instance should find the value
	// in Redis after acquiring the lock (triple-check).
	assert.Equal(t, int32(1), callCount.Load())
}

func TestRedisCache_Lock_GracefulDegradation(t *testing.T) {
	t.Parallel()
	// Use a client pointing to a non-existent Redis — lock acquisition will fail
	badClient := redis.NewClient(&redis.Options{
		Addr:        "localhost:1",
		DialTimeout: 100 * time.Millisecond,
	})
	defer badClient.Close()

	rc := NewRedisCache(RedisConfig[testValue]{
		TTL:          30 * time.Second,
		RedisClient:  badClient,
		RedisPrefix:  "test:lock-degrade",
		RedisTimeout: 200 * time.Millisecond,
	})
	defer rc.Close(t.Context())

	expected := testValue{ID: "degraded", Name: "DegradedValue"}

	// Even though locking is enabled and Redis is unavailable, the callback should still execute
	result, err := rc.GetOrSet(t.Context(), "key1", func(_ context.Context, _ string) (testValue, error) {
		return expected, nil
	})

	require.NoError(t, err)
	assert.Equal(t, expected, result)
}

// Without Redis nobody can hold the entry, so one read of a key runs at a time. Those
// who ask while it runs share the next one, which begins after they asked.
func TestRedisCache_ConcurrentMissesShareOneFetchWithoutRedis(t *testing.T) {
	t.Parallel()

	badClient := redis.NewClient(&redis.Options{Addr: "localhost:1", DialTimeout: 100 * time.Millisecond})
	defer badClient.Close()
	rc := NewRedisCache(RedisConfig[testValue]{
		TTL:          30 * time.Second,
		RedisClient:  badClient,
		RedisPrefix:  t.Name(),
		RedisTimeout: 200 * time.Millisecond,
	})
	defer rc.Close(t.Context())

	const callers = 5
	var fetches, running, most atomic.Int32
	fetching, proceed := make(chan struct{}, callers), make(chan struct{})
	fetch := func(ctx context.Context, _ string) (testValue, error) {
		most.Store(max(most.Load(), running.Add(1)))
		defer running.Add(-1)
		id := fetches.Add(1)
		fetching <- struct{}{}
		<-proceed

		return testValue{ID: strconv.Itoa(int(id))}, ctx.Err()
	}
	var eg errgroup.Group
	get := func(want string) func() error {
		return func() error {
			got, err := rc.GetOrSet(t.Context(), "key1", fetch)
			if err == nil && got.ID != want {
				return fmt.Errorf("got read %s, want %s", got.ID, want)
			}

			return err
		}
	}
	eg.Go(get("1"))
	<-fetching
	for range callers - 1 {
		eg.Go(get("2"))
	}
	select {
	case <-fetching:
		assert.Fail(t, "a second read began while the first one ran")
	case <-time.After(2 * time.Second):
	}
	close(proceed)
	require.NoError(t, eg.Wait())
	assert.Equal(t, int32(2), fetches.Load())
	assert.Equal(t, int32(1), most.Load())
}

// A read that began while Redis was down holds no lock, so an invalidation by another
// replica does not wait for it. Whoever asks after the invalidation must not get it.
func TestRedisCache_ReadFromAnOutageIsNotJoinedAfterIt(t *testing.T) {
	t.Parallel()

	for name, stillDown := range map[string]bool{
		"once Redis is back":                         false,
		"while Redis is still down for this replica": true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			const key = "key1"
			older, newer := testValue{ID: "1", Name: "older"}, testValue{ID: "2", Name: "newer"}
			outage := &outage{}
			outage.down.Store(true)
			client := redis_utils.SetupInstance(t)
			client.AddHook(outage)
			rc := newTestRedisCache(t, client)
			otherReplica := context.WithValue(t.Context(), otherReplicaKey{}, true)

			var current atomic.Pointer[testValue]
			current.Store(&older)
			reading, proceed := make(chan struct{}), make(chan struct{})
			var eg errgroup.Group
			eg.Go(func() error {
				got, err := rc.GetOrSet(t.Context(), key, func(context.Context, string) (testValue, error) {
					read := *current.Load()
					close(reading)
					<-proceed

					return read, nil
				})
				assert.Equal(t, older, got)

				return err
			})
			<-reading
			outage.down.Store(stillDown)
			current.Store(&newer)
			require.NoError(t, rc.TryDelete(otherReplica, key))

			time.AfterFunc(500*time.Millisecond, func() { close(proceed) })
			got, err := rc.GetOrSet(t.Context(), key, func(context.Context, string) (testValue, error) { return *current.Load(), nil })
			require.NoError(t, err)
			assert.Equal(t, newer, got)
			require.NoError(t, eg.Wait())
			if !stillDown {
				stored, _, err := rc.getFromRedis(otherReplica, key)
				require.NoError(t, err)
				assert.Equal(t, newer, stored)
			}
		})
	}
}

// outage fails every command while down is set, except those of another replica.
type outage struct{ down atomic.Bool }

type otherReplicaKey struct{}

func (o *outage) hits(ctx context.Context) bool {
	return o.down.Load() && ctx.Value(otherReplicaKey{}) == nil
}

var errOutage = errors.New("connection refused")

func (o *outage) DialHook(next redis.DialHook) redis.DialHook { return next }

func (o *outage) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if o.hits(ctx) {
			cmd.SetErr(errOutage)

			return errOutage
		}

		return next(ctx, cmd)
	}
}

func (o *outage) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if o.hits(ctx) {
			for _, cmd := range cmds {
				cmd.SetErr(errOutage)
			}

			return errOutage
		}

		return next(ctx, cmds)
	}
}

func TestRedisCache_Lock_Disabled(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)

	rc := NewRedisCache(RedisConfig[testValue]{
		TTL:         30 * time.Second,
		RedisClient: redisClient,
		RedisPrefix: fmt.Sprintf("test:%s", t.Name()),
		LockTTL:     RedisLockOff,
	})
	defer rc.Close(t.Context())

	_, isNoop := rc.locker.(redis_utils.NoopLocker)
	assert.True(t, isNoop, "locker should be NoopLocker when LockTTL is RedisLockOff")

	expected := testValue{ID: "no-lock", Name: "NoLock"}

	result, err := rc.GetOrSet(t.Context(), "key1", func(_ context.Context, _ string) (testValue, error) {
		return expected, nil
	})

	require.NoError(t, err)
	assert.Equal(t, expected, result)
}

func TestRedisCache_GetOrSetFresh_ReplacesAStaleEntry(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCacheWithLock(t, redisClient)
	defer rc.Close(t.Context())

	rc.Set(t.Context(), "key", testValue{ID: "1", Name: "old"})
	fresh := testValue{ID: "1", Name: "new"}
	got, err := rc.GetOrSetFresh(t.Context(), "key", func(context.Context, string) (testValue, error) { return fresh, nil },
		func(v testValue) bool { return v.Name == "old" })
	require.NoError(t, err)
	assert.Equal(t, fresh, got)

	cached, _, err := rc.getFromRedis(t.Context(), "key")
	require.NoError(t, err)
	assert.Equal(t, fresh, cached, "the stale entry is replaced")
}

func TestRedisCache_GetOrSetFresh_ServesAFreshEntryWithoutWritingAStaleOne(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCacheWithLock(t, redisClient)
	defer rc.Close(t.Context())

	rc.Set(t.Context(), "key", testValue{ID: "1", Name: "old"})
	var calls atomic.Int32
	got, err := rc.GetOrSetFresh(t.Context(), "key", func(context.Context, string) (testValue, error) {
		calls.Add(1)

		return testValue{ID: "1", Name: fmt.Sprintf("read %d", calls.Load())}, nil
	}, func(testValue) bool { return true })
	require.NoError(t, err)
	assert.Equal(t, "read 2", got.Name, "an entry that stays stale is answered from the backing store")
	assert.Equal(t, int32(2), calls.Load())
}

// A refill holds the per-key lock across its read and write, so an invalidation
// that starts while the refill is reading waits for it and removes what it wrote.
func TestRedisCache_GetOrSetFresh_InvalidationDuringTheRefillWins(t *testing.T) {
	t.Parallel()
	redisClient := redis_utils.SetupInstance(t)
	rc := newTestRedisCacheWithLock(t, redisClient)
	defer rc.Close(t.Context())

	rc.Set(t.Context(), "key", testValue{ID: "1", Name: "old"})
	reading := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	callback := func(context.Context, string) (testValue, error) { //nolint:unparam // a DataCallback's shape
		once.Do(func() { close(reading) })
		<-release

		return testValue{ID: "1", Name: "read before the invalidation"}, nil
	}

	refilled := make(chan error, 1)
	go func() {
		_, err := rc.GetOrSetFresh(context.WithoutCancel(t.Context()), "key", callback, func(v testValue) bool { return v.Name == "old" })
		refilled <- err
	}()
	<-reading

	invalidated := make(chan struct{})
	go func() {
		rc.Delete(context.WithoutCancel(t.Context()), "key")
		close(invalidated)
	}()
	select {
	case <-invalidated:
		require.Fail(t, "the invalidation must wait for the refill holding the lock")
	case <-time.After(200 * time.Millisecond):
	}

	close(release)
	require.NoError(t, <-refilled)
	<-invalidated

	exists, err := redisClient.Exists(t.Context(), rc.RedisKey("key")).Result()
	require.NoError(t, err)
	assert.Zero(t, exists, "the invalidation removes what the refill wrote")
}

func TestRedisCache_DirectGetAndSetNX(t *testing.T) {
	t.Parallel()
	client := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, client)
	ctx := t.Context()
	got, err := rc.Get(ctx, "missing")
	require.ErrorIs(t, err, redis.Nil)
	require.Empty(t, got)
	value := testValue{ID: "first", Name: "original"}
	stored, err := rc.SetNX(ctx, "entry", value, time.Minute)
	require.NoError(t, err)
	require.True(t, stored)
	got, err = rc.Get(ctx, "entry")
	require.NoError(t, err)
	require.Equal(t, value, got)
	stored, err = rc.SetNX(ctx, "entry", testValue{ID: "second"}, time.Hour)
	require.NoError(t, err)
	require.False(t, stored)
	got, err = rc.Get(ctx, "entry")
	require.NoError(t, err)
	require.Equal(t, value, got)
	ttl, err := client.PTTL(ctx, rc.RedisKey("entry")).Result()
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, time.Minute)
	require.NoError(t, client.PExpire(ctx, rc.RedisKey("entry"), 0).Err())
	_, err = rc.Get(ctx, "entry")
	require.ErrorIs(t, err, redis.Nil)
}

func TestRedisCache_SetNXConcurrentWriters(t *testing.T) {
	t.Parallel()
	client := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, client)
	var writes atomic.Int32
	var winner testValue
	var group errgroup.Group
	for i := range 16 {
		group.Go(func() error {
			value := testValue{ID: fmt.Sprint(i)}
			stored, err := rc.SetNX(t.Context(), "entry", value, time.Minute)
			if stored {
				winner = value
				writes.Add(1)
			}

			return err
		})
	}
	require.NoError(t, group.Wait())
	require.EqualValues(t, 1, writes.Load())
	got, err := rc.Get(t.Context(), "entry")
	require.NoError(t, err)
	require.Equal(t, winner, got)
}

func TestRedisCache_GetInvalidJSON(t *testing.T) {
	t.Parallel()
	client := redis_utils.SetupInstance(t)
	rc := newTestRedisCache(t, client)
	require.NoError(t, client.Set(t.Context(), rc.RedisKey("entry"), `{"id":`, time.Minute).Err())
	got, err := rc.Get(t.Context(), "entry")
	require.Error(t, err)
	require.Empty(t, got)
	var syntax *json.SyntaxError
	require.ErrorAs(t, err, &syntax)
}

func TestRedisCache_SetNXRequiresPositiveTTL(t *testing.T) {
	t.Parallel()
	rc := NewRedisCache[testValue](RedisConfig[testValue]{LockTTL: RedisLockOff})
	for _, ttl := range []time.Duration{0, -time.Second} {
		stored, err := rc.SetNX(t.Context(), "entry", testValue{}, ttl)
		require.Error(t, err)
		require.False(t, stored)
	}
}

type deadlineRedisClient struct {
	redis.UniversalClient
}

func (c *deadlineRedisClient) Get(ctx context.Context, _ string) *redis.StringCmd {
	<-ctx.Done()

	return redis.NewStringResult("", ctx.Err())
}

func (c *deadlineRedisClient) SetNX(ctx context.Context, _ string, _ any, _ time.Duration) *redis.BoolCmd {
	<-ctx.Done()

	return redis.NewBoolResult(false, ctx.Err())
}

func TestRedisCache_DirectOperationsUseRedisTimeout(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"get", "set_nx"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				timeout := 20 * time.Millisecond
				rc := NewRedisCache[testValue](RedisConfig[testValue]{RedisClient: &deadlineRedisClient{}, RedisTimeout: timeout, LockTTL: RedisLockOff})
				started := time.Now()
				var err error
				if operation == "get" {
					_, err = rc.Get(t.Context(), "entry")
				} else {
					_, err = rc.SetNX(t.Context(), "entry", testValue{}, time.Minute)
				}
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, timeout, time.Since(started))
			})
		})
	}
}

func TestRedisCache_Hold(t *testing.T) {
	t.Parallel()

	const key = "key1"
	older, newer := testValue{ID: "1", Name: "older"}, testValue{ID: "2", Name: "newer"}
	answer := func(v testValue) DataCallback[testValue] {
		return func(context.Context, string) (testValue, error) { return v, nil }
	}
	stored := func(t *testing.T, rc *RedisCache[testValue]) testValue {
		t.Helper()

		v, _, err := rc.getFromRedis(t.Context(), key)
		require.NoError(t, err)

		return v
	}

	t.Run("begins after the write in flight", func(t *testing.T) {
		t.Parallel()

		rc := newTestRedisCache(t, redis_utils.SetupInstance(t))
		filling, proceed := make(chan struct{}), make(chan struct{})
		var eg errgroup.Group
		eg.Go(func() error {
			_, err := rc.GetOrSet(t.Context(), key, func(context.Context, string) (testValue, error) {
				close(filling)
				<-proceed

				return older, nil
			})

			return err
		})
		<-filling
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_, err := rc.Hold(ctx, key, time.Minute)
		require.Error(t, err, "the writer is still there")

		close(proceed)
		held, err := rc.Hold(t.Context(), key, time.Minute)
		require.NoError(t, err)
		require.NoError(t, eg.Wait())
		assert.Equal(t, older, stored(t, rc))
		require.NoError(t, held.Drop(t.Context()))
		_, _, err = rc.getFromRedis(t.Context(), key)
		require.ErrorIs(t, err, redis.Nil)
	})

	t.Run("keeps a fill out until its release", func(t *testing.T) {
		t.Parallel()

		rc := newTestRedisCache(t, redis_utils.SetupInstance(t))
		held, err := rc.Hold(t.Context(), key, time.Minute)
		require.NoError(t, err)
		got, err := rc.GetOrSet(t.Context(), key, answer(older))
		require.NoError(t, err)
		assert.Equal(t, older, got, "a reader is answered")
		_, _, err = rc.getFromRedis(t.Context(), key)
		require.ErrorIs(t, err, redis.Nil, "and stores nothing")

		held.Release(t.Context())
		_, err = rc.GetOrSet(t.Context(), key, answer(newer))
		require.NoError(t, err)
		assert.Equal(t, newer, stored(t, rc))
	})

	t.Run("a reader does not get what another read before it", func(t *testing.T) {
		t.Parallel()

		rc := newTestRedisCache(t, redis_utils.SetupInstance(t))
		held, err := rc.Hold(t.Context(), key, time.Minute)
		require.NoError(t, err)
		reading, proceed := make(chan struct{}), make(chan struct{})
		var eg errgroup.Group
		eg.Go(func() error {
			_, err := rc.GetOrSet(t.Context(), key, func(context.Context, string) (testValue, error) {
				close(reading)
				<-proceed

				return older, nil
			})

			return err
		})
		<-reading
		held.Release(t.Context())
		time.AfterFunc(500*time.Millisecond, func() { close(proceed) })
		got, err := rc.GetOrSet(t.Context(), key, answer(newer))
		require.NoError(t, err)
		assert.Equal(t, newer, got)
		require.NoError(t, eg.Wait())
		assert.Equal(t, newer, stored(t, rc))
	})

	// The last attempt to take the lock ends with the wait for it, and with an error
	// that does not say the lock was held.
	t.Run("a reader whose last attempt is cut off is not joined either", func(t *testing.T) {
		t.Parallel()

		cut := &cutLock{}
		client := redis_utils.SetupInstance(t)
		client.AddHook(cut)
		rc := newTestRedisCache(t, client)
		held, err := rc.Hold(t.Context(), key, time.Minute)
		require.NoError(t, err)
		cut.after.Store(2)
		reading, proceed := make(chan struct{}), make(chan struct{})
		var eg errgroup.Group
		eg.Go(func() error {
			_, err := rc.GetOrSet(t.Context(), key, func(context.Context, string) (testValue, error) {
				close(reading)
				<-proceed

				return older, nil
			})

			return err
		})
		<-reading
		cut.after.Store(0)
		held.Release(t.Context())
		time.AfterFunc(500*time.Millisecond, func() { close(proceed) })
		got, err := rc.GetOrSet(t.Context(), key, answer(newer))
		require.NoError(t, err)
		assert.Equal(t, newer, got)
		require.NoError(t, eg.Wait())
	})

	t.Run("a reader after it does not join the write before it", func(t *testing.T) {
		t.Parallel()

		slow := &slowRelease{released: make(chan struct{}), proceed: make(chan struct{})}
		client := redis_utils.SetupInstance(t)
		client.AddHook(slow)
		rc := newTestRedisCache(t, client)
		var eg errgroup.Group
		eg.Go(func() error {
			_, err := rc.GetOrSet(t.Context(), key, answer(older))

			return err
		})
		<-slow.released
		held, err := rc.Hold(t.Context(), key, time.Minute)
		require.NoError(t, err)
		require.NoError(t, held.Drop(t.Context()))
		time.AfterFunc(500*time.Millisecond, func() { close(slow.proceed) })
		got, err := rc.GetOrSet(t.Context(), key, answer(newer))
		require.NoError(t, err)
		assert.Equal(t, newer, got)
		require.NoError(t, eg.Wait())
	})
}

// cutLock leaves the scripts unanswered from the one numbered after on, until their
// context ends. The attempts to take a lock are scripts.
type cutLock struct {
	after, seen atomic.Int32
}

func (h *cutLock) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *cutLock) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *cutLock) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		after := h.after.Load()
		if after == 0 || !strings.HasPrefix(cmd.Name(), "eval") || h.seen.Add(1) < after {
			return next(ctx, cmd)
		}
		<-ctx.Done()
		cmd.SetErr(ctx.Err())

		return ctx.Err()
	}
}

// slowRelease delays the answer to the first script after a SET: the release of
// the writer's lock.
type slowRelease struct {
	released, proceed chan struct{}
	stored, seen      atomic.Bool
}

func (h *slowRelease) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *slowRelease) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *slowRelease) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "set" {
			h.stored.Store(true)
		}
		if err == nil && h.stored.Load() && strings.HasPrefix(cmd.Name(), "eval") && h.seen.CompareAndSwap(false, true) {
			close(h.released)
			<-h.proceed
		}

		return err
	}
}
