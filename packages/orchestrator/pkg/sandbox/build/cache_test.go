//go:build linux

package build

// Race Condition Tests:
// To reproduce the data race condition reported in the cache eviction callbacks,
// run the following tests with the race detector enabled:
//
// Run all race tests:    go test -race -v -run "TestDiffStore.*Race"
// Run first race test:   go test -race -v -run TestDiffStoreConcurrentEvictionRace
// Run second race test:  go test -race -v -run TestDiffStoreResetDeleteRace
//
// These tests simulate the race condition where multiple OnEviction callbacks
// run concurrently and both try to access the same key in the resetDelete method,
// causing a race when closing the cancel channel.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jellydator/ttlcache/v3"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	blockSize = int64(1024)
)

func newRootFSDiff(t *testing.T, cachePath, buildId string) Diff {
	t.Helper()

	localDiff, err := NewLocalDiffFile(cachePath, buildId, Rootfs)
	require.NoError(t, err)

	// Write 100 bytes to the file
	n, err := localDiff.WriteAt(make([]byte, 100), 0)
	require.NoError(t, err)
	assert.Equal(t, 100, n)

	diff, err := localDiff.CloseToDiff(blockSize)
	require.NoError(t, err)

	return diff
}

func newDiffWithAsserts(t *testing.T, cachePath, buildId string, diffType DiffType, blockSize int64) (Diff, error) {
	t.Helper()

	localDiff, err := NewLocalDiffFile(cachePath, buildId, diffType)
	if err != nil {
		return nil, err
	}

	// Write 100 bytes to the file
	n, err := localDiff.WriteAt(make([]byte, 100), 0)
	if err != nil {
		return nil, err
	}
	assert.Equal(t, 100, n)

	diff, err := localDiff.CloseToDiff(blockSize)
	if err != nil {
		return nil, err
	}

	return diff, nil
}

func TestNewDiffStore(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	flags := flagsWithMaxBuildCachePercentage(t, 90)

	store, err := NewDiffStore(
		c,
		flags,
		cachePath,
		25*time.Hour,
		60*time.Second,
	)
	require.NoError(t, err)
	assert.NotNil(t, store)
}

func TestDiffStoreTTLEviction(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	// Created outside the bubble: the client's background goroutines must not
	// join it, and flag evaluation from inside is synchronous.
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		delay := 60 * time.Second
		store, err := NewDiffStore(
			c,
			flags,
			cachePath,
			ttl,
			delay,
		)
		require.NoError(t, err)

		store.Start(t.Context())
		t.Cleanup(store.Close)

		// Add an item to the cache
		diff := newRootFSDiff(t, cachePath, "build-test-id")

		// Add an item to the cache
		store.Add(diff)

		// Expire diff
		time.Sleep(ttl + time.Second)

		found := store.Has(diff)
		assert.False(t, found)
	})
}

func TestDiffStoreRefreshTTLEviction(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		delay := 60 * time.Second
		store, err := NewDiffStore(
			c,
			flags,
			cachePath,
			ttl,
			delay,
		)
		require.NoError(t, err)

		// Add an item to the cache
		diff := newRootFSDiff(t, cachePath, "build-test-id")

		// Add an item to the cache
		store.Add(diff)

		// Refresh diff expiration
		time.Sleep(ttl / 2)
		_, ok := store.Get(diff.CacheKey())
		require.True(t, ok)

		// Try to expire diff
		time.Sleep(ttl/2 + time.Microsecond)

		// Is still in cache
		found2 := store.Has(diff)
		assert.True(t, found2)
	})
}

func TestDiffStoreDelayEviction(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	flags := flagsWithMaxBuildCachePercentage(t, 0)

	synctest.Test(t, func(t *testing.T) {
		ttl := 60 * time.Second
		delay := 4 * time.Second
		store, err := NewDiffStore(
			c,
			flags,
			cachePath,
			ttl,
			delay,
		)
		require.NoError(t, err)

		store.Start(t.Context())
		t.Cleanup(store.Close)

		// Add an item to the cache
		diff := newRootFSDiff(t, cachePath, "build-test-id")

		// Add an item to the cache
		store.Add(diff)

		// Wait for removal trigger of diff
		time.Sleep(2 * time.Second)

		// Verify still in cache
		found := store.Has(diff)
		assert.True(t, found)
		dFound := store.isBeingDeleted(diff.CacheKey())
		assert.True(t, dFound)

		// Wait for complete removal of diff
		time.Sleep(delay)

		found = store.Has(diff)
		assert.False(t, found)
		dFound = store.isBeingDeleted(diff.CacheKey())
		assert.False(t, dFound)
	})
}

func TestDiffStoreDelayEvictionAbort(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 60 * time.Second
		delay := 4 * time.Second
		store, err := NewDiffStore(
			c,
			flags,
			cachePath,
			ttl,
			delay,
		)
		require.NoError(t, err)

		// The store is deliberately not Start()ed: the disk-space eviction loop
		// would otherwise re-schedule a deletion of the diff (depending on the
		// host's actual disk usage) and race with the abort below. The delayed
		// deletion is instead scheduled explicitly via deleteOldestFromCache,
		// the same code path the eviction loop uses.

		// Add an item to the cache
		diff := newRootFSDiff(t, cachePath, "build-test-id")

		// Add an item to the cache
		store.Add(diff)

		// Schedule delayed deletion of the diff
		scheduled, err := store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.True(t, scheduled)

		// Wait a part of the delay period before aborting the removal
		time.Sleep(delay / 2)

		// Verify still in cache
		found := store.Has(diff)
		assert.True(t, found)
		dFound := store.isBeingDeleted(diff.CacheKey())
		assert.True(t, dFound)

		// Abort removal of diff
		_, ok := store.Get(diff.CacheKey())
		require.True(t, ok)

		found = store.Has(diff)
		assert.True(t, found)
		dFound = store.isBeingDeleted(diff.CacheKey())
		assert.False(t, dFound)

		// Check insufficient delay cancellation of diff and verify it's still in the cache
		// after the delay period
		time.Sleep(delay/2 + time.Second)
		found = store.Has(diff)
		assert.True(t, found)
	})
}

// fakeHolder stands in for a page server's plane: asked to release a build,
// it drops its pin unless told to refuse, and records what it was asked.
type fakeHolder struct {
	store  *DiffStore
	refuse bool
	// cannot makes CanRelease say no: the holder knows it would refuse.
	cannot bool
	mu     sync.Mutex
	asked  []DiffStoreKey
}

func (h *fakeHolder) ReleaseBuild(_ context.Context, key DiffStoreKey) error {
	h.mu.Lock()
	h.asked = append(h.asked, key)
	h.mu.Unlock()
	if h.refuse {
		return errors.New("still exporting")
	}
	h.store.Unpin(key, h)

	return nil
}

// stuckHolder never answers on its own: it returns when the store's bound
// on the call ends its context.
type stuckHolder struct {
	asked atomic.Int32
}

func (h *stuckHolder) ReleaseBuild(ctx context.Context, _ DiffStoreKey) error {
	h.asked.Add(1)
	<-ctx.Done()

	return ctx.Err()
}

// A holder that sits on its answer is cut off by the store's bound on the
// call, and holders that all do so by the round's budget: the build stays,
// and the eviction goroutine is back for its next round instead of waiting
// on another process for good.
func TestDiffStoreBoundsTheHoldersAnswers(t *testing.T) {
	t.Parallel()

	c, err := cfg.Parse()
	require.NoError(t, err)
	cachePath := t.TempDir()
	store, err := NewDiffStore(c, flagsWithMaxBuildCachePercentage(t, 100), cachePath, 60*time.Second, 4*time.Second)
	require.NoError(t, err)
	store.holderTimeout = 50 * time.Millisecond
	store.releaseBudget = 120 * time.Millisecond

	holder := &stuckHolder{}
	var keys []DiffStoreKey
	for i := range 8 {
		diff := newRootFSDiff(t, cachePath, "pressure-stuck-"+strconv.Itoa(i))
		store.Add(diff)
		store.Pin(diff.CacheKey(), holder)
		keys = append(keys, diff.CacheKey())
	}

	started := time.Now()
	require.False(t, store.releasePinned(t.Context()), "nothing was released")
	took := time.Since(started)
	require.Less(t, took, 2*time.Second, "eight stuck holders did not cost eight unbounded waits")
	asked := holder.asked.Load()
	require.Positive(t, asked)
	require.Less(t, asked, int32(len(keys)), "the round's budget ended before every candidate was asked")
	for _, key := range keys {
		require.True(t, store.isPinned(key))
		require.False(t, store.isBeingDeleted(key))
	}
}

func (h *fakeHolder) CanRelease(DiffStoreKey) bool { return !h.cannot }

func (*stuckHolder) CanRelease(DiffStoreKey) bool { return true }

func (h *fakeHolder) askedKeys() []DiffStoreKey {
	h.mu.Lock()
	defer h.mu.Unlock()

	return slices.Clone(h.asked)
}

// With nothing unpinned left, disk-pressure eviction asks the oldest pinned
// build's holder to let go and evicts it once it has; a holder that refuses
// keeps its build and the next-oldest is tried; a build two holders pin goes
// only when both have let go; a pin taken without a holder is never asked.
func TestDiffStoreReleasesPinnedBuildsUnderPressure(t *testing.T) {
	t.Parallel()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	t.Run("one holder lets go", func(t *testing.T) {
		t.Parallel()
		cachePath := t.TempDir()
		store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
		require.NoError(t, err)

		diff := newRootFSDiff(t, cachePath, "pressure-one")
		store.Add(diff)
		holder := &fakeHolder{store: store}
		store.Pin(diff.CacheKey(), holder)

		ok, err := store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []DiffStoreKey{diff.CacheKey()}, holder.askedKeys())
		require.False(t, store.isPinned(diff.CacheKey()))
		require.True(t, store.isBeingDeleted(diff.CacheKey()))
	})

	t.Run("a holder that refuses keeps its build and the next is tried", func(t *testing.T) {
		t.Parallel()
		cachePath := t.TempDir()
		store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
		require.NoError(t, err)

		oldest := newRootFSDiff(t, cachePath, "pressure-refused")
		store.Add(oldest)
		newer := newRootFSDiff(t, cachePath, "pressure-next")
		store.Add(newer)
		refusing := &fakeHolder{store: store, refuse: true}
		store.Pin(oldest.CacheKey(), refusing)
		willing := &fakeHolder{store: store}
		store.Pin(newer.CacheKey(), willing)

		ok, err := store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []DiffStoreKey{oldest.CacheKey()}, refusing.askedKeys())
		require.True(t, store.isPinned(oldest.CacheKey()), "a refusal keeps the build")
		require.False(t, store.isBeingDeleted(oldest.CacheKey()))
		require.Equal(t, []DiffStoreKey{newer.CacheKey()}, willing.askedKeys())
		require.True(t, store.isBeingDeleted(newer.CacheKey()))
	})

	t.Run("two holders, evicted only when both let go", func(t *testing.T) {
		t.Parallel()
		cachePath := t.TempDir()
		store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
		require.NoError(t, err)

		diff := newRootFSDiff(t, cachePath, "pressure-two")
		store.Add(diff)
		first := &fakeHolder{store: store}
		second := &fakeHolder{store: store, refuse: true}
		store.Pin(diff.CacheKey(), first)
		store.Pin(diff.CacheKey(), second)

		ok, err := store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.False(t, ok)
		require.True(t, store.isPinned(diff.CacheKey()), "the second holder still pins it")
		require.False(t, store.isBeingDeleted(diff.CacheKey()))

		second.refuse = false
		ok, err = store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.True(t, ok)
		require.False(t, store.isPinned(diff.CacheKey()))
		require.True(t, store.isBeingDeleted(diff.CacheKey()))
	})

	t.Run("nobody is asked while one holder knows it would refuse", func(t *testing.T) {
		t.Parallel()
		cachePath := t.TempDir()
		store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
		require.NoError(t, err)

		diff := newRootFSDiff(t, cachePath, "pressure-cannot")
		store.Add(diff)
		willing := &fakeHolder{store: store}
		busy := &fakeHolder{store: store, cannot: true}
		store.Pin(diff.CacheKey(), willing)
		store.Pin(diff.CacheKey(), busy)

		ok, err := store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.False(t, ok)
		require.Empty(t, willing.askedKeys(), "the willing holder was not asked to let go of a build that stays")
		require.Empty(t, busy.askedKeys())
		holders, _ := store.holdersOf(diff.CacheKey())
		require.Len(t, holders, 2, "both still hold it")

		busy.cannot = false
		ok, err = store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.True(t, ok)
		require.False(t, store.isPinned(diff.CacheKey()))
	})

	t.Run("a pin without a holder is never asked", func(t *testing.T) {
		t.Parallel()
		cachePath := t.TempDir()
		store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
		require.NoError(t, err)

		diff := newRootFSDiff(t, cachePath, "pressure-fixed")
		store.Add(diff)
		holder := &fakeHolder{store: store}
		store.Pin(diff.CacheKey(), nil)
		store.Pin(diff.CacheKey(), holder)

		ok, err := store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)
		require.False(t, ok)
		require.Empty(t, holder.askedKeys())
		require.True(t, store.isPinned(diff.CacheKey()))
		require.False(t, store.isBeingDeleted(diff.CacheKey()))
	})
}

// A pinned entry must be skipped by disk-pressure eviction (the next-oldest is
// chosen instead), and become eligible again once unpinned.
func TestDiffStorePinnedSkippedByEviction(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)
	store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
	require.NoError(t, err)

	oldest := newRootFSDiff(t, cachePath, "pin-oldest")
	store.Add(oldest)
	newer := newRootFSDiff(t, cachePath, "pin-newer")
	store.Add(newer)

	// Pin the oldest → eviction skips it and schedules the next-oldest.
	store.Pin(oldest.CacheKey(), nil)
	_, err = store.deleteOldestFromCache(t.Context())
	require.NoError(t, err)
	assert.False(t, store.isBeingDeleted(oldest.CacheKey()))
	assert.True(t, store.isBeingDeleted(newer.CacheKey()))

	// Unpin → the oldest is eligible again.
	store.Unpin(oldest.CacheKey(), nil)
	_, err = store.deleteOldestFromCache(t.Context())
	require.NoError(t, err)
	assert.True(t, store.isBeingDeleted(oldest.CacheKey()))
}

// keepHolder is a holder for the pins of the expiry tests: a pin taken for
// it is one a page server would hold. It is never asked to release.
type keepHolder struct{ _ byte }

// ReleaseBuild refuses: any error keeps the build, and no test asks.
func (*keepHolder) ReleaseBuild(context.Context, DiffStoreKey) error {
	return context.Canceled
}

func (*keepHolder) CanRelease(DiffStoreKey) bool { return false }

// An entry a holder pins does not expire, and pins count: a build two
// holders pinned stays until both released it, and expires on the TTL after
// that. A pin without a holder does not hold off expiry: its entry expires
// on the TTL while still pinned, which is what ends a provisional dedup that
// never settles.
func TestDiffStorePinHoldsOffExpiryAndCounts(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		store, err := NewDiffStore(c, flags, cachePath, ttl, 60*time.Second)
		require.NoError(t, err)
		store.Start(t.Context())
		t.Cleanup(store.Close)

		diff := newRootFSDiff(t, cachePath, "pin-ttl")
		store.Add(diff)
		key := diff.CacheKey()
		first, second := &keepHolder{}, &keepHolder{}
		store.Pin(key, first)
		store.Pin(key, second)
		// A pin without a holder beside them changes nothing while they hold.
		store.Pin(key, nil)

		time.Sleep(ttl + time.Second)
		assert.True(t, store.Has(diff), "an entry a holder pins does not expire")

		store.Unpin(key, first)
		time.Sleep(ttl + time.Second)
		assert.True(t, store.Has(diff), "one holder of two still pins it")

		store.Unpin(key, second)
		assert.True(t, store.isPinned(key), "the pin without a holder is still there")
		time.Sleep(ttl + time.Second)
		assert.False(t, store.Has(diff), "with no holder left it expires on the TTL, pinned or not")
		store.Unpin(key, nil)

		alone := newRootFSDiff(t, cachePath, "pin-ttl-no-holder")
		store.Add(alone)
		store.Pin(alone.CacheKey(), nil)
		time.Sleep(ttl + time.Second)
		assert.False(t, store.Has(alone), "a pin without a holder never held off expiry")
		store.Unpin(alone.CacheKey(), nil)
	})
}

// A key a holder pinned before it is cached does not expire once it is.
func TestDiffStorePinBeforeInsertHoldsOffExpiry(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 1 * time.Second
		store, err := NewDiffStore(c, flags, cachePath, ttl, 60*time.Second)
		require.NoError(t, err)
		store.Start(t.Context())
		t.Cleanup(store.Close)

		diff := newRootFSDiff(t, cachePath, "pin-first")
		holder := &keepHolder{}
		store.Pin(diff.CacheKey(), holder)
		store.Add(diff)
		time.Sleep(ttl + time.Second)
		assert.True(t, store.Has(diff))
		store.Unpin(diff.CacheKey(), holder)
		time.Sleep(ttl + time.Second)
		assert.False(t, store.Has(diff))
	})
}

// A Pin that lands after a delete was already scheduled (the Add→Pin window, or
// a Pin racing the eviction scan) must still protect the entry: the scheduled
// delete re-checks isPinned when it fires and skips the eviction, so the entry
// survives and is eligible again only once unpinned.
func TestDiffStorePinnedSurvivesScheduledDelete(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		delay := 150 * time.Millisecond
		store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, delay)
		require.NoError(t, err)

		diff := newRootFSDiff(t, cachePath, "pin-after-schedule")
		store.Add(diff)

		// Delete scheduled first (as disk pressure would), then the Pin lands.
		store.scheduleDelete(t.Context(), diff.CacheKey(), 1024)
		require.True(t, store.isBeingDeleted(diff.CacheKey()))
		store.Pin(diff.CacheKey(), nil)

		// After the delay elapses the fire-time isPinned re-check must have skipped
		// the eviction: the entry is still cached and no longer marked for deletion.
		time.Sleep(delay + time.Millisecond)
		require.False(t, store.isBeingDeleted(diff.CacheKey()))
		_, found := store.Lookup(diff.CacheKey())
		assert.True(t, found, "pinned entry must survive the scheduled delete")

		// Unpin → a freshly scheduled delete now evicts it.
		store.Unpin(diff.CacheKey(), nil)
		store.scheduleDelete(t.Context(), diff.CacheKey(), 1024)
		time.Sleep(delay + time.Millisecond)
		_, found = store.Lookup(diff.CacheKey())
		require.False(t, found)
	})
}

// The pressure scan picks an entry and records its delayed delete a moment
// later. An entry that left the cache in between has no eviction to clear the
// record, so the delayed delete clears it: the store would otherwise count
// that size as about to be freed for good.
func TestDiffStoreScheduledDeleteOfAGoneEntryClearsItsRecord(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c := mustParseCfg(t)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		delay := 150 * time.Millisecond
		store, err := NewDiffStore(c, flags, cachePath, time.Hour, delay)
		require.NoError(t, err)

		buildID := uuid.New()
		diff := newRootFSDiff(t, cachePath, buildID.String())
		store.Add(diff)

		require.True(t, store.Forget(buildID))
		synctest.Wait()
		store.scheduleDelete(t.Context(), diff.CacheKey(), 1024)

		time.Sleep(delay + time.Millisecond)
		synctest.Wait()
		assert.False(t, store.isBeingDeleted(diff.CacheKey()), "a delete of an entry that is gone must not stay pending")
	})
}

// An expired entry stays in the cache until a sweep, and reads as gone
// meanwhile. Nothing sweeps a store that is not started.
func TestDiffStoreScheduledDeleteClosesAnExpiredEntry(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c := mustParseCfg(t)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl, delay := 100*time.Millisecond, 150*time.Millisecond
		store, err := NewDiffStore(c, flags, cachePath, ttl, delay)
		require.NoError(t, err)

		diff := newRootFSDiff(t, cachePath, uuid.NewString())
		store.Add(diff)
		path, err := diff.CachePath(t.Context())
		require.NoError(t, err)
		store.scheduleDelete(t.Context(), diff.CacheKey(), 1024)

		time.Sleep(delay + time.Millisecond)
		synctest.Wait()
		assert.NoFileExists(t, path, "a scheduled delete must close an entry that expired and is not swept yet")
		assert.False(t, store.isBeingDeleted(diff.CacheKey()))
	})
}

// A build that nothing pins loses both of its data files at once, with none
// of the delay that disk pressure gives an entry, and no other build loses
// one. A pin on either file, taken for a holder or not, keeps both.
func TestDiffStoreForget(t *testing.T) {
	t.Parallel()

	c := mustParseCfg(t)
	flags := flagsWithMaxBuildCachePercentage(t, 100)

	for _, tc := range []struct {
		name      string
		pin       DiffType
		holder    PinHolder
		forgotten bool
	}{
		{name: "nothing pinned", forgotten: true},
		{name: "memfile pinned", pin: Memfile},
		{name: "rootfs pinned for a holder", pin: Rootfs, holder: &keepHolder{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cachePath := t.TempDir()

			synctest.Test(t, func(t *testing.T) {
				store, err := NewDiffStore(c, flags, cachePath, time.Hour, time.Minute)
				require.NoError(t, err)

				add := func(buildID uuid.UUID, diffType DiffType) Diff {
					diff, err := newDiffWithAsserts(t, cachePath, buildID.String(), diffType, blockSize)
					require.NoError(t, err)
					store.Add(diff)

					return diff
				}
				onDisk := func(diff Diff) bool {
					path, err := diff.CachePath(t.Context())
					require.NoError(t, err)
					_, err = os.Stat(path)

					return err == nil
				}

				buildID := uuid.New()
				files := []Diff{add(buildID, Memfile), add(buildID, Rootfs)}
				other := add(uuid.New(), Rootfs)
				if tc.pin != "" {
					store.Pin(GetDiffStoreKey(buildID.String(), tc.pin), tc.holder)
				}

				assert.Equal(t, tc.forgotten, store.Forget(buildID))
				synctest.Wait()

				for _, diff := range files {
					assert.Equal(t, !tc.forgotten, store.Has(diff), "%s is cached", diff.CacheKey())
					assert.Equal(t, !tc.forgotten, onDisk(diff), "%s is on disk", diff.CacheKey())
				}
				assert.True(t, store.Has(other), "another build's data file must stay cached")
				assert.True(t, onDisk(other), "another build's data file must stay on disk")
			})
		})
	}
}

func TestDiffStoreOldestFromCache(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	flags := flagsWithMaxBuildCachePercentage(t, 100)

	synctest.Test(t, func(t *testing.T) {
		ttl := 60 * time.Second
		delay := 4 * time.Second
		store, err := NewDiffStore(
			c,
			flags,
			cachePath,
			ttl,
			delay,
		)
		require.NoError(t, err)

		// Add items to the cache
		diff := newRootFSDiff(t, cachePath, "build-test-id")
		store.Add(diff)
		diff2 := newRootFSDiff(t, cachePath, "build-test-id-2")
		store.Add(diff2)

		found := store.Has(diff)
		assert.True(t, found)

		// Delete oldest item
		_, err = store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)

		assert.True(t, store.isBeingDeleted(diff.CacheKey()))
		// Wait for removal trigger of diff
		time.Sleep(delay + time.Second)

		// Verify oldest item is deleted
		found = store.Has(diff)
		assert.False(t, found)

		found = store.Has(diff2)
		assert.True(t, found)

		// Add another item to the cache
		diff3 := newRootFSDiff(t, cachePath, "build-test-id-3")
		store.Add(diff3)

		// Delete oldest item
		_, err = store.deleteOldestFromCache(t.Context())
		require.NoError(t, err)

		assert.True(t, store.isBeingDeleted(diff2.CacheKey()))
		// Wait for removal trigger of diff
		time.Sleep(delay + time.Second)

		// Verify oldest item is deleted
		found = store.Has(diff2)
		assert.False(t, found)

		found = store.Has(diff3)
		assert.True(t, found)
	})
}

// TestDiffStoreConcurrentEvictionRace simulates the data race condition where
// multiple eviction callbacks run concurrently and both try to close the same
// cancel channel in resetDelete method. This test should be run with the race
// detector enabled: go test -race
func TestDiffStoreConcurrentEvictionRace(t *testing.T) {
	t.Parallel()

	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	// Set to 0% to trigger disk space evictions
	flags := flagsWithMaxBuildCachePercentage(t, 0)

	// Use very short TTL and delay to trigger rapid evictions
	ttl := 10 * time.Millisecond
	delay := 50 * time.Millisecond
	store, err := NewDiffStore(
		c,
		flags,
		cachePath,
		ttl,
		delay,
	)
	require.NoError(t, err)

	store.Start(t.Context())
	t.Cleanup(store.Close)

	// Number of concurrent operations to create race conditions
	numGoroutines := 50
	numIterations := 100

	var wg sync.WaitGroup

	// Create multiple goroutines that add and remove items rapidly
	for i := range numGoroutines {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()

			for j := range numIterations {
				// Create diffs with same buildID but different iterations
				// This increases chances of race conditions
				buildID := fmt.Sprintf("build-%d", goroutineID%10) // Limit to 10 different build IDs
				diff, err := newDiffWithAsserts(t, cachePath, buildID, Rootfs, blockSize)
				if !assert.NoError(t, err) {
					continue
				}

				// Add to store
				store.Add(diff)

				// Small delay to allow TTL expiration and concurrent access
				time.Sleep(time.Microsecond * 100)

				// Try to trigger manual deletion which can race with TTL eviction
				if j%10 == 0 {
					_, err := store.deleteOldestFromCache(t.Context())
					assert.NoError(t, err)
				}

				// Occasionally try to access the item, which calls resetDelete
				if j%5 == 0 {
					store.Get(diff.CacheKey())
				}
			}
		}(i)
	}

	// Additional goroutine that continuously tries to delete oldest items
	// to increase race condition probability
	wg.Go(func() {
		for range numIterations * 2 {
			_, err = store.deleteOldestFromCache(t.Context())
			assert.NoError(t, err) //nolint:testifylint
			time.Sleep(time.Microsecond * 50)
		}
	})

	// Wait for all goroutines to complete
	wg.Wait()

	// Allow some time for pending deletions to complete
	time.Sleep(delay * 2)

	// Test passes if no race condition panic occurs
	// The race detector will catch the race if it occurs
}

// TestDiffStoreResetDeleteRace specifically targets the resetDelete method
// race condition by simulating the exact scenario from the race report
func TestDiffStoreResetDeleteRace(t *testing.T) {
	t.Parallel()

	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)

	flags := flagsWithMaxBuildCachePercentage(t, 100)

	// Very short TTL to trigger evictions quickly
	ttl := 5 * time.Millisecond
	delay := 100 * time.Millisecond
	store, err := NewDiffStore(
		c,
		flags,
		cachePath,
		ttl,
		delay,
	)
	require.NoError(t, err)

	store.Start(t.Context())
	t.Cleanup(store.Close)

	// Create a base build ID for generating test diffs
	buildID := "race-test-build"

	var wg sync.WaitGroup
	const numConcurrentOps = 100

	// Simulate the exact race condition:
	// 1. Add item to cache
	// 2. Schedule it for deletion (creates entry in pdSizes)
	// 3. Multiple goroutines try to reset the deletion simultaneously

	for i := range numConcurrentOps {
		wg.Add(1)
		go func(iteration int) {
			defer wg.Done()

			// Create a unique diff for this iteration to increase concurrency
			iterDiff, err := newDiffWithAsserts(t, cachePath, fmt.Sprintf("%s-%d", buildID, iteration), Rootfs, blockSize)
			if !assert.NoError(t, err) {
				return
			}

			// Add to store
			store.Add(iterDiff)

			// Immediately schedule for deletion to populate pdSizes
			store.scheduleDelete(t.Context(), iterDiff.CacheKey(), 1024)

			// Small random delay to desynchronize goroutines slightly
			time.Sleep(time.Duration(iteration%10) * time.Microsecond)

			// This call will trigger resetDelete, which is where the race occurs.
			// Multiple goroutines calling resetDelete on the same key can race.
			store.Get(iterDiff.CacheKey())

			// Also try direct resetDelete calls to increase race probability
			store.resetDelete(iterDiff.CacheKey())
		}(i)
	}

	// Wait for all goroutines
	wg.Wait()

	// Allow cleanup to complete
	time.Sleep(delay * 2)
}

func TestEvictionThreshold(t *testing.T) {
	t.Parallel()

	t.Run("no services falls back", func(t *testing.T) {
		t.Parallel()

		flags := flagsWithMaxBuildCachePercentage(t, 95)

		got := evictionThreshold(t.Context(), flags, nil)
		assert.Equal(t, featureflags.BuildCacheMaxUsagePercentage.Fallback(), got)
	})

	t.Run("flag can raise threshold above fallback", func(t *testing.T) {
		t.Parallel()

		flags := flagsWithMaxBuildCachePercentage(t, 95)

		got := evictionThreshold(t.Context(), flags, cfg.Services{cfg.Orchestrator})
		assert.Equal(t, 95, got)
	})

	t.Run("flag can lower threshold below fallback", func(t *testing.T) {
		t.Parallel()

		flags := flagsWithMaxBuildCachePercentage(t, 10)

		got := evictionThreshold(t.Context(), flags, cfg.Services{cfg.Orchestrator})
		assert.Equal(t, 10, got)
	})

	t.Run("lowest service threshold wins", func(t *testing.T) {
		t.Parallel()

		datastore := ldtestdata.DataSource()
		datastore.Update(
			datastore.Flag(featureflags.BuildCacheMaxUsagePercentage.String()).
				Variations(ldvalue.Int(95), ldvalue.Int(40)).
				VariationIndexForKey(featureflags.ServiceKind, string(cfg.Orchestrator), 0).
				VariationIndexForKey(featureflags.ServiceKind, string(cfg.TemplateManager), 1).
				FallthroughVariationIndex(0),
		)

		flags, err := featureflags.NewClientWithDatasource(datastore)
		require.NoError(t, err)
		t.Cleanup(func() {
			assert.NoError(t, flags.Close(context.WithoutCancel(t.Context())))
		})

		got := evictionThreshold(t.Context(), flags, cfg.Services{cfg.Orchestrator, cfg.TemplateManager})
		assert.Equal(t, 40, got)
	})
}

func flagsWithMaxBuildCachePercentage(tb testing.TB, maxBuildCachePercentage int) *featureflags.Client {
	tb.Helper()

	datastore := ldtestdata.DataSource()

	datastore.Update(
		datastore.Flag(featureflags.BuildCacheMaxUsagePercentage.String()).
			ValueForAll(ldvalue.Int(maxBuildCachePercentage)),
	)

	flags, err := featureflags.NewClientWithDatasource(datastore)
	require.NoError(tb, err)

	tb.Cleanup(func() {
		err := flags.Close(context.WithoutCancel(tb.Context()))
		assert.NoError(tb, err)
	})

	return flags
}

// uuid.Nil mapping reports cached without touching the diff store.
func TestFileIsCached_UUIDNilMappingReportsCached(t *testing.T) {
	t.Parallel()

	store, err := NewDiffStore(
		mustParseCfg(t),
		flagsWithMaxBuildCachePercentage(t, 90),
		t.TempDir(),
		time.Hour,
		time.Minute,
	)
	require.NoError(t, err)

	const size = 4096
	hdr, err := header.NewHeader(
		header.NewTemplateMetadata(uuid.Nil, size, size),
		[]header.BuildMap{{Offset: 0, Length: size, BuildId: uuid.Nil}},
	)
	require.NoError(t, err)

	m, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(t, err)
	f := NewFile(hdr, store, Memfile, nil, m)

	require.True(t, f.IsCached(t.Context(), 0, size))
}

// Uninitialized StorageDiff reports uncached without panicking or Init'ing.
func TestFileIsCached_UninitializedChunkerReportsUncached(t *testing.T) {
	t.Parallel()

	store, err := NewDiffStore(
		mustParseCfg(t),
		flagsWithMaxBuildCachePercentage(t, 90),
		t.TempDir(),
		time.Hour,
		time.Minute,
	)
	require.NoError(t, err)

	parentBuildID := uuid.New()
	const size = 4096
	hdr, err := header.NewHeader(
		header.NewTemplateMetadata(parentBuildID, size, size),
		[]header.BuildMap{{Offset: 0, Length: size, BuildId: parentBuildID}},
	)
	require.NoError(t, err)

	m, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(t, err)
	f := NewFile(hdr, store, Memfile, nil, m)

	require.False(t, f.IsCached(t.Context(), 0, size))
}

func mustParseCfg(t *testing.T) cfg.Config {
	t.Helper()
	c, err := cfg.Parse()
	require.NoError(t, err)

	return c
}

// A deferred rootfs diff whose background seal hasn't resolved must be skipped
// by disk-pressure eviction: its data methods (FileSize) block on the seal, so
// evicting it would stall the sole eviction goroutine, and a fresh, still-sealing
// snapshot is exactly what a just-resumed peer needs. Once the seal resolves the
// entry becomes evictable like any other.
func TestDiffStoreEvictionSkipsUnsealedDeferredDiff(t *testing.T) {
	t.Parallel()
	cachePath := t.TempDir()

	c, err := cfg.Parse()
	require.NoError(t, err)
	flags := flagsWithMaxBuildCachePercentage(t, 100)
	store, err := NewDiffStore(c, flags, cachePath, 60*time.Second, 4*time.Second)
	require.NoError(t, err)

	// Oldest entry: a deferred rootfs diff whose background seal hasn't resolved.
	promise := utils.NewSetOnce[Diff]()
	deferred := NewDeferredDiff(GetDiffStoreKey("deferred-unsealed", Rootfs), blockSize, promise)
	store.Add(deferred)

	// A newer, ordinary diff behind it.
	newer := newRootFSDiff(t, cachePath, "seal-newer")
	store.Add(newer)

	// Eviction must skip the unsealed deferred diff and fall through to the
	// next-oldest instead of blocking on the seal.
	ok, err := store.deleteOldestFromCache(t.Context())
	require.NoError(t, err)
	assert.True(t, ok)
	assert.False(t, store.isBeingDeleted(deferred.CacheKey()), "unsealed deferred diff must be skipped")
	assert.True(t, store.isBeingDeleted(newer.CacheKey()), "eviction must fall through to the next-oldest")

	// Once the seal resolves, the deferred diff is evictable like any other entry.
	require.NoError(t, promise.SetValue(newRootFSDiff(t, cachePath, "seal-resolved")))
	ok, err = store.deleteOldestFromCache(t.Context())
	require.NoError(t, err)
	assert.True(t, ok)
	assert.True(t, store.isBeingDeleted(deferred.CacheKey()), "sealed deferred diff must be evictable")
}

// The refresh of the entries holders pin keeps the order they were used in:
// the store picks the least recently used pinned build to ask for, and a
// refresh in any other order would make whichever entry it touched first
// look like the oldest.
func TestDiffStoreTouchKeepsTheOrderOfUse(t *testing.T) {
	t.Parallel()

	c, err := cfg.Parse()
	require.NoError(t, err)
	cachePath := t.TempDir()
	store, err := NewDiffStore(c, flagsWithMaxBuildCachePercentage(t, 100), cachePath, 60*time.Second, 4*time.Second)
	require.NoError(t, err)

	holder := &keepHolder{}
	var keys []DiffStoreKey
	for i := range 6 {
		diff := newRootFSDiff(t, cachePath, "touch-order-"+string(rune('a'+i)))
		store.Add(diff)
		store.Pin(diff.CacheKey(), holder)
		keys = append(keys, diff.CacheKey())
	}
	// Use the first two again: they are the most recent now.
	store.cache.Get(keys[0])
	store.cache.Get(keys[1])
	want := []DiffStoreKey{keys[2], keys[3], keys[4], keys[5], keys[0], keys[1]}

	order := func() []DiffStoreKey {
		var got []DiffStoreKey
		store.cache.RangeBackwards(func(item *ttlcache.Item[DiffStoreKey, Diff]) bool {
			got = append(got, item.Key())

			return true
		})

		return got
	}
	require.Equal(t, want, order(), "least recently used first, before any refresh")
	for range 3 {
		store.touchHeld(t.Context())
		require.Equal(t, want, order(), "a refresh leaves the order as it was")
	}
}
