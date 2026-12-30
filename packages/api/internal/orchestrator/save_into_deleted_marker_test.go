package orchestrator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bsm/redislock"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/cache"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

// firstMarker keeps the key of the first transition marker written, and counts
// the attempts to take the lock of a cached snapshot. With left set it also
// cuts that marker's lifetime to left, which stands for the time that the
// waits of a refused save use up before its cache clear.
type firstMarker struct {
	left time.Duration

	seen      atomic.Bool
	marker    atomic.Value
	lockTries atomic.Int64
}

func (h *firstMarker) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *firstMarker) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *firstMarker) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if args := cmd.Args(); (cmd.Name() == "evalsha" || cmd.Name() == "eval") && len(args) > 3 {
			if key, ok := args[3].(string); ok && strings.Contains(key, "lock:snapshot:last:v2:") {
				h.lockTries.Add(1)
			}
		}

		err := next(ctx, cmd)
		if marker, begins := beginsTransition(cmd); err == nil && begins && h.seen.CompareAndSwap(false, true) {
			h.marker.Store(marker)
			if h.left > 0 {
				return next(ctx, redis.NewBoolCmd(ctx, "pexpire", marker, h.left.Milliseconds()))
			}
		}

		return err
	}
}

// newStaleSnapshotFixture is a Running sandbox on a listed cluster whose
// snapshot is cached and whose record was deleted after that, and a cache
// writer that stalls: it holds the lock of that entry until it is released.
func newStaleSnapshotFixture(t *testing.T, hooks ...redis.Hook) (f refusalFixture, entryKey string, writer *redislock.Lock) {
	t.Helper()

	f = newRefusalFixture(t, true, consts.LocalClusterID, nil, hooks...)
	f.o.sandboxDataDeletionClusters = []uuid.UUID{consts.LocalClusterID}
	node := f.o.GetNode(f.sbx.ClusterID, f.sbx.NodeID)
	require.NotNil(t, node)
	node.SetSandboxClient(&saveStubClient{f: f})

	f.pausedWithTTL(t, nil, nil)
	_, err := snapshotcache.NewSnapshotCache(f.o.sqlcDB, f.client).Get(t.Context(), f.sbx.SandboxID)
	require.NoError(t, err)
	_, err = f.o.sqlcDB.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: f.sbx.TeamID, SandboxID: f.sbx.SandboxID})
	require.NoError(t, err)

	entryKey = "snapshot:last:v2:" + f.sbx.SandboxID
	writer, err = redislock.New(f.client).Obtain(t.Context(), redis_utils.GetLockKey(entryKey), time.Minute, nil)
	require.NoError(t, err)

	return f, entryKey, writer
}

// A refused save clears the sandbox's cached snapshot while it holds the
// sandbox's transition, and that clear waits for a cache writer that holds the
// entry's lock. The transition's marker can run out during the wait. A kill
// then gets past it, and a pause that finds the sandbox gone is answered from
// the cache. So the deleted record leaves the cache before the clear starts to
// wait, while the transition is still held.
func TestRefusedSave_CachedSnapshotIsGoneBeforeTheClearWaits(t *testing.T) {
	t.Parallel()

	// A fork is refused in the same branch as a snapshot.
	saves := map[string]func(t *testing.T, f refusalFixture) error{
		"snapshot": func(t *testing.T, f refusalFixture) error {
			t.Helper()
			_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: "default"})

			return err
		},
		"pause": func(t *testing.T, f refusalFixture) error {
			t.Helper()

			return f.removePause(t)
		},
	}

	for name, save := range saves {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			hook := &firstMarker{}
			f, entryKey, writer := newStaleSnapshotFixture(t, hook)
			ctx := t.Context()
			exists := func(key string) int64 {
				found, err := f.client.Exists(ctx, key).Result()
				require.NoError(t, err)

				return found
			}
			require.Equal(t, int64(1), exists(entryKey), "the cache holds the deleted record's snapshot")
			tried := hook.lockTries.Load()

			saved := make(chan error, 1)
			go func() { saved <- save(t, f) }()
			require.Eventually(t, func() bool { return hook.lockTries.Load() > tried },
				5*time.Second, 5*time.Millisecond, "the refused save waits for the cache writer")
			marker, _ := hook.marker.Load().(string)
			require.Equal(t, int64(1), exists(marker), "the transition is still held")
			require.Zero(t, exists(entryKey), "the cached snapshot is gone before the clear waits")

			// The marker runs out while the clear still waits for the writer.
			require.NoError(t, f.client.Del(ctx, marker).Err())
			require.NoError(t, f.o.RemoveSandbox(ctx, f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{
				Action: sandbox.StateActionKill,
				Reason: sandbox.KillReasonRequest,
			}), "a kill gets past the marker that ran out")
			require.ErrorIs(t, f.removePause(t), ErrSandboxNotFound, "a pause finds the sandbox gone, which is answered from the cache")
			assert.Zero(t, exists(entryKey), "the cache holds the deleted record's snapshot again")

			select {
			case err := <-saved:
				require.Fail(t, "the refused save did not wait for the cache writer", "%v", err)
			default:
			}
			require.NoError(t, writer.Release(context.WithoutCancel(ctx)))
			select {
			case err := <-saved:
				require.ErrorIs(t, err, ErrSandboxDeleted)
			case <-time.After(10 * time.Second):
				require.Fail(t, "the refused save did not end")
			}
			_, err := snapshotcache.NewSnapshotCache(f.o.sqlcDB, f.client).Get(ctx, f.sbx.SandboxID)
			require.ErrorIs(t, err, snapshotcache.ErrSnapshotNotFound)
			_, err = f.o.sandboxStore.Get(ctx, f.sbx.TeamID, f.sbx.SandboxID)
			require.ErrorIs(t, err, sandbox.ErrNotFound, "the sandbox is ended")
		})
	}
}

// A refused pause publishes its refusal when it releases the transition, after
// the cache clear. Once the marker has run out, the store has no result for a
// pause that joined and answers it as a success. So the refused pause waits
// for a cache writer no longer than a refusal's writes may take after the
// transition began. The clear runs on, and holds a drain: it removes what that
// writer wrote when the writer lets go. TestClearRefusedPause holds the waits
// themselves, on a clock of its own.
func TestRefusedPause_JoinedPauseGetsTheRefusalWhileACacheWriterStalls(t *testing.T) {
	t.Parallel()

	hook := &firstMarker{left: 5 * time.Second}
	read := make(chan struct{})
	f, entryKey, writer := newStaleSnapshotFixture(t, hook, &transitionReadHook{ready: read})
	ctx := t.Context()
	t.Cleanup(func() { _ = writer.Release(context.WithoutCancel(ctx)) })
	stale, err := f.client.Get(ctx, entryKey).Bytes()
	require.NoError(t, err)
	tried := hook.lockTries.Load()

	pause := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
	transition, _, finish, err := f.o.sandboxStore.StartRemoving(ctx, f.sbx.TeamID, f.sbx.SandboxID, pause)
	require.NoError(t, err)
	joined := make(chan error, 1)
	go func() {
		joinedCtx := context.WithValue(ctx, transitionReadContextKey{}, true)
		joined <- f.o.RemoveSandbox(joinedCtx, f.sbx.TeamID, f.sbx.SandboxID, pause)
	}()
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		require.Fail(t, "the second pause never read the transition it joins")
	}

	// What RemoveSandbox does once it holds the transition. The steps before
	// the cache clear have used up the time that a refusal's writes may take,
	// and the pause's budget ends when the pause does.
	transition.BegunAt = transition.BegunAt.Add(-refusalWriteBound)
	budget, endBudget := context.WithCancel(ctx)
	defer endBudget()
	refused := make(chan error, 1)
	sbx := transition.Sandbox
	go func() {
		_, _, err := f.o.removeSandboxFromNode(budget, &sbx, pause)
		if errors.Is(err, ErrSandboxDeleted) {
			f.o.clearRefusedPause(budget, transition)
		}
		finish(context.WithoutCancel(ctx), err)
		endBudget()
		refused <- err
	}()

	require.ErrorIs(t, <-joined, ErrSandboxDeleted, "the pause that joined is told what the refused pause was told")
	require.ErrorIs(t, <-refused, ErrSandboxDeleted)
	require.Eventually(t, func() bool { return hook.lockTries.Load() > tried },
		5*time.Second, 5*time.Millisecond, "the clear that runs on waits for the cache writer")

	waitCtx, cancelWait := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelWait()
	require.ErrorIs(t, f.o.Drain(waitCtx), context.DeadlineExceeded,
		"the clear that still waits for the cache writer must hold the drain")

	// The writer writes the deleted record back and lets go.
	require.NoError(t, f.client.Set(ctx, entryKey, stale, time.Minute).Err())
	require.NoError(t, writer.Release(context.WithoutCancel(ctx)))
	require.NoError(t, f.o.Drain(ctx), "the drain must finish once the clear does")
	found, err := f.client.Exists(ctx, entryKey).Result()
	require.NoError(t, err)
	assert.Zero(t, found, "the clear removes what the writer wrote")
}

// gatedSnapshotCache answers a drop and a clear when the test lets it.
type gatedSnapshotCache struct {
	noopSnapshotCache

	drop, clear         chan struct{}
	dropOnce, clearOnce sync.Once
	cleared             atomic.Bool
}

func (c *gatedSnapshotCache) answerDrop()  { c.dropOnce.Do(func() { close(c.drop) }) }
func (c *gatedSnapshotCache) answerClear() { c.clearOnce.Do(func() { close(c.clear) }) }

func (c *gatedSnapshotCache) Drop(context.Context, string) { <-c.drop }

func (c *gatedSnapshotCache) Invalidate(context.Context, string) {
	<-c.clear
	c.cleared.Store(true)
}

// What a refused pause waits for before it removes its record and publishes
// the refusal. The drop is waited for also when the pause gets there late, or
// a later pause would be answered from the entry; a drop the store does not
// answer gets its own limit in Redis, and no more, because the time left to
// publish the refusal is short by then. The clear waits for a cache writer and
// gets the bound only.
func TestClearRefusedPause(t *testing.T) {
	t.Parallel()

	// movedOn is how long the pause waited before it moved on.
	movedOn := func(t *testing.T, returned <-chan time.Duration) time.Duration {
		t.Helper()

		select {
		case waited := <-returned:
			return waited
		case <-time.After(time.Hour):
			require.Fail(t, "the pause never moved on")

			return 0
		}
	}

	// begun is how long ago the transition began, and each gate is whether the
	// store answers at once.
	run := func(t *testing.T, begun time.Duration, dropAnswered, clearAnswered bool, during func(t *testing.T, cache *gatedSnapshotCache, o *Orchestrator, returned <-chan time.Duration)) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			t.Helper()

			cache := &gatedSnapshotCache{drop: make(chan struct{}), clear: make(chan struct{})}
			if dropAnswered {
				cache.answerDrop()
			}
			if clearAnswered {
				cache.answerClear()
			}
			o := &Orchestrator{snapshotCache: cache}
			transition := sandbox.StateTransition{Sandbox: sandbox.Sandbox{SandboxID: "sandbox"}, BegunAt: time.Now().Add(-begun)}

			start := time.Now()
			returned := make(chan time.Duration, 1)
			go func() {
				o.clearRefusedPause(t.Context(), transition)
				returned <- time.Since(start)
			}()
			// Also after a failed check, so that nothing is left waiting.
			defer func() {
				cache.answerDrop()
				cache.answerClear()
				synctest.Wait()
				assert.True(t, cache.cleared.Load(), "the clear did not run to its end")
			}()
			during(t, cache, o, returned)
		})
	}

	t.Run("a late pause still waits for the drop", func(t *testing.T) {
		t.Parallel()

		run(t, refusalWriteBound+time.Minute, false, false, func(t *testing.T, cache *gatedSnapshotCache, _ *Orchestrator, returned <-chan time.Duration) {
			t.Helper()

			synctest.Wait()
			require.Empty(t, returned, "the pause moved on before its drop was answered")

			cache.answerDrop()
			require.Zero(t, movedOn(t, returned), "with the drop answered, a late pause does not wait for the cache writer")
			require.False(t, cache.cleared.Load())
		})
	})

	t.Run("a drop without an answer holds a late pause for as long as the drop may take", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, cache.RedisDefaultTimeout, snapshotDropWait, "the wait is the limit that SnapshotCache.Drop gives itself")
		run(t, refusalWriteBound+time.Minute, false, false, func(t *testing.T, _ *gatedSnapshotCache, _ *Orchestrator, returned <-chan time.Duration) {
			t.Helper()

			require.Equal(t, snapshotDropWait, movedOn(t, returned))
		})
	})

	t.Run("a cache writer holds the pause until the bound after the transition began", func(t *testing.T) {
		t.Parallel()

		begun := 10 * time.Second
		run(t, begun, true, false, func(t *testing.T, cache *gatedSnapshotCache, o *Orchestrator, returned <-chan time.Duration) {
			t.Helper()

			require.Equal(t, refusalWriteBound-begun, movedOn(t, returned))
			require.False(t, cache.cleared.Load(), "the clear runs on")

			var drained atomic.Bool
			go func() {
				_ = o.Drain(t.Context())
				drained.Store(true)
			}()
			synctest.Wait()
			require.False(t, drained.Load(), "the clear that runs on must hold a drain")
		})
	})

	t.Run("nothing holds the pause when the store answers", func(t *testing.T) {
		t.Parallel()

		run(t, 10*time.Second, true, true, func(t *testing.T, _ *gatedSnapshotCache, _ *Orchestrator, returned <-chan time.Duration) {
			t.Helper()

			require.Zero(t, movedOn(t, returned))
		})
	})
}

// A refused pause saved nothing into a record that is deleted, so it has no
// expiry to stamp. The stamp clears the sandbox's cached snapshot a second
// time, and that clear's wait for a cache writer is not bound by the pause's
// budget, so it could hold the refusal back.
func TestRemoveSandbox_ARefusedPauseClearsTheCachedSnapshotOnce(t *testing.T) {
	t.Parallel()

	f, client := newSaveFixture(t, consts.LocalClusterID, []uuid.UUID{consts.LocalClusterID})
	hour := time.Hour
	f.pausedWithTTL(t, &hour, &hour)
	_, err := f.o.sqlcDB.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: f.sbx.TeamID, SandboxID: f.sbx.SandboxID})
	require.NoError(t, err)

	requireEnded(t, f, client, f.removePause(t))
	client.mu.Lock()
	defer client.mu.Unlock()
	assert.Len(t, client.invalidated, 1, "the refused pause clears the cached snapshot once")
}
