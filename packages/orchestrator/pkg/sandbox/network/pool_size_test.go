//go:build linux

package network

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

func poolWithFlags(t *testing.T, reusedSlots int) (*Pool, *ldtestdata.TestDataSource) {
	t.Helper()
	td := ldtestdata.DataSource()
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	return NewPool(2, reusedSlots, parkedStorage{}, Config{}, WithPoolSizeFlags(flags)), td
}

//nolint:paralleltest // captures warnings from the process logger
func TestPoolSizes_FlagErrorsKeepTheFallback(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	t.Cleanup(logger.ReplaceGlobals(t.Context(), logger.NewTracedLoggerFromCore(core)))
	p, td := poolWithFlags(t, 9)
	p.sizes.refresh(t.Context(), &p.closeMu)
	require.Equal(t, 2, p.sizes.newSlots)
	require.Equal(t, 9, p.sizes.Reused)
	require.Empty(t, logs.All(), "an undefined flag must not log a warning")

	td.Update(td.Flag("network-reused-slots-pool-size").ValueForAll(ldvalue.String("many")))
	p.sizes.refresh(t.Context(), &p.closeMu)
	require.Equal(t, 9, p.sizes.Reused)
	require.NotEmpty(t, logs.FilterField(zap.String("flag", "network-reused-slots-pool-size")).All())
}

func TestPoolSizes_Bounds(t *testing.T) {
	t.Parallel()

	p, td := poolWithFlags(t, 9)
	for _, tc := range []struct{ value, fresh, reused int }{
		{-1, 1, 0}, {0, 1, 0}, {300, 300, 300}, {2048, 1024, 1024},
	} {
		td.Update(td.Flag("network-new-slots-pool-size").ValueForAll(ldvalue.Int(tc.value)))
		td.Update(td.Flag("network-reused-slots-pool-size").ValueForAll(ldvalue.Int(tc.value)))
		p.sizes.refresh(t.Context(), &p.closeMu)
		assert.Equal(t, tc.fresh, p.sizes.newSlots)
		assert.Equal(t, tc.reused, p.sizes.Reused)
	}
}

func TestPoolSizes_OnlyFlagOverridesAreCapped(t *testing.T) {
	t.Parallel()

	large, td := poolWithFlags(t, 2048)
	large.sizes.refresh(t.Context(), &large.closeMu)
	require.Equal(t, 2048, cap(large.reusedSlots))
	require.Equal(t, 2048, large.sizes.Reused, "an undefined flag preserves the configured size")
	require.Equal(t, 1024, cap(large.newSlots))

	td.Update(td.Flag("network-new-slots-pool-size").ValueForAll(ldvalue.Int(2048)))
	td.Update(td.Flag("network-reused-slots-pool-size").ValueForAll(ldvalue.Int(2048)))
	large.sizes.refresh(t.Context(), &large.closeMu)
	require.Equal(t, MaxSlotsPoolSize, large.sizes.newSlots)
	require.Equal(t, MaxSlotsPoolSize, large.sizes.Reused, "a served value equal to the fallback is still an override")
}

func TestPoolSizes_RefreshWhileFullAndDrainNaturally(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		p, td := poolWithFlags(t, 9)
		p.newSlots <- newTestSlot(1)
		p.newSlots <- newTestSlot(2)
		set := func(size int) {
			td.Update(td.Flag("network-reused-slots-pool-size").ValueForAll(ldvalue.Int(size)))
		}
		keep := func() bool {
			kept, err := p.tryReuse(t.Context(), newTestSlot(3+len(p.reusedSlots)))
			require.NoError(t, err)

			return kept
		}
		set(1)
		populate(t, p)
		synctest.Wait()
		require.True(t, keep())
		set(ReusedSlotsPoolSize + 1)
		time.Sleep(29 * time.Second)
		require.False(t, keep(), "returns must use the cached limit")
		time.Sleep(time.Second)
		synctest.Wait()
		require.True(t, keep(), "the producer refreshes even when full")
		for len(p.reusedSlots) <= ReusedSlotsPoolSize {
			require.True(t, keep())
		}

		set(0)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		require.False(t, keep())
		require.Len(t, p.reusedSlots, ReusedSlotsPoolSize+1, "lowering a limit does not evict existing slots")
		require.ErrorIs(t, p.Close(WithRaisedPoolDeadline(t.Context(), time.Now())), ErrSlotsLeft,
			"the extra returned slot still needs bounded teardown")
	})
}

func TestPoolSizes_RollbackRestoresNormalShutdown(t *testing.T) {
	t.Parallel()

	p, td := poolWithFlags(t, 9)
	ctx := WithRaisedPoolDeadline(t.Context(), time.Now())
	set := func(size int) {
		td.Update(td.Flag("network-reused-slots-pool-size").ValueForAll(ldvalue.Int(size)))
		p.sizes.refresh(ctx, &p.closeMu)
	}
	set(300)
	require.True(t, HasTeardownDeadline(p.sizes.CloseContext(ctx, 0, 0)))
	set(ReusedSlotsPoolSize)
	require.False(t, HasTeardownDeadline(p.sizes.CloseContext(ctx, NewSlotsPoolSize, ReusedSlotsPoolSize)), "the earlier raise no longer matters")
}

func TestPoolSizes_NewSlotRaiseWakesIdleProducer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		p, td := poolWithFlags(t, 9)
		p.newSlots <- newTestSlot(1)
		p.newSlots <- newTestSlot(2)
		ready := make(chan bool, 1)
		p.sizes.NewSlotTaken()
		go func() { ready <- p.sizes.WaitForNewSlotRoom(t.Context(), p.done, p.newSlots, &p.closeMu) }()
		synctest.Wait()
		require.Empty(t, ready, "a stale wake must not overfill the pool")
		td.Update(td.Flag("network-new-slots-pool-size").ValueForAll(ldvalue.Int(300)))
		time.Sleep(30 * time.Second)
		synctest.Wait()
		require.Len(t, ready, 1)
		require.True(t, <-ready)
		ctx := WithRaisedPoolDeadline(t.Context(), time.Now())
		require.True(t, HasTeardownDeadline(p.sizes.CloseContext(ctx, len(p.newSlots), 0)))
	})
}

// Concurrent returns keep no more slots than the size: the size check and the
// send are one step. Each round races 16 returns for a single place.
func TestPool_ConcurrentReturnsKeepTheSize(t *testing.T) {
	t.Parallel()

	for range 1000 {
		pool := NewPool(NewSlotsPoolSize, 1, &fakeStorage{}, Config{})
		start := make(chan struct{})
		var returns sync.WaitGroup
		for i := range 16 {
			returns.Go(func() {
				<-start
				_, _ = pool.tryReuse(t.Context(), &Slot{Idx: i})
			})
		}
		close(start)
		returns.Wait()
		require.Len(t, pool.reusedSlots, 1)
	}
}
