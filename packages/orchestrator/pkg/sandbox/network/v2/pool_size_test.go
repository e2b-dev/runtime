//go:build linux

package v2

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

func TestNewV2Pool_ReusePoolTakesItsSizeFromTheConfig(t *testing.T) {
	t.Parallel()

	config := testConfig()
	config.ReusedSlotsPoolSize = 250
	pool := NewV2Pool(&failingStorage{}, config, nil, nil)

	require.Equal(t, 250, pool.sizes.Reused)
}

func TestV2Pool_LiveLimitsAndImmediateRefill(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		td := ldtestdata.DataSource()
		flags, err := featureflags.NewClientWithDatasource(td)
		require.NoError(t, err)
		defer func() { _ = flags.Close(context.WithoutCancel(t.Context())) }()
		td.Update(td.Flag("network-new-slots-pool-size").ValueForAll(ldvalue.Int(1)))
		td.Update(td.Flag("network-reused-slots-pool-size").ValueForAll(ldvalue.Int(0)))
		storage := &failingStorage{}
		pool := NewV2Pool(storage, testConfig(), nil, nil, WithPoolSizeFlags(flags), WithPopulateRetryDelay(time.Second))
		pool.newSlots <- &network.Slot{Idx: 1}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go pool.Populate(ctx)
		synctest.Wait()
		require.Zero(t, storage.attempts.Load())
		reused, err := pool.tryReuse(ctx, &network.Slot{Idx: 2})
		require.NoError(t, err)
		require.False(t, reused)

		_, err = pool.take(ctx)
		require.NoError(t, err)
		synctest.Wait()
		require.Equal(t, int64(1), storage.attempts.Load(), "take must wake Populate without waiting for a refresh")
		td.Update(td.Flag("network-reused-slots-pool-size").ValueForAll(ldvalue.Int(101)))
		time.Sleep(31 * time.Second)
		synctest.Wait()
		reused, err = pool.tryReuse(ctx, &network.Slot{Idx: 2})
		require.NoError(t, err)
		require.True(t, reused, "a busy producer still refreshes both flags")
		require.ErrorIs(t, pool.Close(network.WithRaisedPoolDeadline(ctx, time.Now())), network.ErrSlotsLeft)
	})
}

func TestV2Pool_CloseBoundsExtraNewSlotsAfterDownsizing(t *testing.T) {
	t.Parallel()

	pool := NewV2Pool(&failingStorage{}, testConfig(), nil, nil)
	// The limit is back at its default, but one extra slot is still queued.
	for range network.NewSlotsPoolSize + 1 {
		pool.newSlots <- makeTestSlot(t, reserveNSTestIdx(t))
	}
	close(pool.newSlots)

	err := pool.Close(network.WithRaisedPoolDeadline(t.Context(), time.Now()))
	require.ErrorIs(t, err, network.ErrSlotsLeft)
}

// Concurrent returns keep no more slots than the size: the size check and the
// send are one step. Each round races 16 returns for a single place.
func TestV2Pool_ConcurrentReturnsKeepTheSize(t *testing.T) {
	t.Parallel()

	config := testConfig()
	config.ReusedSlotsPoolSize = 1
	for range 1000 {
		pool := NewV2Pool(&failingStorage{}, config, nil, nil)
		start := make(chan struct{})
		var returns sync.WaitGroup
		for i := range 16 {
			returns.Go(func() {
				<-start
				_, _ = pool.tryReuse(t.Context(), &network.Slot{Idx: i})
			})
		}
		close(start)
		returns.Wait()
		require.Len(t, pool.reusedSlots, 1)
	}
}
