package limit

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The two classes of these tests: first goes before second, four bursts to
// one, under 1 MiB/s in bursts of 64 KiB.
const (
	first = iota
	second
)

const (
	burst      = 64 << 10
	perBurst   = time.Second / 16
	testWeight = 4
)

func newTestByteRate() *ByteRate { return NewByteRate(1<<20, burst, testWeight, 1) }

// A waiter of the first class takes the next grant ahead of waiters of the
// second that arrived before it, and a waiter that gives up frees its place.
func TestByteRateGrantsTheFirstClassNext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		budget := newTestByteRate()
		start := time.Now()
		require.NoError(t, budget.Wait(t.Context(), second, burst))
		late := make(chan error, 2)
		go func() { late <- budget.Wait(t.Context(), second, burst) }()
		synctest.Wait()
		go func() { late <- budget.Wait(t.Context(), second, burst) }()
		synctest.Wait()
		urgent := make(chan time.Time, 1)
		go func() {
			if budget.Wait(t.Context(), first, burst) == nil {
				urgent <- time.Now()
			}
		}()
		synctest.Wait()
		short, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, budget.Wait(short, second, burst), context.DeadlineExceeded)
		require.Equal(t, perBurst, (<-urgent).Sub(start), "the first class takes the next burst")
		require.NoError(t, <-late)
		require.NoError(t, <-late)
		require.Equal(t, 3*perBurst, time.Since(start), "both classes draw on the same bytes")
	})
}

// While both classes wait, each gets its weight of every round, the second
// keeps moving, and together they are granted exactly the budget.
func TestByteRateSharesByWeight(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		budget := newTestByteRate()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		var granted [2]atomic.Int64
		waiter := func(class int) {
			for budget.Wait(ctx, class, burst) == nil {
				granted[class].Add(burst)
			}
		}
		for range 3 {
			go waiter(first)
		}
		for range 2 {
			go waiter(second)
		}
		<-ctx.Done()
		synctest.Wait()

		// The limiter's burst adds one grant, and the first and the last
		// round are partial.
		total := granted[first].Load() + granted[second].Load()
		assert.InDelta(t, 10<<20, total, burst, "ten seconds of the 1 MiB/s budget")
		assert.InDelta(t, total/(testWeight+1), granted[second].Load(), 2*burst, "the second class gets its share")
	})
}

// A budget changed between grants applies to the next one, and a request
// larger than one burst is refused instead of waiting forever.
func TestByteRateChangesAndBounds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		budget := newTestByteRate()
		require.NoError(t, budget.Wait(t.Context(), first, burst))
		budget.SetBytesPerSecond(2 << 20)
		start := time.Now()
		require.NoError(t, budget.Wait(t.Context(), first, burst))
		assert.Equal(t, perBurst/2, time.Since(start), "twice the budget halves the wait")

		require.Error(t, budget.Wait(t.Context(), first, burst+1))
	})
}

func TestByteRateResizesCreditWithoutChangingTheGrant(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		budget := newTestByteRate()
		ctx := t.Context()
		require.NoError(t, budget.Wait(ctx, first, burst))

		start := time.Now()
		budget.SetLimits(1<<20, 4*burst, 0)
		require.NoError(t, budget.Wait(ctx, first, burst))
		assert.Equal(t, perBurst, time.Since(start), "growing an empty bucket must not grant credit")
		require.Error(t, budget.Wait(ctx, first, burst+1))

		time.Sleep(time.Second)
		budget.SetBytesPerSecond(2 << 20)
		start = time.Now()
		for range 4 {
			require.NoError(t, budget.Wait(ctx, first, burst))
		}
		assert.Equal(t, time.Duration(0), time.Since(start), "a rate change preserves earned credit")

		time.Sleep(time.Second)
		budget.SetLimits(2<<20, burst/2, 0)
		start = time.Now()
		require.NoError(t, budget.Wait(ctx, first, burst))
		require.NoError(t, budget.Wait(ctx, second, burst))
		assert.Equal(t, perBurst/2, time.Since(start), "shrinking keeps one full grant and drops excess credit")
	})
}

func TestByteRateKeepsCreditForAnArrivingFirstClassWaiter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		budget := newTestByteRate()
		budget.SetLimits(1<<20, 4*burst, 8*burst)
		time.Sleep(time.Second)
		start := time.Now()
		for range 2 {
			require.NoError(t, budget.Wait(t.Context(), second, burst))
		}
		done := make(chan error, 1)
		go func() { done <- budget.Wait(t.Context(), second, burst) }()
		synctest.Wait()
		require.Empty(t, done, "lower classes leave at most half the bucket for class zero")
		require.NoError(t, budget.Wait(t.Context(), first, burst))
		assert.Equal(t, time.Duration(0), time.Since(start), "earned credit serves the new waiter immediately")

		budget.SetLimits(1<<20, 4*burst, 0)
		require.NoError(t, <-done)
		assert.Equal(t, time.Duration(0), time.Since(start), "disabling the reserve wakes a queued waiter")
		require.NoError(t, budget.Wait(t.Context(), second, burst))
		assert.Equal(t, perBurst, time.Since(start), "all classes drew from the same bucket")
	})
}

func TestByteRateServesAWeightedTurnWhileCreditIsReserved(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		budget := newTestByteRate()
		budget.SetLimits(1<<20, 4*burst, 2*burst)
		time.Sleep(time.Second)
		for range testWeight {
			require.NoError(t, budget.Wait(t.Context(), first, burst))
		}
		start := time.Now()
		served := make(chan int, 2)
		for _, class := range []int{second, first} {
			go func() {
				if budget.Wait(t.Context(), class, burst) == nil {
					served <- class
				}
			}()
			synctest.Wait()
		}
		assert.Equal(t, second, <-served, "class zero has already spent its four grants")
		assert.Equal(t, perBurst, time.Since(start), "the background turn need only earn one grant")
		assert.Equal(t, first, <-served)
	})
}
