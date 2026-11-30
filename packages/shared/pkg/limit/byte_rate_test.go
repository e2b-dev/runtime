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
