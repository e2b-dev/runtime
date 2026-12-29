//go:build linux

package sandbox

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const growMiB = int64(1) << 20

func TestGuestOpsJoinWaitsForTheOperation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var ops guestOps
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- ops.run(t.Context(), func(ctx context.Context) error {
				close(entered)
				<-ctx.Done()
				<-release

				return ctx.Err()
			})
		}()
		<-entered
		joined := make(chan struct{})
		go func() { ops.stopAndJoin(); close(joined) }()
		synctest.Wait()
		select {
		case <-joined:
			require.Fail(t, "joined while the operation runs")
		default:
		}
		close(release)
		<-joined
		require.ErrorIs(t, <-done, ErrSandboxUpdateClosed)
		require.ErrorIs(t, ops.run(t.Context(), func(context.Context) error {
			assert.Fail(t, "an operation started after the stop")

			return nil
		}), ErrSandboxUpdateClosed)
	})
}

// Two grows that are admitted at once cannot have the same space.
func TestDiskBudgetConcurrentAdmission(t *testing.T) {
	t.Parallel()
	b := budgetWith(0)
	var measuring sync.WaitGroup
	measuring.Add(2)
	b.available = func(string) (int64, error) {
		measuring.Done()
		measuring.Wait() // both have read the free space, neither has a promise

		return diskBudgetReserve + 8*growMiB, nil
	}
	errs := make(chan error, 2)
	for _, id := range []string{"a", "b"} {
		go func() {
			_, err := b.admit("", id, 8*growMiB)
			errs <- err
		}()
	}
	first, second := <-errs, <-errs
	require.NotEqual(t, first == nil, second == nil, "%v, %v", first, second)
	require.ErrorIs(t, errors.Join(first, second), ErrNoDiskSpace)
}
