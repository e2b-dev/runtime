//go:build linux

package sandbox

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
