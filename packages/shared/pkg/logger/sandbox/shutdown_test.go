package sbxlogger

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDrainAfterSlowCleanupAndStalledWriter(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		lastLog := make(chan struct{})
		stop := func() {
			time.Sleep(2 * shutdownDrainTimeout)
			close(lastLog)
		}
		release := make(chan struct{})
		defer close(release)
		stalled := func(context.Context) error {
			<-release

			return nil
		}
		var delivered atomic.Bool
		healthy := func(ctx context.Context) error {
			select {
			case <-lastLog:
			default:
				return errors.New("log drain started before producer stopped")
			}
			select {
			case <-time.After(shutdownDrainTimeout / 2):
				delivered.Store(true)

				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		start := time.Now()
		err := DrainAfter(t.Context(), stop, stalled, healthy)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.True(t, delivered.Load(), "the healthy writer must have time to send the final log")
		assert.Equal(t, 3*shutdownDrainTimeout, time.Since(start))
	})
}

func TestDrainAfterForcedStopAcceptsFinishedWriter(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	writer := func(ctx context.Context) error {
		assert.ErrorIs(t, ctx.Err(), context.Canceled)

		return nil
	}
	require.NoError(t, DrainAfter(ctx, func() {}, writer))
}
