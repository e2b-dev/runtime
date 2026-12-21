//go:build linux

package prefetch

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

//nolint:paralleltest // swaps package instruments for an isolated reader
func TestBufferHoldAgeTracksOutstandingBorrow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := isolatedBufferMetrics(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		buffers := newBufferManager(ctx, logger.NewNopLogger(), 2, 64, true)
		t.Cleanup(func() { buffers.close(ctx) })
		first, err := buffers.take(ctx)
		require.NoError(t, err)
		first.hold(ctx)
		first.release(ctx)
		time.Sleep(2 * time.Second)
		second, err := buffers.take(ctx)
		require.NoError(t, err)
		time.Sleep(3 * time.Second)
		assert.InDelta(t, 5.0, collectBufferMetrics(t, reader, "prefault").gauges["oldest_hold_age"], 1e-9)
		assert.Zero(t, collectBufferMetrics(t, reader, "fetch").gauges["oldest_hold_age"])
		first.release(ctx)
		assert.InDelta(t, 3.0, collectBufferMetrics(t, reader, "prefault").gauges["oldest_hold_age"], 1e-9)
		second.release(ctx)
		assert.Zero(t, collectBufferMetrics(t, reader, "prefault").gauges["oldest_hold_age"])

		reused, err := buffers.take(ctx)
		require.NoError(t, err)
		time.Sleep(time.Second)
		assert.InDelta(t, 1.0, collectBufferMetrics(t, reader, "prefault").gauges["oldest_hold_age"], 1e-9)
		reused.release(ctx)
	})
}

//nolint:paralleltest // swaps package instruments for an isolated reader
func TestBufferHoldDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name       string
		operation  func(context.Context, *fetchBuffer)
		cancel     bool
		invalid    int64
		unreturned int64
	}{
		{name: "returned", operation: func(ctx context.Context, b *fetchBuffer) { b.release(ctx) }},
		{name: "missing release", unreturned: 1},
		{name: "cancelled queued hold", cancel: true},
		{name: "double release", invalid: 1, operation: func(ctx context.Context, b *fetchBuffer) {
			b.release(ctx)
			b.release(ctx)
		}},
		{name: "hold after return", invalid: 1, operation: func(ctx context.Context, b *fetchBuffer) {
			b.release(ctx)
			b.hold(ctx)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := isolatedBufferMetrics(t)
			core, logs := observer.New(zap.WarnLevel)
			log := logger.NewTracedLoggerFromCore(core).With(logger.WithSandboxID("test-buffer-owner"))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			buffers := newBufferManager(ctx, log, 1, 64, false)
			buffer, err := buffers.take(ctx)
			require.NoError(t, err)
			if tc.operation != nil {
				tc.operation(ctx, buffer)
			}
			if tc.cancel {
				cancel()
			}
			buffers.close(ctx)
			sample := collectBufferMetrics(t, reader, "fetch")
			assert.Equal(t, tc.invalid, sample.sums["invalid_holds"])
			assert.Equal(t, tc.unreturned, sample.sums["unreturned"])
			assert.Zero(t, sample.sums["in_use"])
			assert.Zero(t, sample.sums["capacity"])
			assert.Zero(t, sample.gauges["oldest_hold_age"])
			assert.Len(t, logs.All(), int(tc.invalid+tc.unreturned))
			for _, entry := range logs.All() {
				assert.Equal(t, "test-buffer-owner", entry.ContextMap()["sandbox.id"])
			}
		})
	}
}
