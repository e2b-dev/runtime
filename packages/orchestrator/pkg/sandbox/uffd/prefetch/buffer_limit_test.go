//go:build linux

package prefetch

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// gatedBufferSource holds each read into a caller's buffer at gate and counts
// those reads apart from the ones made through Slice.
type gatedBufferSource struct {
	*template.Storage

	gate   chan struct{}
	reads  atomic.Int64
	slices atomic.Int64
}

func (s *gatedBufferSource) Slice(ctx context.Context, off, length int64) ([]byte, error) {
	s.slices.Add(1)

	return s.Storage.Slice(ctx, off, length)
}

func (s *gatedBufferSource) ReadAt(ctx context.Context, data []byte, off int64) (int, error) {
	s.reads.Add(1)
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-s.gate:
		return s.Storage.ReadAt(ctx, data, off)
	}
}

func isolatedBufferMetrics(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })
	m := provider.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/prefetch")
	prevCapacity, prevInUse, prevWaiters := bufferCapacity, bufferInUse, bufferWaiters
	prevWaits, prevDuration := bufferWaits, bufferWaitDuration
	prevInvalid, prevUnreturned := bufferInvalidHolds, bufferUnreturned
	prevReads := extentReadsCounter
	t.Cleanup(func() {
		extentReadsCounter = prevReads
		bufferCapacity, bufferInUse, bufferWaiters = prevCapacity, prevInUse, prevWaiters
		bufferWaits, bufferWaitDuration = prevWaits, prevDuration
		bufferInvalidHolds, bufferUnreturned = prevInvalid, prevUnreturned
	})
	bufferCapacity = utils.Must(m.Int64UpDownCounter("capacity"))
	bufferInUse = utils.Must(m.Int64UpDownCounter("in_use"))
	bufferWaiters = utils.Must(m.Int64UpDownCounter("waiters"))
	bufferWaits = utils.Must(m.Int64Counter("waits"))
	bufferWaitDuration = utils.Must(m.Float64Histogram("wait_duration"))
	bufferInvalidHolds = utils.Must(m.Int64Counter("invalid_holds"))
	bufferUnreturned = utils.Must(m.Int64Counter("unreturned"))
	extentReadsCounter = utils.Must(m.Int64Counter("extent_reads"))
	_, err := m.Float64ObservableGauge("oldest_hold_age", metric.WithFloat64Callback(bufferHolds.observe))
	require.NoError(t, err)

	return reader
}

type bufferMetricSample struct {
	sums   map[string]int64
	gauges map[string]float64
	// reads is extent_reads by path; waitResults is the wait count by result.
	reads       map[string]int64
	waitResults map[string]uint64
	waitCount   uint64
	waitTime    float64
}

func collectBufferMetrics(t *testing.T, reader *sdkmetric.ManualReader, mode string) bufferMetricSample {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	out := bufferMetricSample{
		sums: make(map[string]int64), gauges: make(map[string]float64),
		reads: make(map[string]int64), waitResults: make(map[string]uint64),
	}
	for _, scope := range rm.ScopeMetrics {
		for _, recorded := range scope.Metrics {
			switch data := recorded.Data.(type) {
			case metricdata.Gauge[float64]:
				for _, point := range data.DataPoints {
					if value, ok := point.Attributes.Value(attribute.Key("mode")); ok && value.AsString() == mode {
						out.gauges[recorded.Name] = point.Value
					}
				}
			case metricdata.Sum[int64]:
				for _, point := range data.DataPoints {
					if value, ok := point.Attributes.Value(attribute.Key("mode")); ok && value.AsString() == mode {
						out.sums[recorded.Name] += point.Value
						if path, ok := point.Attributes.Value(attribute.Key("path")); ok {
							out.reads[path.AsString()] += point.Value
						}
					}
				}
			case metricdata.Histogram[float64]:
				for _, point := range data.DataPoints {
					if value, ok := point.Attributes.Value(attribute.Key("mode")); ok && value.AsString() == mode {
						out.waitCount += point.Count
						out.waitTime += point.Sum
						result, _ := point.Attributes.Value(attribute.Key("result"))
						out.waitResults[result.AsString()] += point.Count
					}
				}
			}
		}
	}

	return out
}

//nolint:paralleltest // swaps package instruments for an isolated reader
func TestStartBufferLimitAndContentionMetrics(t *testing.T) {
	for _, tc := range []struct {
		name        string
		limit       int
		prefault    bool
		copyWorkers int
		mode        string
		cancel      bool
		capacity    int64
		waiters     int64
	}{
		{name: "fetch below workers", limit: 2, copyWorkers: 2, mode: "fetch", capacity: 2, waiters: 2},
		{name: "fetch one per worker", limit: 4, copyWorkers: 2, mode: "fetch", capacity: 4},
		{name: "prefault lends to copy queue", limit: 6, prefault: true, copyWorkers: 2, mode: "prefault", capacity: 6, waiters: 4},
		{name: "zero copy workers", limit: 4, prefault: true, mode: "fetch", capacity: 4},
		{name: "negative copy workers", limit: 4, prefault: true, copyWorkers: -1, mode: "fetch", capacity: 4},
		{name: "cancel queued copies", limit: 2, prefault: true, copyWorkers: 2, mode: "prefault", cancel: true, capacity: 2, waiters: 4},
		{name: "cap to work", limit: 1024, prefault: true, copyWorkers: 2, mode: "prefault", capacity: fetchTestBlocks},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := isolatedBufferMetrics(t)
			file, data := provisionalFile(t)
			source := &gatedBufferSource{Storage: file, gate: make(chan struct{})}
			backend := &installBackend{want: data, ready: make(chan struct{})}
			if tc.mode == "prefault" {
				close(source.gate)
			}
			p := newFetchTestPrefetcher(t, source, backend, tc.prefault)
			p.featureFlags = prefetchFlags(t, map[featureflags.IntFlag]int{
				featureflags.MemoryPrefetchMaxFetchWorkers: 4,
				featureflags.MemoryPrefetchMaxCopyWorkers:  tc.copyWorkers,
				featureflags.MemoryPrefetchMaxBuffers:      tc.limit,
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			done := make(chan error, 1)
			go func() { done <- p.Start(ctx) }()
			defer func() {
				cancel()
				select {
				case <-done:
				case <-time.After(6 * time.Second):
					assert.Fail(t, "prefetch workers did not stop")
				}
			}()

			require.Eventually(t, func() bool {
				sample := collectBufferMetrics(t, reader, tc.mode)

				return source.reads.Load() == tc.capacity && sample.sums["waiters"] == tc.waiters
			}, 3*time.Second, time.Millisecond, "buffer budget did not bound reads while consumers were blocked")
			sample := collectBufferMetrics(t, reader, tc.mode)
			assert.Equal(t, tc.capacity, sample.sums["capacity"])
			assert.Equal(t, tc.capacity, sample.sums["in_use"])
			assert.GreaterOrEqual(t, sample.sums["waits"], tc.waiters)
			assert.Positive(t, sample.gauges["oldest_hold_age"])

			switch {
			case tc.cancel:
				cancel()
			case tc.mode == "prefault":
				close(backend.ready)
			default:
				close(source.gate)
			}
			select {
			case err := <-done:
				require.NoError(t, err)
				close(done)
			case <-ctx.Done():
				if !tc.cancel {
					require.Fail(t, "prefetch did not complete after its consumers were released")
				}
				select {
				case err := <-done:
					require.NoError(t, err)
					close(done)
				case <-time.After(time.Second):
					require.Fail(t, "buffer wait ignored cancellation")
				}
			}
			after := collectBufferMetrics(t, reader, tc.mode)
			assert.Zero(t, after.sums["capacity"])
			assert.Zero(t, after.sums["in_use"])
			assert.Zero(t, after.sums["waiters"])
			assert.Zero(t, after.sums["invalid_holds"])
			assert.Zero(t, after.sums["unreturned"])
			assert.Zero(t, after.gauges["oldest_hold_age"])
			assert.GreaterOrEqual(t, after.waitCount, uint64(tc.waiters))
			if tc.waiters > 0 {
				assert.Positive(t, after.waitTime)
			}
			assert.EqualValues(t, after.sums["waits"], after.waitCount, "every wait records how it ended")
			assert.Zero(t, after.waitResults["timeout"])
			if tc.cancel {
				assert.GreaterOrEqual(t, after.waitResults["cancelled"], uint64(tc.waiters))
			} else {
				assert.Equal(t, after.waitCount, after.waitResults["acquired"], "a completed run's waits all got a buffer")
				assert.Equal(t, map[string]int64{"view": 0, "buffer": fetchTestBlocks, "slice": 0}, after.reads)
			}
			assert.Equal(t, tc.prefault, p.Prefault, "effective run mode must not replace the requested configuration")
			if !tc.cancel {
				assert.EqualValues(t, fetchTestBlocks, source.reads.Load())
				if tc.mode == "prefault" {
					assert.EqualValues(t, fetchTestBlocks, backend.installed.Load())
					assert.Zero(t, backend.mismatched.Load())
				} else {
					assert.Zero(t, backend.installed.Load(), "fetch-only runs must not install pages")
				}
			}
		})
	}
}

// Without a buffer limit a run has no buffers to wait for: every extent is
// read through the source's Slice before the guest is ready.
//
//nolint:paralleltest // swaps package instruments for an isolated reader
func TestStartWithoutBufferLimitReadsThroughSlice(t *testing.T) {
	for name, limit := range map[string]map[featureflags.IntFlag]int{
		"fallback": nil,
		"negative": {featureflags.MemoryPrefetchMaxBuffers: -1},
	} {
		t.Run(name, func(t *testing.T) {
			reader := isolatedBufferMetrics(t)
			file, data := provisionalFile(t)
			source := &gatedBufferSource{Storage: file, gate: make(chan struct{})}
			backend := &installBackend{want: data, ready: make(chan struct{})}
			p := newFetchTestPrefetcher(t, source, backend, true)
			p.featureFlags = prefetchFlags(t, limit)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- p.Start(ctx) }()
			defer func() {
				cancel()
				select {
				case <-done:
				case <-time.After(6 * time.Second):
					assert.Fail(t, "prefetch workers did not stop")
				}
			}()

			require.Eventually(t, func() bool { return source.slices.Load() == fetchTestBlocks },
				3*time.Second, time.Millisecond, "the fetch phase waited for the guest")
			running := collectBufferMetrics(t, reader, "prefault")
			assert.Zero(t, running.sums["capacity"])
			assert.Zero(t, running.sums["waits"])
			assert.Zero(t, source.reads.Load(), "an extent was read into a reused buffer")
			assert.Zero(t, backend.installed.Load(), "a page was installed before the guest was ready")

			close(backend.ready)
			select {
			case err := <-done:
				require.NoError(t, err)
				close(done)
			case <-ctx.Done():
				require.Fail(t, "prefetch did not complete after the guest was ready")
			}
			after := collectBufferMetrics(t, reader, "prefault")
			assert.Equal(t, map[string]int64{"view": 0, "buffer": 0, "slice": fetchTestBlocks}, after.reads)
			assert.Zero(t, after.waitCount)
			assert.EqualValues(t, fetchTestBlocks, backend.installed.Load())
			assert.Zero(t, backend.mismatched.Load())
		})
	}
}

// A wait for a buffer records how it ended: with a buffer, at the context's
// deadline, or with the context cancelled.
//
//nolint:paralleltest // swaps package instruments for an isolated reader
func TestBufferWaitDurationRecordsResult(t *testing.T) {
	for _, tc := range []struct {
		name   string
		end    func(release, cancel func())
		result string
		err    error
	}{
		{name: "acquired", end: func(release, _ func()) { release() }, result: "acquired"},
		{name: "timeout", end: func(_, _ func()) { time.Sleep(time.Minute) }, result: "timeout", err: context.DeadlineExceeded},
		{name: "cancelled", end: func(_, cancel func()) { cancel() }, result: "cancelled", err: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader := isolatedBufferMetrics(t)
				buffers := newBufferManager(t.Context(), logger.NewNopLogger(), 1, 64, false)
				defer buffers.close(t.Context())
				held, err := buffers.take(t.Context())
				require.NoError(t, err)
				release := sync.OnceFunc(func() { held.release(t.Context()) })
				defer release()

				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				var waitErr error
				waited := make(chan struct{})
				go func() {
					defer close(waited)
					var got *fetchBuffer
					got, waitErr = buffers.take(ctx)
					got.release(context.WithoutCancel(ctx))
				}()
				synctest.Wait()
				require.EqualValues(t, 1, collectBufferMetrics(t, reader, "fetch").sums["waiters"])
				time.Sleep(2 * time.Second)
				tc.end(release, cancel)
				<-waited

				require.ErrorIs(t, waitErr, tc.err)
				sample := collectBufferMetrics(t, reader, "fetch")
				assert.Equal(t, map[string]uint64{tc.result: 1}, sample.waitResults)
				assert.GreaterOrEqual(t, sample.waitTime, 2.0)
				assert.Zero(t, sample.sums["waiters"])
			})
		})
	}
}
