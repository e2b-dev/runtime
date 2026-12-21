//go:build linux

package prefetch

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
)

// bufferRunHealth keeps timestamps without references to the buffers themselves.
// Each slot is zero while free, otherwise nanoseconds since epoch plus one.
type bufferRunHealth struct {
	epoch     time.Time
	prefault  bool
	heldSince []atomic.Int64
	next      atomic.Int64
}

type bufferHoldTracker struct {
	mu   sync.Mutex
	runs map[*bufferRunHealth]struct{}
}

var bufferHolds = bufferHoldTracker{runs: make(map[*bufferRunHealth]struct{})}

func (t *bufferHoldTracker) register(capacity int, prefault bool) *bufferRunHealth {
	run := &bufferRunHealth{epoch: time.Now(), prefault: prefault, heldSince: make([]atomic.Int64, capacity)}
	t.mu.Lock()
	t.runs[run] = struct{}{}
	t.mu.Unlock()

	return run
}

func (t *bufferHoldTracker) unregister(run *bufferRunHealth) {
	t.mu.Lock()
	delete(t.runs, run)
	t.mu.Unlock()
}

func (t *bufferHoldTracker) observe(_ context.Context, observer metric.Float64Observer) error {
	var fetchAge, prefaultAge time.Duration
	t.mu.Lock()
	for run := range t.runs {
		var oldest time.Duration
		for i := range run.heldSince {
			if since := run.heldSince[i].Load(); since != 0 {
				oldest = max(oldest, time.Since(run.epoch)-time.Duration(since-1))
			}
		}
		if run.prefault {
			prefaultAge = max(prefaultAge, oldest)
		} else {
			fetchAge = max(fetchAge, oldest)
		}
	}
	t.mu.Unlock()
	observer.Observe(fetchAge.Seconds(), modeFetchAttr)
	observer.Observe(prefaultAge.Seconds(), modePrefaultAttr)

	return nil
}
