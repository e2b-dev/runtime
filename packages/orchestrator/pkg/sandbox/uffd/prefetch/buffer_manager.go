//go:build linux

package prefetch

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// bufferManager owns the per-run buffers for reads that cannot use a source view.
// It reuses returned buffers and allocates at most its capacity.
type bufferManager struct {
	free       chan *fetchBuffer
	allocated  chan struct{}
	size       int64
	mode       metric.MeasurementOption
	addOptions []metric.AddOption
	health     *bufferRunHealth
	logger     logger.Logger
}

func newBufferManager(ctx context.Context, log logger.Logger, capacity int, size int64, prefault bool) *bufferManager {
	mode := modeFetchAttr
	if prefault {
		mode = modePrefaultAttr
	}
	options := []metric.AddOption{mode}
	bufferCapacity.Add(ctx, int64(capacity), options...)

	return &bufferManager{
		free:       make(chan *fetchBuffer, capacity),
		allocated:  make(chan struct{}, capacity),
		size:       size,
		mode:       mode,
		addOptions: options,
		health:     bufferHolds.register(capacity, prefault),
		logger:     log,
	}
}

// close removes this run's activity after all workers have stopped. Cancellation
// can leave holds in the copy queue; those buffers are discarded with the run.
func (m *bufferManager) close(ctx context.Context) {
	outstanding := int64(len(m.allocated) - len(m.free))
	if outstanding > 0 && ctx.Err() == nil {
		bufferUnreturned.Add(ctx, outstanding, m.addOptions...)
		m.logger.Warn(ctx, "prefetch: buffers still held after workers finished",
			zap.Int64("buffers", outstanding), zap.Bool("prefault", m.health.prefault))
	}
	bufferHolds.unregister(m.health)
	bufferInUse.Add(ctx, -outstanding, m.addOptions...)
	bufferCapacity.Add(ctx, -int64(cap(m.free)), m.addOptions...)
}

// take waits for a buffer, held once by the caller.
func (m *bufferManager) take(ctx context.Context) (*fetchBuffer, error) {
	var buf *fetchBuffer
	select {
	case buf = <-m.free:
	default:
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case buf = <-m.free:
		case m.allocated <- struct{}{}:
			index := m.health.next.Add(1) - 1
			buf = &fetchBuffer{owner: m, data: make([]byte, m.size), heldSince: &m.health.heldSince[index]}
		default:
			start := time.Now()
			bufferWaits.Add(ctx, 1, m.addOptions...)
			bufferWaiters.Add(ctx, 1, m.addOptions...)
			result := waitAcquiredAttr
			select {
			case <-ctx.Done():
				result = waitCancelledAttr
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					result = waitTimeoutAttr
				}
			case buf = <-m.free:
			}
			bufferWaiters.Add(ctx, -1, m.addOptions...)
			bufferWaitDuration.Record(ctx, time.Since(start).Seconds(), m.mode, result)
			if buf == nil {
				return nil, ctx.Err()
			}
		}
	}
	buf.holds.Store(1)
	buf.heldSince.Store(time.Since(m.health.epoch).Nanoseconds() + 1)
	bufferInUse.Add(ctx, 1, m.addOptions...)

	return buf, nil
}

// fetchBuffer is one managed buffer. It goes back to its owner when the last
// hold is released: the fetch worker's, and one per page queued for copy.
// A nil *fetchBuffer is a view of the source and holds nothing.
type fetchBuffer struct {
	owner     *bufferManager
	data      []byte
	holds     atomic.Int64
	heldSince *atomic.Int64
}

func (b *fetchBuffer) hold(ctx context.Context) {
	if b != nil {
		if holds := b.holds.Add(1); holds <= 1 {
			b.invalidHold(ctx, "hold", holds)
		}
	}
}

func (b *fetchBuffer) release(ctx context.Context) {
	if b == nil {
		return
	}
	holds := b.holds.Add(-1)
	if holds < 0 {
		b.invalidHold(ctx, "release", holds)
	} else if holds == 0 {
		b.heldSince.Store(0)
		bufferInUse.Add(ctx, -1, b.owner.addOptions...)
		b.owner.free <- b
	}
}

func (b *fetchBuffer) invalidHold(ctx context.Context, operation string, holds int64) {
	bufferInvalidHolds.Add(ctx, 1, b.owner.addOptions...)
	b.owner.logger.Warn(ctx, "prefetch: invalid buffer hold count",
		zap.String("operation", operation), zap.Int64("holds", holds),
		zap.Bool("prefault", b.owner.health.prefault))
}
