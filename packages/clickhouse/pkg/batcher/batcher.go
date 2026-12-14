package batcher

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	defaultQueueSize    = 8 * 1024
	defaultMaxBatchSize = 64 * 1024
	defaultMaxDelay     = 100 * time.Millisecond

	// flushJitter spreads flush intervals so batchers started together drift
	// apart instead of reaching the server in step.
	flushJitter = 0.15
	retryJitter = 0.25
)

// retryBackoffs are the waits before each retry of a failed flush.
var retryBackoffs = []time.Duration{250 * time.Millisecond, 500 * time.Millisecond}

var (
	ErrBatcherAlreadyStarted = errors.New("batcher already started")
	ErrBatcherNotStarted     = errors.New("batcher not started")
	ErrFuncNotSet            = errors.New("Batcher.Func must be set")
	ErrBatcherQueueFull      = errors.New("batcher queue is full")
)

var (
	meter = otel.Meter("github.com/e2b-dev/infra/packages/clickhouse/pkg/batcher")

	mItemsDropped      = utils.Must(meter.Int64Counter("batcher.items.dropped", metric.WithDescription("Number of items dropped because the batcher queue was full"), metric.WithUnit("{item}")))
	mFlushes           = utils.Must(meter.Int64Counter("batcher.flushes", metric.WithDescription("Completed flushes by result, after any retries")))
	mItemsFailed       = utils.Must(meter.Int64Counter("batcher.items.failed", metric.WithDescription("Number of items in batches whose flush still failed after any retries"), metric.WithUnit("{item}")))
	mFlushRetries      = utils.Must(meter.Int64Counter("batcher.flush.retries", metric.WithDescription("Flush attempts repeated on the same batch after a retryable failure")))
	mMaxBatchSize      = utils.Must(meter.Int64Gauge("batcher.config.max_batch_size", metric.WithUnit("{item}")))
	mMaxDelay          = utils.Must(meter.Int64Gauge("batcher.config.max_delay", metric.WithUnit("ms")))
	mQueueSize         = utils.Must(meter.Int64Gauge("batcher.config.queue_size", metric.WithUnit("{item}")))
	mQueueLen          = utils.Must(meter.Int64Gauge("batcher.queue.length", metric.WithDescription("Current number of items waiting in the batcher queue"), metric.WithUnit("{item}")))
	mFlushBatchSize    = utils.Must(meter.Int64Histogram("batcher.flush.batch_size", metric.WithDescription("Number of items per flushed batch"), metric.WithUnit("{item}")))
	mFlushWaitDuration = utils.Must(meter.Int64Histogram("batcher.flush.wait_duration", metric.WithDescription("Time from first item enqueued in a batch to when the batch is flushed"), metric.WithUnit("ms")))
	mFlushDuration     = utils.Must(meter.Int64Histogram("batcher.flush.duration", metric.WithDescription("Time spent executing BatcherFunc per flush"), metric.WithUnit("ms")))
)

// Batcher groups items in batches and calls Func on them.
//
// See also BytesBatcher.
type Batcher[T any] struct {
	// Func is called by Batcher when batch is ready to be processed.
	Func BatcherFunc[T]

	// Maximum batch size that will be passed to BatcherFunc.
	MaxBatchSize int

	// Maximum delay between the first item being enqueued in a batch and the
	// BatcherFunc call for that batch. Each flush interval varies by up to
	// 15% either way.
	MaxDelay time.Duration

	// Maximum unprocessed items' queue size.
	QueueSize int

	// ErrorHandler is called when a batch's last BatcherFunc call returns an
	// error. If not set, errors from BatcherFunc will be silently dropped.
	ErrorHandler func(error)

	// ShouldRetry reports whether a failed BatcherFunc call may run again on
	// the same batch. An accepted failure is retried up to twice, with backoff,
	// while the queue is less than half full. Nil disables retries.
	ShouldRetry func(error) bool

	// FailureReason names why a batch's last BatcherFunc call failed. The name
	// becomes the "reason" attribute of the failure metrics, so it must come
	// from a small fixed set. Nil leaves the attribute out.
	FailureReason func(error) string

	// Synchronization primitives.
	mu      sync.RWMutex
	ch      chan T
	doneCh  chan struct{}
	started bool
	// flushCancel aborts the in-flight (and any subsequent) flush. It is set in
	// Start and invoked by StopWithContext once its drain budget expires, so a
	// stalled flush at shutdown cannot outlast the scheduler's kill window.
	flushCancel context.CancelFunc

	flags *featureflags.Client
	name  string
	attrs metric.MeasurementOption
}

// BatcherFunc is called by Batcher when batch is ready to be processed.
//
// BatcherFunc must process the given batch before returning.
// It must not hold references to the batch after returning.
type BatcherFunc[T any] func(ctx context.Context, batch []T) error

type BatcherOptions struct {
	// FeatureFlags optionally overrides batch size and delay at startup and every
	// 30 seconds between flushes. Nil keeps static options. QueueSize is startup-only.
	FeatureFlags *featureflags.Client

	// Name is added as the "batcher" attribute on all metrics, allowing different
	// batcher instances to be identified in dashboards (e.g. "sandbox-events", "billing-export").
	Name string

	// MaxBatchSize is the maximum number of items collected into a single batch
	// before being flushed by the BatcherFunc.
	MaxBatchSize int

	// MaxDelay is the maximum time between the first item being enqueued in a
	// batch and the BatcherFunc call for that batch. Each flush interval varies
	// by up to 15% either way.
	MaxDelay time.Duration

	// QueueSize is the size of the channel buffer used to queue incoming items.
	// Items pushed when the queue is full are dropped (Push returns ErrBatcherQueueFull).
	QueueSize int

	// ErrorHandler is called when a batch's last BatcherFunc call returns an
	// error. If not set, errors from BatcherFunc will be silently dropped.
	ErrorHandler func(error)

	// ShouldRetry reports whether a failed BatcherFunc call may run again on
	// the same batch. Nil disables retries.
	ShouldRetry func(error) bool

	// FailureReason names why a batch's last BatcherFunc call failed, as the
	// "reason" attribute of the failure metrics. It must return one of a small
	// fixed set of names. Nil leaves the attribute out.
	FailureReason func(error) string
}

// NewBatcher creates a new Batcher with the given parameters.
func NewBatcher[T any](fn BatcherFunc[T], cfg BatcherOptions) (*Batcher[T], error) {
	b := &Batcher[T]{
		Func:          fn,
		flags:         cfg.FeatureFlags,
		name:          cfg.Name,
		MaxBatchSize:  cfg.MaxBatchSize,
		MaxDelay:      cfg.MaxDelay,
		QueueSize:     cfg.QueueSize,
		ErrorHandler:  cfg.ErrorHandler,
		ShouldRetry:   cfg.ShouldRetry,
		FailureReason: cfg.FailureReason,

		attrs: metric.WithAttributeSet(attribute.NewSet(attribute.String("batcher", cfg.Name))),
	}

	if b.Func == nil {
		return nil, ErrFuncNotSet
	}
	if b.ErrorHandler == nil {
		b.ErrorHandler = func(error) {}
	}
	if b.MaxBatchSize <= 0 {
		b.MaxBatchSize = defaultMaxBatchSize
		if b.flags != nil {
			b.MaxBatchSize = featureflags.ClickhouseBatcherMaxBatchSize.Fallback()
		}
	}
	if b.MaxDelay <= 0 {
		b.MaxDelay = defaultMaxDelay
		if b.flags != nil {
			b.MaxDelay = time.Duration(featureflags.ClickhouseBatcherMaxDelay.Fallback()) * time.Millisecond
		}
	}
	if b.QueueSize <= 0 {
		b.QueueSize = defaultQueueSize
	}

	return b, nil
}

// Start begins batch processing.
func (b *Batcher[T]) Start(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.started {
		return ErrBatcherAlreadyStarted
	}

	b.ch = make(chan T, b.QueueSize)
	b.doneCh = make(chan struct{})
	b.started = true

	// flushCtx lets a bounded StopWithContext abort a stalled flush during the
	// final drain. In steady state it is never cancelled, so flushes are
	// unbounded as before.
	flushCtx, flushCancel := context.WithCancel(ctx)
	b.flushCancel = flushCancel

	go func() {
		b.processBatches(flushCtx)
		close(b.doneCh)
	}()

	return nil
}

// Stop stops batch processing and flushes remaining items, waiting as long as it
// takes. Use StopWithContext to bound the final drain.
func (b *Batcher[T]) Stop() error {
	return b.StopWithContext(context.Background())
}

// StopWithContext stops batch processing and flushes remaining items, bounding
// the drain (including a flush already in progress and its retries) by ctx. When
// ctx is done before the drain finishes, the in-flight flush is cancelled and
// the remaining batch is dropped rather than retried, so a graceful stop stays
// within the scheduler's kill window instead of being SIGKILLed mid-drain (which
// would lose the whole queue). It always waits on doneCh, so the flush goroutine
// is never leaked.
func (b *Batcher[T]) StopWithContext(ctx context.Context) error {
	b.mu.Lock()
	if !b.started {
		b.mu.Unlock()

		return ErrBatcherNotStarted
	}

	b.started = false
	flushCancel := b.flushCancel
	close(b.ch)
	b.mu.Unlock()

	// Cancel the drain's flush when the budget expires. Stop early once the
	// processor is done so we don't leak this goroutine on an unbounded ctx.
	stopped := make(chan struct{})
	defer close(stopped)
	if flushCancel != nil {
		go func() {
			select {
			case <-ctx.Done():
				flushCancel()
			case <-stopped:
			}
		}()
	}

	<-b.doneCh

	return nil
}

// Push enqueues an item for batching.
// Returns ErrBatcherQueueFull immediately if the queue is full.
func (b *Batcher[T]) Push(item T) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if !b.started {
		return ErrBatcherNotStarted
	}

	select {
	case b.ch <- item:
		mQueueLen.Record(context.Background(), int64(len(b.ch)), b.attrs)

		return nil
	default:
		mItemsDropped.Add(context.Background(), 1, b.attrs)

		return ErrBatcherQueueFull
	}
}

// PushWithContext enqueues an item, blocking until the queue has room or ctx is
// done. Unlike Push (which drops immediately when the queue is full), it gives
// bounded back-pressure so a caller can avoid silently losing an item it cares
// about. On ctx cancellation/timeout the item is dropped and ErrBatcherQueueFull
// is returned, matching Push's drop accounting.
//
// The RLock is held for the duration of the blocking send. Stop takes the write
// lock before closing the channel, so it cannot close ch while a send is in
// flight here; it instead waits (bounded by ctx) for this to return. That both
// prevents a send-on-closed panic and lets in-flight terminal events settle
// during a graceful stop.
func (b *Batcher[T]) PushWithContext(ctx context.Context, item T) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if !b.started {
		return ErrBatcherNotStarted
	}

	select {
	case b.ch <- item:
		mQueueLen.Record(ctx, int64(len(b.ch)), b.attrs)

		return nil
	case <-ctx.Done():
		mItemsDropped.Add(ctx, 1, b.attrs)

		return ErrBatcherQueueFull
	}
}

// QueueLen returns the number of items pending in the queue.
func (b *Batcher[T]) QueueLen() int {
	return len(b.ch)
}

func (b *Batcher[T]) processBatches(ctx context.Context) {
	var (
		batch          []T
		batchStartTime time.Time
	)

	// Runtime limits belong to this goroutine; public fields remain startup options.
	maxBatchSize, maxDelay := b.limits(ctx, b.MaxBatchSize, b.MaxDelay)
	recordConfig := func() {
		mMaxBatchSize.Record(ctx, int64(maxBatchSize), b.attrs)
		mMaxDelay.Record(ctx, maxDelay.Milliseconds(), b.attrs)
		mQueueSize.Record(ctx, int64(b.QueueSize), b.attrs)
	}
	recordConfig()
	var refreshC <-chan time.Time
	if b.flags != nil {
		refresh := time.NewTicker(30 * time.Second)
		defer refresh.Stop()
		refreshC = refresh.C
	}
	ticker := time.NewTicker(jitter(maxDelay, flushJitter))
	defer ticker.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}

		mFlushWaitDuration.Record(ctx, time.Since(batchStartTime).Milliseconds(), b.attrs)
		start := time.Now()
		outcome := []attribute.KeyValue{attribute.String("result", "success")}
		if err := b.call(ctx, batch); err != nil {
			outcome[0] = attribute.String("result", "error")
			var reason []attribute.KeyValue
			if b.FailureReason != nil {
				reason = append(reason, attribute.String("reason", b.FailureReason(err)))
			}
			outcome = append(outcome, reason...)
			mItemsFailed.Add(ctx, int64(len(batch)), b.attrs, metric.WithAttributes(reason...))
			b.ErrorHandler(err)
		}

		mFlushes.Add(ctx, 1, b.attrs, metric.WithAttributes(outcome...))
		mFlushBatchSize.Record(ctx, int64(len(batch)), b.attrs)
		mFlushDuration.Record(ctx, time.Since(start).Milliseconds(), b.attrs)
		mQueueLen.Record(ctx, int64(len(b.ch)), b.attrs)

		batch = batch[:0]
		ticker.Reset(jitter(maxDelay, flushJitter))
	}

	for {
		select {
		case item, ok := <-b.ch:
			if !ok {
				flush()

				return
			}

			if len(batch) == 0 {
				batchStartTime = time.Now()
			}

			batch = append(batch, item)
			if len(batch) >= maxBatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-refreshC:
			previousDelay := maxDelay
			maxBatchSize, maxDelay = b.limits(ctx, maxBatchSize, maxDelay)
			if maxDelay != previousDelay {
				remaining := maxDelay
				if len(batch) > 0 {
					remaining -= time.Since(batchStartTime)
				}
				if remaining <= 0 {
					flush()
				} else {
					ticker.Reset(remaining)
				}
			}
			if len(batch) >= maxBatchSize {
				flush()
			}
			recordConfig()
		}
	}
}

// call runs Func on the batch, retrying failures ShouldRetry accepts.
func (b *Batcher[T]) call(ctx context.Context, batch []T) error {
	err := b.Func(ctx, batch)
	for _, backoff := range retryBackoffs {
		if err == nil || !b.canRetry(ctx, err) {
			break
		}

		select {
		case <-ctx.Done():
		case <-time.After(jitter(backoff, retryJitter)):
		}
		// The queue keeps filling during the wait.
		if !b.canRetry(ctx, err) {
			break
		}

		mFlushRetries.Add(ctx, 1, b.attrs)
		err = b.Func(ctx, batch)
	}

	return err
}

// canRetry holds a retry back once the queue is half full: the queue drains
// only between flushes, and Push drops items once it is full.
func (b *Batcher[T]) canRetry(ctx context.Context, err error) bool {
	return b.ShouldRetry != nil && ctx.Err() == nil && len(b.ch) < cap(b.ch)/2 && b.ShouldRetry(err)
}

// jitter scales d by a random factor within fraction of 1. It returns d
// unchanged when the result would not be a positive Duration.
func jitter(d time.Duration, fraction float64) time.Duration {
	scaled := float64(d) * (1 - fraction + 2*fraction*rand.Float64())
	if scaled < 1 || scaled >= math.MaxInt64 {
		return d
	}

	return time.Duration(scaled)
}

// limits retains the last valid values when a flag update is invalid.
func (b *Batcher[T]) limits(ctx context.Context, size int, delay time.Duration) (int, time.Duration) {
	if b.flags == nil {
		return size, delay
	}
	target := featureflags.BatcherContext(b.name)
	if value := b.flags.IntFlag(ctx, featureflags.ClickhouseBatcherMaxBatchSize, target); value > 0 {
		size = value
	}
	if ms := b.flags.IntFlag(ctx, featureflags.ClickhouseBatcherMaxDelay, target); ms > 0 && int64(ms) <= math.MaxInt64/int64(time.Millisecond) {
		delay = time.Duration(ms) * time.Millisecond
	}

	return size, delay
}
