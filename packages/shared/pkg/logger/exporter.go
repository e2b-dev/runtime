package logger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap/zapcore"
)

// LogRoute is the resolved destination for a single log write. It is populated
// by a LogRouteResolver so that this package stays decoupled from featureflags
// (which imports this package).
type LogRoute struct {
	// PrimaryURL is the synchronous, success-controlling destination.
	PrimaryURL string
	// ShadowURLs are best-effort, fire-and-forget destinations.
	ShadowURLs []string
	// Timeout bounds each individual request.
	Timeout time.Duration
	// MaxInflightShadowWrites bounds concurrent best-effort shadow writes.
	MaxInflightShadowWrites int64
}

// LogRouteResolver resolves the current log route for a write. It is called on
// each log line, so it must be cheap and non-blocking.
type LogRouteResolver func(ctx context.Context) LogRoute

const (
	defaultMaxInflightShadowWrites = 1024
	maxSenders                     = collectorConnsPerHost
	maxQueuedBytes                 = 16 << 20
	maxQueuedWrites                = 8192
)

var errQueueFull = errors.New("log writer queue is full")

var (
	logWriterMeter      = otel.Meter("github.com/e2b-dev/infra/packages/shared/pkg/logger")
	logWriterWriteCount = mustLogWriterCounter(
		"log_writer_write_count",
		"Number of log writer HTTP attempts by route and result",
	)
	logWriterShadowInflight = mustLogWriterUpDownCounter(
		"log_writer_shadow_inflight",
		"Current number of in-flight best-effort shadow log writes",
	)
)

func mustLogWriterCounter(name, description string) metric.Int64Counter {
	counter, err := logWriterMeter.Int64Counter(name, metric.WithDescription(description))
	if err != nil {
		return nil
	}

	return counter
}

func mustLogWriterUpDownCounter(name, description string) metric.Int64UpDownCounter {
	counter, err := logWriterMeter.Int64UpDownCounter(name, metric.WithDescription(description))
	if err != nil {
		return nil
	}

	return counter
}

type HTTPWriter struct {
	ctx           context.Context //nolint:containedctx // todo: fix the interface so this can be removed
	url           string
	primaryClient *http.Client
	shadowClient  *http.Client
	resolve       LogRouteResolver

	shadowInflight atomic.Int64

	mu          sync.Mutex
	batch       *writeBatch
	draining    map[chan struct{}]struct{}
	queue       []pendingWrite
	queuedBytes int
	senders     int

	routeFailures routeFailureLog
}

type pendingWrite struct {
	payload []byte
	batch   *writeBatch
}

type writeBatch struct {
	pending int
	done    chan struct{}
}

// routeFailureLogInterval is the minimum time between two stderr reports of
// dropped lines. zap calls Write once per entry, so without it a down
// collector would print one stderr line per log entry.
const routeFailureLogInterval = 10 * time.Second

// routeFailureLog folds the routing failures of every Write into at most one
// report per routeFailureLogInterval. The per-line failure metric still counts
// every drop, including ones not yet reported here.
type routeFailureLog struct {
	mu         sync.Mutex
	lastReport time.Time
	lines      int
	bytes      int
}

// record adds one Write's failures and returns the report to print, if one is due.
func (r *routeFailureLog) record(now time.Time, lines, bytes int, lastErr error) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.lines += lines
	r.bytes += bytes
	if !r.lastReport.IsZero() && now.Sub(r.lastReport) < routeFailureLogInterval {
		return "", false
	}

	msg := fmt.Sprintf("dropped %d log line(s) (%d bytes) while routing since the last report; last error: %v", r.lines, r.bytes, lastErr)
	r.lastReport, r.lines, r.bytes = now, 0, 0

	return msg, true
}

func NewHTTPWriter(ctx context.Context, endpoint string) zapcore.WriteSyncer {
	return NewDynamicHTTPWriter(ctx, endpoint, nil)
}

// NewDynamicHTTPWriter builds a writer that resolves its destination(s) on each
// write via resolve. endpoint is the legacy fallback used by the resolver when
// LaunchDarkly config is missing/invalid. If resolve is nil it behaves exactly
// like NewHTTPWriter(ctx, endpoint).
func NewDynamicHTTPWriter(ctx context.Context, endpoint string, resolve LogRouteResolver) zapcore.WriteSyncer {
	return NewCollectorWriter(ctx, endpoint, resolve)
}

// NewCollectorWriter exposes Drain to the service that owns the writer.
func NewCollectorWriter(ctx context.Context, endpoint string, resolve LogRouteResolver) *HTTPWriter {
	return &HTTPWriter{
		ctx:           ctx,
		url:           endpoint,
		primaryClient: &http.Client{Transport: NewCollectorTransport(), Timeout: 10 * time.Second},
		shadowClient:  &http.Client{Transport: NewShadowCollectorTransport(), Timeout: 10 * time.Second},
		resolve:       resolve,
		batch:         &writeBatch{},
		draining:      make(map[chan struct{}]struct{}),
	}
}

// Write queues the payload for a sender and returns without waiting for it to
// be delivered. A payload that does not fit the queue is dropped.
func (h *HTTPWriter) Write(source []byte) (n int, err error) {
	if len(source) == 0 {
		return 0, nil
	}

	h.mu.Lock()
	if len(h.queue) >= maxQueuedWrites || len(source) > maxQueuedBytes-h.queuedBytes {
		h.mu.Unlock()
		h.dropQueueFull(source)

		return len(source), nil
	}
	h.batch.pending++
	// zap reuses source as soon as Write returns.
	h.queue = append(h.queue, pendingWrite{payload: bytes.Clone(source), batch: h.batch})
	h.queuedBytes += len(source)
	if h.senders < maxSenders {
		h.senders++
		go h.send()
	}
	h.mu.Unlock()

	return len(source), nil
}

func (h *HTTPWriter) send() {
	h.mu.Lock()
	for len(h.queue) > 0 {
		next := h.queue[0]
		h.queue[0] = pendingWrite{}
		h.queue = h.queue[1:]
		h.queuedBytes -= len(next.payload)
		h.mu.Unlock()

		h.routeLines(next.payload)

		h.mu.Lock()
		next.batch.pending--
		if next.batch.pending == 0 && next.batch.done != nil {
			close(next.batch.done)
			delete(h.draining, next.batch.done)
		}
	}
	h.queue = nil
	h.senders--
	h.mu.Unlock()
}

func (h *HTTPWriter) routeLines(p []byte) {
	var dropped int
	var droppedBytes int
	var lastErr error
	forEachLine(p, func(line []byte) {
		if err := h.routeLogLine(line); err != nil {
			// Never log the line itself: it is customer log content.
			dropped++
			droppedBytes += len(line)
			lastErr = err
		}
	})

	h.reportDropped(dropped, droppedBytes, lastErr)
}

func (h *HTTPWriter) dropQueueFull(p []byte) {
	var lines, size int
	forEachLine(p, func(line []byte) {
		lines++
		size += len(line)
	})
	if lines == 0 {
		return
	}
	recordLogWriterWrites(h.ctx, "primary", "dropped", "saturated", int64(lines))
	if shadows := len(h.currentRoute().ShadowURLs); shadows != 0 {
		recordLogWriterWrites(h.ctx, "shadow", "dropped", "saturated", int64(lines)*int64(shadows))
	}
	h.reportDropped(lines, size, errQueueFull)
}

func (h *HTTPWriter) reportDropped(lines, bytes int, lastErr error) {
	if lines == 0 {
		return
	}
	if msg, ok := h.routeFailures.record(time.Now(), lines, bytes, lastErr); ok {
		log.Print(msg)
	}
}

func forEachLine(p []byte, fn func(line []byte)) {
	for line := range bytes.SplitSeq(p, []byte{'\n'}) {
		if len(line) != 0 {
			fn(line)
		}
	}
}

// A build can finish while the shared collector is still draining other builds.
func (h *HTTPWriter) Sync() error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(h.ctx), h.primaryClient.Timeout)
	defer cancel()
	if err := h.Drain(ctx); err != nil {
		log.Printf("stopped waiting for queued log writes after %s", h.primaryClient.Timeout)
	}

	return nil
}

// Drain waits for primary writes accepted before the call. Cancellation stops only this wait.
func (h *HTTPWriter) Drain(ctx context.Context) error {
	h.mu.Lock()
	if h.batch.pending > 0 {
		h.batch.done = make(chan struct{})
		h.draining[h.batch.done] = struct{}{}
		h.batch = &writeBatch{}
	}
	batches := slices.Collect(maps.Keys(h.draining))
	h.mu.Unlock()

	for _, done := range batches {
		select {
		case <-done:
		case <-ctx.Done():
			select {
			case <-done:
			default:
				return ctx.Err()
			}
		}
	}

	return nil
}

func (h *HTTPWriter) currentRoute() LogRoute {
	var route LogRoute
	if h.resolve != nil {
		route = h.resolve(h.ctx)
	}
	if route.PrimaryURL == "" {
		route.PrimaryURL = h.url
	}
	if route.MaxInflightShadowWrites <= 0 {
		route.MaxInflightShadowWrites = defaultMaxInflightShadowWrites
	}

	return route
}

func (h *HTTPWriter) routeLogLine(line []byte) error {
	route := h.currentRoute()
	for _, url := range route.ShadowURLs {
		if !h.tryAcquireShadow(route.MaxInflightShadowWrites) {
			recordLogWriterWrites(h.ctx, "shadow", "dropped", "saturated", 1)

			continue
		}
		recordLogWriterShadowInflight(h.ctx, 1)

		go func() {
			defer func() {
				h.shadowInflight.Add(-1)
				recordLogWriterShadowInflight(h.ctx, -1)
			}()

			if err := PostLog(h.ctx, h.shadowClient, url, line, route.Timeout); err != nil {
				recordLogWriterWrites(h.ctx, "shadow", "failure", "send_error", 1)

				return
			}
			recordLogWriterWrites(h.ctx, "shadow", "success", "", 1)
		}()
	}

	if err := PostLog(h.ctx, h.primaryClient, route.PrimaryURL, line, route.Timeout); err != nil {
		recordLogWriterWrites(h.ctx, "primary", "failure", "send_error", 1)

		return err
	}
	recordLogWriterWrites(h.ctx, "primary", "success", "", 1)

	return nil
}

func (h *HTTPWriter) tryAcquireShadow(maxInflight int64) bool {
	for {
		current := h.shadowInflight.Load()
		if current >= maxInflight {
			return false
		}
		if h.shadowInflight.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

func recordLogWriterWrites(ctx context.Context, route, result, reason string, count int64) {
	if logWriterWriteCount == nil {
		return
	}

	logWriterWriteCount.Add(ctx, count, metric.WithAttributes(
		attribute.String("route", route),
		attribute.String("result", result),
		attribute.String("reason", reason),
	))
}

func recordLogWriterShadowInflight(ctx context.Context, delta int64) {
	if logWriterShadowInflight == nil {
		return
	}

	logWriterShadowInflight.Add(ctx, delta)
}
