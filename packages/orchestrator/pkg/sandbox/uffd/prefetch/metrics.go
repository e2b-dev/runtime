//go:build linux

package prefetch

import (
	"context"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var meter = otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/prefetch")

// pagesCounter counts pages processed by prefetch runs, by stage:
// fetched / fetch_skipped (fetch phase: cache population from the source) and
// copied / copy_skipped (copy phase: Prefault into the guest). copied counts
// only pages this run actually installed — equal to
// prefault{result="installed"} by construction; prefaults that found the page
// already resident, lost the install race, or hit EAGAIN land in
// copy_skipped. Recorded once per run at completion, matching the
// "prefetch: completed" log line. Per-page copy detail (latency, install
// outcome) lives in orchestrator.sandbox.uffd.prefault.
var pagesCounter = utils.Must(meter.Int64Counter(
	"orchestrator.sandbox.uffd.prefetch.pages",
	metric.WithDescription("Pages processed by prefetch runs, by stage"),
))

// durationHistogram records prefetch run phase durations. The fetch and copy
// phases overlap (copy starts once uffd is ready); "copy_start_delay" is the
// time from run start until copy could begin, and "total" spans the whole run.
// Copy/total durations far exceeding the resume duration mean the prefetch
// ran too late to help.
var durationHistogram = utils.Must(meter.Int64Histogram(
	"orchestrator.sandbox.uffd.prefetch.duration",
	metric.WithDescription("Prefetch run phase durations"),
	metric.WithUnit("ms"),
))

// mappingBlocksHistogram records the size (in blocks) of each prefetch mapping
// replayed on a resume, tagged by mode ("prefault" for the init trace, "fetch"
// for the fetch-only last-cycle diff). It gives the fleet distribution of the
// recorded working-set size; the "fetch" series sizes the last-cycle-prefetch
// rollout (how much a resume prefetches) and flags idle-at-pause sandboxes in
// its bottom bucket.
var mappingBlocksHistogram = utils.Must(meter.Int64Histogram(
	"orchestrator.sandbox.uffd.prefetch.mapping_blocks",
	metric.WithDescription("Prefetch mapping size in blocks, by mode"),
	metric.WithUnit("{block}"),
))

// extentReadsCounter counts extent reads by the path that served them: view
// (lent by the source's mapping, no copy), buffer (copied into a reused
// buffer) and slice (the source's Slice, used when the run has no buffer
// limit: a view or a fresh allocation). Recorded once per run at completion,
// like pagesCounter.
var extentReadsCounter = utils.Must(meter.Int64Counter(
	"orchestrator.sandbox.uffd.prefetch.extent_reads",
	metric.WithDescription("Extent reads of prefetch runs, by mode and path (view|buffer|slice)"),
	metric.WithUnit("{read}"),
))

// extentReads counts one run's extent reads by path.
type extentReads struct {
	view   atomic.Uint64
	buffer atomic.Uint64
	slice  atomic.Uint64
}

// record adds the run's counts to extentReadsCounter.
func (r *extentReads) record(ctx context.Context, mode metric.MeasurementOption) {
	extentReadsCounter.Add(ctx, int64(r.view.Load()), pathViewAttr, mode)
	extentReadsCounter.Add(ctx, int64(r.buffer.Load()), pathBufferAttr, mode)
	extentReadsCounter.Add(ctx, int64(r.slice.Load()), pathSliceAttr, mode)
}

var (
	bufferCapacity = utils.Must(meter.Int64UpDownCounter(
		"orchestrator.sandbox.uffd.prefetch.buffers.capacity",
		metric.WithDescription("Total buffer capacity of active prefetch runs, by mode"),
		metric.WithUnit("{buffer}"),
	))
	bufferInUse = utils.Must(meter.Int64UpDownCounter(
		"orchestrator.sandbox.uffd.prefetch.buffers.in_use",
		metric.WithDescription("Buffers held by fetch or copy workers in active prefetch runs, by mode"),
		metric.WithUnit("{buffer}"),
	))
	bufferWaiters = utils.Must(meter.Int64UpDownCounter(
		"orchestrator.sandbox.uffd.prefetch.buffers.waiters",
		metric.WithDescription("Fetch workers currently waiting for a reusable buffer, by mode"),
		metric.WithUnit("{worker}"),
	))
	bufferWaits = utils.Must(meter.Int64Counter(
		"orchestrator.sandbox.uffd.prefetch.buffers.waits",
		metric.WithDescription("Buffer acquisitions that found no free buffer or allocation capacity, by mode"),
		metric.WithUnit("{wait}"),
	))
	bufferWaitDuration = utils.Must(telemetry.GetFloatHistogram(meter, telemetry.OrchestratorPrefetchBufferWaitDuration))
	bufferInvalidHolds = utils.Must(meter.Int64Counter(
		"orchestrator.sandbox.uffd.prefetch.buffers.invalid_holds",
		metric.WithDescription("Hold increments from an unheld buffer or releases below zero, by mode"),
		metric.WithUnit("{transition}"),
	))
	bufferUnreturned = utils.Must(meter.Int64Counter(
		"orchestrator.sandbox.uffd.prefetch.buffers.unreturned",
		metric.WithDescription("Buffers still held after workers finish without cancellation, by mode"),
		metric.WithUnit("{buffer}"),
	))
	_ = utils.Must(meter.Float64ObservableGauge(
		"orchestrator.sandbox.uffd.prefetch.buffers.oldest_hold_age",
		metric.WithDescription("Age of the oldest buffer still held in an active run, zero when none, by mode"),
		metric.WithUnit("s"),
		metric.WithFloat64Callback(bufferHolds.observe),
	))
)

var (
	modePrefaultAttr = telemetry.PrecomputeAttrs(attribute.String("mode", "prefault"))
	modeFetchAttr    = telemetry.PrecomputeAttrs(attribute.String("mode", "fetch"))

	stageFetchedAttr      = telemetry.PrecomputeAttrs(attribute.String("stage", "fetched"))
	stageFetchSkippedAttr = telemetry.PrecomputeAttrs(attribute.String("stage", "fetch_skipped"))
	stageCopiedAttr       = telemetry.PrecomputeAttrs(attribute.String("stage", "copied"))
	stageCopySkippedAttr  = telemetry.PrecomputeAttrs(attribute.String("stage", "copy_skipped"))

	phaseFetchAttr          = telemetry.PrecomputeAttrs(attribute.String("phase", "fetch"))
	phaseCopyAttr           = telemetry.PrecomputeAttrs(attribute.String("phase", "copy"))
	phaseCopyStartDelayAttr = telemetry.PrecomputeAttrs(attribute.String("phase", "copy_start_delay"))
	phaseTotalAttr          = telemetry.PrecomputeAttrs(attribute.String("phase", "total"))

	pathViewAttr   = telemetry.PrecomputeAttrs(attribute.String("path", "view"))
	pathBufferAttr = telemetry.PrecomputeAttrs(attribute.String("path", "buffer"))
	pathSliceAttr  = telemetry.PrecomputeAttrs(attribute.String("path", "slice"))

	// How a wait for a buffer ended: with a buffer, at the context's deadline,
	// or with the context cancelled.
	waitAcquiredAttr  = telemetry.PrecomputeAttrs(attribute.String("result", "acquired"))
	waitTimeoutAttr   = telemetry.PrecomputeAttrs(attribute.String("result", "timeout"))
	waitCancelledAttr = telemetry.PrecomputeAttrs(attribute.String("result", "cancelled"))
)
