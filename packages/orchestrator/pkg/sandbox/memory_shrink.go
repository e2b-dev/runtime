//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/envd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var (
	memoryShrinkCounter        = utils.Must(telemetry.GetCounter(meter, telemetry.SandboxMemoryShrink))
	memoryShrinkReleaseCounter = utils.Must(telemetry.GetCounter(meter, telemetry.SandboxMemoryShrinkRelease))
	memoryShrinkDurationHist   = utils.Must(telemetry.GetHistogram(meter, telemetry.SandboxMemoryShrinkDurationHistogramName))
	memoryShrinkUnpluggedHist  = utils.Must(telemetry.GetHistogram(meter, telemetry.SandboxMemoryShrinkUnpluggedHistogramName))
	memoryShrinkShortfallHist  = utils.Must(telemetry.GetHistogram(meter, telemetry.SandboxMemoryShrinkShortfallHistogramName))
	memoryShrinkReclaimedHist  = utils.Must(telemetry.GetHistogram(meter, telemetry.SandboxMemoryShrinkReclaimedHistogramName))
	memoryShrinkMappedHist     = utils.Must(telemetry.GetHistogram(meter, telemetry.SandboxMemoryShrinkMappedUnfitHistogramName))
	memoryShrinkReleasedHist   = utils.Must(telemetry.GetHistogram(meter, telemetry.SandboxMemoryShrinkReleasedHistogramName))
	memoryShrinkReleaseDurHist = utils.Must(telemetry.GetHistogram(meter, telemetry.SandboxMemoryShrinkReleaseDurationHistogramName))
)

// ErrMemoryShrinkNotSmaller is a size to shrink to that is not below the size the sandbox paused
// with: nothing to unplug, on a resume and a cold boot alike.
var ErrMemoryShrinkNotSmaller = errors.New("the size asked for is not below the size the sandbox paused with")

// errEnvdMemoryReclaimUnsupported is an envd that predates the reclaim endpoint.
var errEnvdMemoryReclaimUnsupported = errors.New("envd has no memory reclaim endpoint")

// memoryShrink is a memory resume's shrink: the hotplug request, in MiB, it unplugs towards once
// the guest runs, and how long it may wait for the guest to give the memory back. invalid is set
// when the size asked for cannot be honoured; the start then keeps its size and says why. done
// closes once the shrink ran or was handed to a cold boot, so the host stats start at the size kept.
type memoryShrink struct {
	targetMB int64
	wait     time.Duration
	invalid  error
	done     chan struct{}
}

// How a shrink ended. Every outcome leaves the sandbox running; only the size it keeps differs.
const (
	// memoryShrinkReached: the guest unplugged down to the size asked for.
	memoryShrinkReached = "reached"
	// memoryShrinkFloor: the guest unplugged down to the floor, above the size asked for, that
	// keeps envd's limit above what the processes use.
	memoryShrinkFloor = "floor"
	// memoryShrinkPartial: the wait ran out with more plugged than the target; the rest stays.
	memoryShrinkPartial = "partial"
	// memoryShrinkNothing: the floor or the size asked for leaves nothing to unplug.
	memoryShrinkNothing = "nothing_to_unplug"
	// memoryShrinkEnvdUnsupported: envd predates the reclaim endpoint, so the start keeps its size
	// rather than guess a floor.
	memoryShrinkEnvdUnsupported = "envd_unsupported"
	// memoryShrinkEnvdUnavailable: envd did not answer the reclaim call, or could not report what
	// the processes use; the start keeps its size.
	memoryShrinkEnvdUnavailable = "envd_unavailable"
	// memoryShrinkFirecrackerError: a hotplug call failed; the start reports the larger size.
	memoryShrinkFirecrackerError = "firecracker_error"
	// memoryShrinkInvalidTarget: the size asked for is below boot RAM or not whole slots; the
	// start keeps its size.
	memoryShrinkInvalidTarget = "invalid_target"
	// memoryShrinkDeadline: the start had no time left to shrink in.
	memoryShrinkDeadline = "deadline"
	// MemoryShrinkColdBoot: a cold boot plugged the smaller size; nothing had to be unplugged.
	MemoryShrinkColdBoot = "cold_boot"
	// MemoryShrinkDisabled: the node's shrinking is off, so it ignored the request and the start
	// runs at the size it paused with.
	MemoryShrinkDisabled = "disabled"
	// MemoryShrinkInvalidTarget is memoryShrinkInvalidTarget for a cold boot, which the server
	// decides.
	MemoryShrinkInvalidTarget = memoryShrinkInvalidTarget
	// MemoryShrinkNothing is memoryShrinkNothing for a cold boot, which the server decides.
	MemoryShrinkNothing = memoryShrinkNothing
)

// Start types the shrink counter is labelled with.
const (
	MemoryShrinkStartResume   = "resume"
	MemoryShrinkStartColdBoot = "cold_boot"
)

// How a background release ended.
const (
	memoryReleaseReleased  = "released"
	memoryReleaseSkipped   = "skipped"
	memoryReleaseCancelled = "cancelled"
	memoryReleaseError     = "error"
	// memoryReleaseUnsettled: the guest never settled at the kept size, so nothing was released.
	memoryReleaseUnsettled = "unsettled"
)

// errMemoryUnsettled is a guest that did not settle at the kept size within memoryReleaseSettleWait.
var errMemoryUnsettled = errors.New("the guest did not settle at the kept size")

// memoryShrinkReclaimTimeout bounds envd's reclaim and usage report.
const memoryShrinkReclaimTimeout = time.Second

// memoryShrinkSettle bounds the wait, after the rest of a shrink is cancelled, for the guest to
// plug back up to the slot boundary the start keeps.
const memoryShrinkSettle = 2 * time.Second

// memoryShrinkLimitWait bounds the wait for envd to recompute its limit after a shrink.
const memoryShrinkLimitWait = time.Second

// memoryShrinkRequestTimeout bounds the call that cancels the rest of a shrink, and is the least
// time the unplug's own request must have left. The cancel may run past the start's own bound, into
// the margin kept for making the sandbox live: a hotplug call that fails keeps the start at the size
// it paused with while the guest may still unplug, so neither call may start on a spent deadline.
const memoryShrinkRequestTimeout = 250 * time.Millisecond

// memoryReleaseSettleWait bounds the background release's wait for the guest to settle at the kept
// size, which it polls with a backoff from memoryShrinkPoll up to memoryReleaseSettlePollMax. A
// guest driver still migrating a block for the unplug answers the cancel only once it is done.
const (
	memoryReleaseSettleWait    = 30 * time.Second
	memoryReleaseSettlePollMax = time.Second
)

// memoryShrinkPoll is how often the shrink reads Firecracker's hotplug status.
const memoryShrinkPoll = 5 * time.Millisecond

// CountMemoryShrink counts a start asked to shrink whose outcome the server decided: a cold boot
// that plugged the smaller size, or a node whose shrinking is off.
func CountMemoryShrink(ctx context.Context, outcome, startType string) {
	memoryShrinkCounter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("outcome", outcome), attribute.String("start_type", startType)))
}

// ColdBootShrinkTarget checks a smaller size a cold boot was asked for against the sandbox's boot
// RAM, hotplug region and the size it paused with (memoryMB), and returns the size the boot plugs
// instead. A size it cannot take is an error; the caller then boots at memoryMB.
func ColdBootShrinkTarget(shrinkToMB, memoryMB, ramMB, regionMB int64) (int64, error) {
	if memoryMB == 0 {
		return 0, errors.New("the start names no size to shrink from")
	}
	if shrinkToMB >= memoryMB {
		return 0, fmt.Errorf("%w: %d MiB, paused with %d MiB", ErrMemoryShrinkNotSmaller, shrinkToMB, memoryMB)
	}
	want := shrinkToMB - ramMB
	switch {
	case want < 0:
		return 0, fmt.Errorf("%d MiB is below the %d MiB of boot RAM", shrinkToMB, ramMB)
	case want%fc.MemoryHotplugSlotMiB != 0:
		return 0, fmt.Errorf("%d MiB above boot RAM is not a whole number of %d MiB slots", want, fc.MemoryHotplugSlotMiB)
	case want > regionMB:
		return 0, fmt.Errorf("%d MiB above boot RAM exceeds the %d MiB hotplug region", want, regionMB)
	}

	return shrinkToMB, nil
}

// newMemoryShrink is the shrink a memory resume runs, or nil when it was not asked for one, the
// node's shrinking is off, or the start skips envd, which the shrink needs. requestMB is the
// hotplug request the restore runs at.
func newMemoryShrink(config *Config, requestMB int64) *memoryShrink {
	if config.MemoryShrinkToMB <= 0 || config.MemoryShrinkWait <= 0 || config.SkipEnvdWait {
		return nil
	}
	sh := &memoryShrink{wait: config.MemoryShrinkWait, targetMB: config.MemoryShrinkToMB - config.RamMB, done: make(chan struct{})}
	switch {
	case config.MemoryMB == 0:
		sh.invalid = errors.New("the start names no size to shrink from")
	case config.MemoryShrinkToMB >= config.MemoryMB:
		sh.targetMB = requestMB
	case sh.targetMB < 0:
		sh.invalid = fmt.Errorf("%d MiB is below the %d MiB of boot RAM", config.MemoryShrinkToMB, config.RamMB)
	case sh.targetMB%fc.MemoryHotplugSlotMiB != 0:
		sh.invalid = fmt.Errorf("%d MiB above boot RAM is not a whole number of %d MiB slots", sh.targetMB, fc.MemoryHotplugSlotMiB)
	case sh.targetMB >= requestMB:
		sh.targetMB = requestMB
	}

	return sh
}

// memoryShrinkResult is what a shrink did, for its log line, span and metrics. Sizes are hotplug
// MiB, above boot RAM.
type memoryShrinkResult struct {
	outcome  string
	fromMB   int64
	askedMB  int64
	floorMB  int64
	targetMB int64
	keptMB   int64
	// pluggedMB is what Firecracker reported plugged when the shrink stopped watching.
	pluggedMB int64
	// settled is set once Firecracker reported both the request and the plugged size at keptMB.
	settled bool
	// release is whether the background release was started.
	release bool

	usedBytes      int64
	reserveBytes   int64
	memTotalBytes  int64
	reclaimedBytes int64
	reclaimError   string
	// mappedBytes is the user and PTY cgroups' mapped page cache, and readMB the plugged size envd
	// read memTotalBytes at.
	mappedBytes int64
	readMB      int64

	envd   time.Duration
	unplug time.Duration
	settle time.Duration
	limit  time.Duration
	total  time.Duration

	envdLimit uint64
	envdTotal uint64

	err error
}

// completeMemoryShrink runs the start's shrink, if it has one, once envd answered: best effort,
// bounded by the shrink's wait and the start's deadline, and never failing the start. Whatever
// the guest has not given back by then stays plugged, and the sandbox reports that size
// (MemoryMB), so the caller records and bills the size it kept.
func (s *Sandbox) completeMemoryShrink(ctx context.Context) {
	sh := s.memoryShrink.Swap(nil)
	if sh == nil {
		return
	}
	defer close(sh.done)
	ctx, span := tracer.Start(ctx, "memory_shrink")
	defer span.End()

	r := s.shrinkMemory(ctx, sh)
	s.settleShrunkConfig()

	attrs := []attribute.KeyValue{
		attribute.String("outcome", r.outcome),
		attribute.Int64("boot_ram_mb", s.Config.RamMB),
		attribute.Int64("from_mb", r.fromMB),
		attribute.Int64("asked_mb", r.askedMB),
		attribute.Int64("floor_mb", r.floorMB),
		attribute.Int64("target_mb", r.targetMB),
		attribute.Int64("kept_mb", r.keptMB),
		attribute.Int64("plugged_mb", r.pluggedMB),
		attribute.Bool("settled", r.settled),
		attribute.Bool("release_started", r.release),
		attribute.Int64("used_bytes", r.usedBytes),
		attribute.Int64("reclaimed_bytes", r.reclaimedBytes),
		attribute.Int64("mapped_unfit_bytes", r.mappedUnfitBytes()),
		attribute.Int64("total_ms", r.total.Milliseconds()),
	}
	span.SetAttributes(attrs...)
	s.recordMemoryShrink(ctx, r)

	fields := []zap.Field{
		zap.String("outcome", r.outcome),
		zap.Int64("boot_ram_mb", s.Config.RamMB),
		zap.Int64("from_mb", r.fromMB),
		zap.Int64("asked_mb", r.askedMB),
		zap.Int64("floor_mb", r.floorMB),
		zap.Int64("target_mb", r.targetMB),
		zap.Int64("kept_mb", r.keptMB),
		zap.Int64("plugged_mb", r.pluggedMB),
		zap.Bool("settled", r.settled),
		zap.Bool("release_started", r.release),
		zap.Int64("guest_used_bytes", r.usedBytes),
		zap.Int64("guest_reserve_bytes", r.reserveBytes),
		zap.Int64("guest_mem_total_bytes", r.memTotalBytes),
		zap.Int64("reclaimed_bytes", r.reclaimedBytes),
		zap.String("reclaim_error", r.reclaimError),
		zap.Int64("guest_mapped_bytes", r.mappedBytes),
		zap.Int64("mapped_unfit_bytes", r.mappedUnfitBytes()),
		zap.Int64("envd_ms", r.envd.Milliseconds()),
		zap.Int64("unplug_ms", r.unplug.Milliseconds()),
		zap.Int64("settle_ms", r.settle.Milliseconds()),
		zap.Int64("limit_ms", r.limit.Milliseconds()),
		zap.Uint64("envd_limit_bytes", r.envdLimit),
		zap.Uint64("envd_limit_mem_total_bytes", r.envdTotal),
		zap.Int64("total_ms", r.total.Milliseconds()),
	}
	if r.err != nil {
		fields = append(fields, zap.Error(r.err))
		switch r.outcome {
		case memoryShrinkFirecrackerError, memoryShrinkEnvdUnavailable:
			telemetry.ReportError(ctx, "sandbox memory shrink failed, the sandbox keeps the larger size", r.err, attrs...)
		}
	}
	s.log().Info(ctx, "sandbox memory shrink", fields...)
}

// recordMemoryShrink exports what a shrink did.
func (s *Sandbox) recordMemoryShrink(ctx context.Context, r memoryShrinkResult) {
	CountMemoryShrink(ctx, r.outcome, MemoryShrinkStartResume)
	outcome := attribute.String("outcome", r.outcome)
	phases := []struct {
		name string
		d    time.Duration
	}{{"envd", r.envd}, {"unplug", r.unplug}, {"settle", r.settle}, {"limit", r.limit}, {"total", r.total}}
	for _, p := range phases {
		if p.d > 0 || p.name == "total" {
			memoryShrinkDurationHist.Record(ctx, p.d.Milliseconds(), metric.WithAttributes(outcome, attribute.String("phase", p.name)))
		}
	}
	if r.fromMB > r.keptMB {
		memoryShrinkUnpluggedHist.Record(ctx, (r.fromMB-r.keptMB)<<20, metric.WithAttributes(outcome))
	}
	if r.outcome != memoryShrinkInvalidTarget && r.keptMB > r.askedMB {
		memoryShrinkShortfallHist.Record(ctx, (r.keptMB-r.askedMB)<<20, metric.WithAttributes(outcome))
	}
	if r.reclaimedBytes > 0 {
		memoryShrinkReclaimedHist.Record(ctx, r.reclaimedBytes)
	}
	if unfit := r.mappedUnfitBytes(); unfit > 0 {
		memoryShrinkMappedHist.Record(ctx, unfit, metric.WithAttributes(outcome))
	}
}

// mappedUnfitBytes is how much of the guest's mapped page cache no longer fits beside what its
// workload uses at the kept size. The floor does not count clean mapped pages, so a shrink may
// drop them; a process that keeps touching them then faults them back in from disk.
func (r memoryShrinkResult) mappedUnfitBytes() int64 {
	if r.mappedBytes <= 0 || r.keptMB >= r.readMB {
		return 0
	}
	keptTotal := r.memTotalBytes - (r.readMB-r.keptMB)<<20

	return min(max(r.usedBytes+r.reserveBytes+r.mappedBytes-keptTotal, 0), r.mappedBytes)
}

// shrinkOnColdBoot hands a shrink the start never ran, because its guest reset before envd
// answered, to the cold boot that replaces it: the boot plugs the smaller size, and the
// configuration it starts from names that size and no shrink. A size the boot cannot take leaves
// it at the size the sandbox paused with. The ended sandbox reports the boot's size too: its host
// stats rows share the execution with the boot's, and the export bills the largest size they name.
func (s *Sandbox) shrinkOnColdBoot(ctx context.Context) {
	sh := s.memoryShrink.Swap(nil)
	if sh == nil {
		return
	}
	defer close(sh.done)
	outcome := MemoryShrinkColdBoot
	target, err := ColdBootShrinkTarget(s.Config.MemoryShrinkToMB, s.Config.MemoryMB, s.Config.RamMB, s.memoryHotplugMB)
	switch {
	case errors.Is(err, ErrMemoryShrinkNotSmaller):
		outcome, target = MemoryShrinkNothing, s.Config.MemoryMB
	case err != nil || sh.invalid != nil:
		outcome, target = MemoryShrinkInvalidTarget, s.Config.MemoryMB
	}
	if outcome == MemoryShrinkColdBoot {
		s.memoryHotplugRequestedMB.Store(target - s.Config.RamMB)
	}
	s.Config.MemoryMB = target
	s.Config.MemoryShrinkToMB = 0
	if s.APIStoredConfig != nil {
		stored := proto.CloneOf(s.APIStoredConfig)
		stored.MemoryMb = target
		stored.MemoryShrinkToMb = nil
		s.APIStoredConfig = stored
	}
	CountMemoryShrink(ctx, outcome, MemoryShrinkStartColdBoot)
}

// settleShrunkConfig makes the sandbox's configuration name the size it now has and no shrink, so
// a migration, a checkpoint's resume-fresh or a reboot of it starts at that size and neither
// refuses it as a shrink, nor shrinks again, nor grows back to the size it paused with.
func (s *Sandbox) settleShrunkConfig() {
	size := s.MemoryMB()
	s.Config.MemoryMB = size
	s.Config.MemoryShrinkToMB = 0
	if s.APIStoredConfig != nil {
		stored := proto.CloneOf(s.APIStoredConfig)
		stored.MemoryMb = size
		stored.MemoryShrinkToMb = nil
		s.APIStoredConfig = stored
	}
}

// shrinkMemory asks envd to reclaim the page cache the shrink needs and to report what the
// processes use, unplugs towards the larger of the size asked for and the floor that report
// allows, cancels whatever is still plugged when the wait runs out, has envd recompute its limit,
// and once the guest settled at the size it keeps, starts the background release of the
// unplugged slots' huge pages. Every step is bounded by the start's deadline less
// memoryResizeDeadlineMargin, which making the sandbox live needs.
func (s *Sandbox) shrinkMemory(ctx context.Context, sh *memoryShrink) (r memoryShrinkResult) {
	began := time.Now()
	defer func() { r.total = time.Since(began) }()
	hardStop := began.Add(memoryShrinkReclaimTimeout + sh.wait + memoryShrinkSettle + memoryShrinkLimitWait)
	if deadline, ok := ctx.Deadline(); ok {
		hardStop = deadline.Add(-memoryResizeDeadlineMargin)
	}
	from := s.memoryHotplugRequestedMB.Load()
	r.fromMB, r.askedMB, r.keptMB = from, sh.targetMB, from
	switch {
	case sh.invalid != nil:
		r.outcome, r.err, r.askedMB = memoryShrinkInvalidTarget, sh.invalid, 0

		return r
	case sh.targetMB >= from:
		r.outcome = memoryShrinkNothing

		return r
	case !time.Now().Before(hardStop):
		r.outcome = memoryShrinkDeadline

		return r
	}
	ops := s.memoryHotplug()
	status, err := hotplugStatus(ctx, ops, hardStop)
	if err != nil {
		r.outcome, r.err = memoryShrinkFirecrackerError, err

		return r
	}
	r.pluggedMB = status.PluggedMB

	envdStart := time.Now()
	// envd's reclaim has its own budget: the unplug's wait starts once envd answered, so a slow
	// reclaim cannot use it up.
	reading, err := s.reclaimGuestMemory(ctx, (status.PluggedMB-sh.targetMB)<<20, min(memoryShrinkReclaimTimeout, time.Until(hardStop)))
	r.envd = time.Since(envdStart)
	switch {
	case errors.Is(err, errEnvdMemoryReclaimUnsupported):
		r.outcome = memoryShrinkEnvdUnsupported

		return r
	case err != nil:
		r.outcome, r.err = memoryShrinkEnvdUnavailable, err

		return r
	}
	r.usedBytes, r.reserveBytes, r.memTotalBytes = reading.Used, reading.Reserve, reading.MemTotal
	r.reclaimedBytes, r.reclaimError = reading.Reclaimed, reading.ReclaimError
	r.mappedBytes, r.readMB = reading.Mapped, status.PluggedMB

	marginMB := int64(featureflags.MemoryShrinkMarginMB.Fallback())
	if s.featureFlags != nil {
		marginMB = int64(s.featureFlags.IntFlag(ctx, featureflags.MemoryShrinkMarginMB, sandboxLDContext(s.Runtime, s.Config)))
	}
	r.floorMB = memoryShrinkFloorMB(reading, status.PluggedMB, marginMB)
	r.targetMB = memoryShrinkTargetMB(sh.targetMB, r.floorMB, from)
	until := minTime(time.Now().Add(sh.wait), hardStop)
	switch {
	case r.targetMB >= from:
		r.outcome = memoryShrinkNothing

		return r
	case !time.Now().Before(until), time.Until(hardStop) < memoryShrinkRequestTimeout:
		r.outcome = memoryShrinkDeadline

		return r
	}

	unplugStart := time.Now()
	if err := requestHotplug(ctx, ops, time.Now().Add(memoryShrinkRequestTimeout), r.targetMB); err != nil {
		r.outcome, r.err = memoryShrinkFirecrackerError, err

		return r
	}
	status = s.waitPlugged(ctx, ops, until, func(st fc.MemoryHotplugStatus) bool { return st.PluggedMB <= r.targetMB }, status)
	r.unplug = time.Since(unplugStart)
	r.pluggedMB = status.PluggedMB

	// What is still plugged stays, rounded up to a whole slot as the API counts sizes; the guest
	// plugs back up to that boundary, which takes milliseconds.
	kept := max(r.targetMB, min(from, fc.MemoryHotplugUsableMB(status.PluggedMB, 0)))
	switch {
	case kept == r.targetMB && r.targetMB == sh.targetMB:
		r.outcome = memoryShrinkReached
	case kept == r.targetMB:
		r.outcome = memoryShrinkFloor
	default:
		r.outcome = memoryShrinkPartial
	}
	if kept != r.targetMB {
		if err := requestHotplug(ctx, ops, time.Now().Add(memoryShrinkRequestTimeout), kept); err != nil {
			// Firecracker still asks the guest for the target, so the guest may keep unplugging. The
			// start reports the size it started with: never billed or placed below what it holds.
			// Its next pause records that size, and the resume after it plugs back up to it.
			r.outcome, r.err = memoryShrinkFirecrackerError, fmt.Errorf("cancel the rest of the shrink: %w", err)

			return r
		}
	}
	settleStart := time.Now()
	status = s.waitPlugged(ctx, ops, minTime(time.Now().Add(memoryShrinkSettle), hardStop),
		func(st fc.MemoryHotplugStatus) bool { return st.PluggedMB == kept && st.RequestedMB == kept }, status)
	r.settle = time.Since(settleStart)
	r.pluggedMB = status.PluggedMB
	r.settled = status.PluggedMB == kept && status.RequestedMB == kept
	r.keptMB = kept
	s.memoryHotplugRequestedMB.Store(kept)
	s.lastPluggedMB.Store(status.PluggedMB)

	limitStart := time.Now()
	r.envdLimit, r.envdTotal = s.recomputeEnvdLimit(ctx, minTime(time.Now().Add(memoryShrinkLimitWait), hardStop))
	r.limit = time.Since(limitStart)

	// The size is now recorded as kept whether or not the guest settled within the start, so the
	// release starts either way; it waits for the guest to settle before it punches anything. A
	// confirmation of this start's resize still running in the background stops on the new request.
	if kept < from {
		s.memoryResizeSuperseded.Store(true)
	}
	r.release = true
	s.startMemoryRelease(ctx, kept, status.SlotMB)

	return r
}

// hotplugStatus reads Firecracker's hotplug status, bounded by until.
func hotplugStatus(ctx context.Context, ops memoryHotplugOps, until time.Time) (fc.MemoryHotplugStatus, error) {
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()

	return ops.MemoryHotplugStatus(ctx)
}

// requestHotplug asks Firecracker for requestedMB, bounded by until.
func requestHotplug(ctx context.Context, ops memoryHotplugOps, until time.Time, requestedMB int64) error {
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()

	return ops.RequestMemoryHotplug(ctx, requestedMB)
}

// recomputeEnvdLimit has envd recompute its limit from the smaller memory, through an /init, and
// returns the limit and MemTotal it reported, waiting until at the latest.
func (s *Sandbox) recomputeEnvdLimit(ctx context.Context, until time.Time) (uint64, uint64) {
	start := func(ctx context.Context) *envdReinit { return s.startMemoryConfirmReinit(ctx, StartTypeResume) }
	if s.memoryReinit != nil {
		start = s.memoryReinit
	}
	if rd := start(ctx); rd != nil {
		timer := time.NewTimer(max(time.Until(until), 0))
		defer timer.Stop()
		select {
		case <-rd.done:
		case <-ctx.Done():
			rd.replace()
		case <-timer.C:
			// An /init left running would cross the resume's envd upgrade, which follows the start;
			// the resize confirmation cuts its own at the same point.
			rd.replace()
		}
	}
	if reading := s.latestEnvdMemoryReading(); reading != nil && reading.report != nil && reading.report.Limit != nil {
		return reading.report.Limit.Applied, reading.report.Limit.MemTotal
	}

	return 0, 0
}

// waitPlugged polls Firecracker's hotplug status until done holds or until passes, and returns the
// last status read (last when no read succeeded).
func (s *Sandbox) waitPlugged(ctx context.Context, ops memoryHotplugOps, until time.Time, done func(fc.MemoryHotplugStatus) bool, last fc.MemoryHotplugStatus) fc.MemoryHotplugStatus {
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	for {
		if st, err := ops.MemoryHotplugStatus(ctx); err == nil {
			last = st
			if done(st) {
				return last
			}
		}
		select {
		case <-ctx.Done():
			return last
		case <-s.processExited():
			return last
		case <-time.After(memoryShrinkPoll):
		}
	}
}

// memoryShrinkFloorMB is the smallest hotplug request, in MiB, that keeps envd's limit, which
// envd recomputes from the smaller MemTotal, above what the user and PTY cgroups use plus marginMB.
// MemTotal falls one for one with the memory unplugged, so the floor is what is plugged now less
// the MemTotal above that need. envd's reserve at the current size is at least its reserve at a
// smaller one, so the floor errs high.
func memoryShrinkFloorMB(reading envd.MemoryReclaimResult, pluggedMB, marginMB int64) int64 {
	need := reading.Used + reading.Reserve + marginMB<<20
	spare := reading.MemTotal - need
	if spare <= 0 {
		return pluggedMB
	}

	return max(pluggedMB-spare>>20, 0)
}

// memoryShrinkTargetMB is the request a shrink unplugs towards: the larger of the size asked for
// and the floor, rounded up to a whole slot, and never above the size the start runs at.
func memoryShrinkTargetMB(askedMB, floorMB, fromMB int64) int64 {
	return min(fromMB, fc.MemoryHotplugUsableMB(max(askedMB, floorMB), 0))
}

// memoryRelease is the background release of a shrink's unplugged slots. cut and rest are set
// before done closes: whether a cancel ended it early, and the ranges it had not reached (nil when
// it was cut before it computed them).
type memoryRelease struct {
	cancel context.CancelFunc
	done   chan struct{}
	keptMB int64
	slotMB int64
	cut    bool
	rest   []block.Range
}

// startMemoryRelease starts the background release of the huge pages of the slots a shrink that
// settled at keptMB no longer uses.
func (s *Sandbox) startMemoryRelease(ctx context.Context, keptMB, slotMB int64) {
	s.runMemoryRelease(ctx, keptMB, slotMB, nil)
}

// runMemoryRelease releases ranges in the background, or every unplugged slot when ranges is nil.
func (s *Sandbox) runMemoryRelease(ctx context.Context, keptMB, slotMB int64, ranges []block.Range) {
	relCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	h := &memoryRelease{cancel: cancel, done: make(chan struct{}), keptMB: keptMB, slotMB: slotMB}
	s.memoryRelease.Store(h)
	go func() {
		defer close(h.done)
		defer cancel()
		h.cut, h.rest = s.releaseAfterShrink(relCtx, keptMB, slotMB, ranges)
	}()
}

// restartMemoryRelease finishes the release a Pause cut short, for a sandbox that runs on after it:
// an in-place checkpoint, a failed capture, or a retained pause its caller resumed.
func (s *Sandbox) restartMemoryRelease(ctx context.Context) {
	h := s.memoryRelease.Load()
	if h == nil {
		return
	}
	select {
	case <-h.done:
	default:
		return
	}
	select {
	case <-s.processExited():
		return
	default:
	}
	if h.cut {
		s.runMemoryRelease(ctx, h.keptMB, h.slotMB, h.rest)
	}
}

// stopMemoryRelease cancels a background release and waits for it, which takes one slot's
// release at most. Pause, Stop and Close call it before they read or close the guest memory file.
func (s *Sandbox) stopMemoryRelease() {
	if h := s.memoryRelease.Load(); h != nil {
		h.cancel()
		<-h.done
	}
}

// releaseAfterShrink releases ranges, or every unplugged slot when ranges is nil, records what it
// gave back, and returns whether a cancel cut it short and what it had not reached. It waits for
// the resume's prefaulting prefetcher first, which installs snapshot pages into guest memory and
// could otherwise land a page in a slot after its release, and for an in-place checkpoint's memory
// capture, which may still read slots the capture did not know were being released.
func (s *Sandbox) releaseAfterShrink(ctx context.Context, keptMB, slotMB int64, ranges []block.Range) (bool, []block.Range) {
	ctx, span := tracer.Start(ctx, "memory_shrink_release")
	defer span.End()
	began := time.Now()
	var released int64
	var err error
	if s.prefetchDone != nil {
		select {
		case <-s.prefetchDone:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if err == nil {
		err = s.waitForMemorySeal(ctx)
	}
	rest := ranges
	if err == nil {
		released, rest, err = s.releaseUnpluggedMemory(ctx, keptMB, slotMB, ranges)
	}
	outcome := memoryReleaseOutcome(released, err)
	elapsed := time.Since(began)
	attrs := metric.WithAttributes(attribute.String("outcome", outcome))
	memoryShrinkReleaseCounter.Add(ctx, 1, attrs)
	memoryShrinkReleaseDurHist.Record(ctx, elapsed.Milliseconds(), attrs)
	if released > 0 {
		memoryShrinkReleasedHist.Record(ctx, released, attrs)
	}
	span.SetAttributes(attribute.String("outcome", outcome), attribute.Int64("released_bytes", released))
	fields := []zap.Field{
		zap.String("outcome", outcome),
		zap.Int64("kept_mb", keptMB),
		zap.Int64("released_bytes", released),
		zap.Int64("release_ms", elapsed.Milliseconds()),
	}
	if err != nil {
		fields = append(fields, zap.Error(err))
		if outcome == memoryReleaseError || outcome == memoryReleaseUnsettled {
			telemetry.ReportError(ctx, "release of unplugged memory failed, the node keeps its huge pages reserved", err,
				attribute.Int64("kept_mb", keptMB), attribute.Int64("released_bytes", released))
		}
	}
	s.log().Info(ctx, "sandbox memory shrink release", fields...)

	return memoryReleaseRunsAgain(outcome, err), rest
}

// memoryReleaseRunsAgain is whether the next restart point runs a release that ended this way again:
// one a cancel cut short, and one whose guest had not settled.
func memoryReleaseRunsAgain(outcome string, err error) bool {
	return (outcome == memoryReleaseCancelled && errors.Is(err, context.Canceled)) || outcome == memoryReleaseUnsettled
}

// memoryReleaseOutcome classes how a release ended.
func memoryReleaseOutcome(released int64, err error) string {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, block.ErrMemfdClosed), errors.Is(err, ErrFcProcessExited):
		return memoryReleaseCancelled
	case errors.Is(err, errMemoryUnsettled):
		return memoryReleaseUnsettled
	case err != nil:
		return memoryReleaseError
	case released == 0:
		return memoryReleaseSkipped
	}

	return memoryReleaseReleased
}

// releaseUnpluggedMemory gives back the huge pages of ranges, or of every hotplug slot a sandbox
// that settled at keptMB no longer has plugged when ranges is nil, and returns how many bytes it
// released and the ranges it did not reach.
func (s *Sandbox) releaseUnpluggedMemory(ctx context.Context, keptMB, slotMB int64, ranges []block.Range) (int64, []block.Range, error) {
	if s.Resources == nil || s.memory == nil {
		return 0, nil, nil
	}
	memfd := s.memory.PeekMemfd(ctx)
	if memfd == nil {
		return 0, nil, nil
	}
	if slotMB <= 0 {
		slotMB = fc.MemoryHotplugSlotMiB
	}
	if ranges == nil {
		if s.process == nil {
			return 0, nil, nil
		}
		// A guest still plugging back up to kept could plug into a slot the release punches.
		if err := s.waitMemorySettled(ctx, keptMB); err != nil {
			return 0, nil, err
		}
		plugged, err := s.process.PluggedRanges(ctx)
		if err != nil {
			return 0, nil, err
		}
		ranges = releasableRanges((s.Config.RamMB+fc.MemoryHotplugUsableMB(keptMB, slotMB))<<20, memfd.MappedBytes(), slotMB<<20, plugged)
		// Recorded before the first punch, so a copy that runs after a cancelled release skips the
		// ranges it did not reach too: they are unplugged either way.
		s.recordReleasedMemory(ranges)
	}
	releaser, ok := s.memory.(uffd.MemoryReleaser)
	if !ok {
		released, err := memfd.Release(ctx, ranges)

		return released, unreleasedRanges(ranges, released), err
	}
	// The backend owns the memfd: it punches the ranges and marks the pages removed, and its
	// window then follows the guest down to the size it kept. The orchestrator's copy is left
	// as it is; the file's reservation is what the punch returns.
	released, err := releaser.ReleaseMemory(ctx, ranges)
	if err != nil {
		return released, unreleasedRanges(ranges, released), err
	}
	if resizer, ok := s.memory.(uffd.MemfdResizer); ok {
		// The ranges are released by now; only the backend's window is
		// left wide. Nothing reads the released ranges through it: they
		// are recorded above and left out of every export.
		if err := resizer.ResizeMemfd(ctx, memfdUnusedTailForKept(memfd.FileBytes(), s.Config.RamMB, keptMB, slotMB)); err != nil {
			return released, unreleasedRanges(ranges, released), fmt.Errorf("the memory was released, the backend's window did not follow: %w", err)
		}
	}

	return released, unreleasedRanges(ranges, released), nil
}

// waitMemorySettled waits, for memoryReleaseSettleWait at most, until Firecracker reports both the
// request and the plugged size at keptMB.
func (s *Sandbox) waitMemorySettled(ctx context.Context, keptMB int64) error {
	ops := s.memoryHotplug()
	deadline := time.Now().Add(memoryReleaseSettleWait)
	poll := memoryShrinkPoll
	var last fc.MemoryHotplugStatus
	for {
		st, err := hotplugStatus(ctx, ops, minTime(deadline, time.Now().Add(memoryReleaseSettlePollMax)))
		if err == nil {
			last = st
			if st.PluggedMB == keptMB && st.RequestedMB == keptMB {
				return nil
			}
		}
		wait := min(poll, time.Until(deadline))
		if wait <= 0 {
			return fmt.Errorf("%w: plugged %d MiB, requested %d MiB, kept %d MiB", errMemoryUnsettled, last.PluggedMB, last.RequestedMB, keptMB)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.processExited():
			return ErrFcProcessExited
		case <-time.After(wait):
		}
		poll = min(2*poll, memoryReleaseSettlePollMax)
	}
}

// unreleasedRanges is what is left of ranges once Release, which works through them in order,
// released the first released bytes.
func unreleasedRanges(ranges []block.Range, released int64) []block.Range {
	var out []block.Range
	for _, r := range ranges {
		switch {
		case released >= r.Size:
			released -= r.Size
		case released > 0:
			out = append(out, block.NewRange(r.Start+released, r.Size-released))
			released = 0
		default:
			out = append(out, r)
		}
	}

	return out
}

// recordReleasedMemory adds ranges to the ones no copy of guest memory may read.
func (s *Sandbox) recordReleasedMemory(ranges []block.Range) {
	if len(ranges) == 0 {
		return
	}
	for {
		prev := s.releasedMemory.Load()
		var next []block.Range
		if prev != nil {
			next = append(next, *prev...)
		}
		next = append(next, ranges...)
		if s.releasedMemory.CompareAndSwap(prev, &next) {
			return
		}
	}
}

// maskReleasedMemory takes the ranges a shrink released out of the pages a memory export copies.
// Firecracker already leaves unplugged slots out of its dirty and resident bitmaps; the
// orchestrator's own dirty tracking and the union with earlier in-place exports can still name
// pages the guest wrote before it unplugged them, and reading those from the memory file would
// take a huge page back without a reservation. The snapshot keeps the parent's content for them,
// as it does for every unplugged slot.
func (s *Sandbox) maskReleasedMemory(meta *header.DiffMetadata) {
	ranges := s.releasedMemory.Load()
	if ranges == nil || meta == nil || meta.Dirty == nil || meta.BlockSize <= 0 {
		return
	}
	for _, r := range *ranges {
		first := uint64(r.Start / meta.BlockSize)
		end := uint64((r.Start + r.Size + meta.BlockSize - 1) / meta.BlockSize)
		meta.Dirty.RemoveRange(first, end)
	}
}

// releasableRanges are the slots, in slots of slotBytes from floorBytes up to endBytes, that no
// plugged range touches, with adjacent slots joined. floorBytes is boot RAM plus the kept request
// rounded up to a slot: Firecracker refuses plugs above it, so the guest cannot come back into a
// released slot. endBytes is the end of this process's mapping of the guest memory file: the rest
// holds no reservation to give back.
func releasableRanges(floorBytes, endBytes, slotBytes int64, plugged []block.Range) []block.Range {
	var out []block.Range
	for off := floorBytes; off+slotBytes <= endBytes; off += slotBytes {
		touched := false
		for _, p := range plugged {
			if p.Start < off+slotBytes && off < p.Start+p.Size {
				touched = true

				break
			}
		}
		if touched {
			continue
		}
		if n := len(out); n > 0 && out[n-1].Start+out[n-1].Size == off {
			out[n-1].Size += slotBytes

			continue
		}
		out = append(out, block.NewRange(off, slotBytes))
	}

	return out
}

// reclaimGuestMemory asks envd to reclaim up to bytes of page cache and report what the user and
// PTY cgroups hold; tests replace it through memoryReclaim.
func (s *Sandbox) reclaimGuestMemory(ctx context.Context, bytes int64, timeout time.Duration) (envd.MemoryReclaimResult, error) {
	if timeout <= 0 {
		return envd.MemoryReclaimResult{}, errors.New("no time left to ask envd")
	}
	if s.memoryReclaim != nil {
		return s.memoryReclaim(ctx, bytes, timeout)
	}

	return s.callEnvdMemoryReclaim(ctx, bytes, timeout)
}

// callEnvdMemoryReclaim calls envd's POST /memory/reclaim, which reclaims up to bytes of page cache
// and reports what the user and PTY cgroups hold. An envd without the endpoint answers 404.
func (s *Sandbox) callEnvdMemoryReclaim(ctx context.Context, bytes int64, timeout time.Duration) (envd.MemoryReclaimResult, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resp, err := s.doEnvdPost(ctx, "memory/reclaim", "bytes="+strconv.FormatInt(max(bytes, 0), 10))
	if err != nil {
		return envd.MemoryReclaimResult{}, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound, http.StatusMethodNotAllowed:
		return envd.MemoryReclaimResult{}, errEnvdMemoryReclaimUnsupported
	default:
		return envd.MemoryReclaimResult{}, fmt.Errorf("memory/reclaim returned %d: %s", resp.StatusCode, envdErrorBody(resp.Body))
	}
	var result envd.MemoryReclaimResult
	if err := decodeEnvdResult(resp.Body, &result); err != nil {
		return envd.MemoryReclaimResult{}, fmt.Errorf("decode memory/reclaim result: %w", err)
	}

	return result, nil
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}

	return b
}
