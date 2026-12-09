//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/envd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// shrinkGuest is a guest's hotplug region under a shrink: each status read moves the plugged size
// one step towards the request, never below what the guest cannot give back (stuckMB); plugging
// back up is immediate. failRequest fails that request (1-based).
type shrinkGuest struct {
	mu          sync.Mutex
	plugged     int64
	requested   int64
	stuckMB     int64
	stepMB      int64
	failRequest int
	requests    []int64
}

func (g *shrinkGuest) RequestMemoryHotplug(ctx context.Context, mb int64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requests = append(g.requests, mb)
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.failRequest == len(g.requests) {
		return errors.New("firecracker refused")
	}
	g.requested = mb

	return nil
}

func (g *shrinkGuest) MemoryHotplugStatus(context.Context) (fc.MemoryHotplugStatus, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case g.plugged < g.requested:
		g.plugged = g.requested
	case g.plugged > g.requested:
		next := g.requested
		if g.stepMB > 0 {
			next = max(g.requested, g.plugged-g.stepMB)
		}
		g.plugged = max(next, min(g.plugged, g.stuckMB))
	}

	return fc.MemoryHotplugStatus{PluggedMB: g.plugged, RequestedMB: g.requested, SlotMB: fc.MemoryHotplugSlotMiB}, nil
}

func (g *shrinkGuest) sent() []int64 {
	g.mu.Lock()
	defer g.mu.Unlock()

	return append([]int64(nil), g.requests...)
}

// idleGuestMemory is envd's report for a 4 GiB guest whose processes use 33 MiB.
var idleGuestMemory = envd.MemoryReclaimResult{MemTotal: 4048 << 20, Used: 33 << 20, Reserve: 176 << 20}

// shrinkSandbox is a sandbox of 1 GiB boot RAM paused at 4 GiB, resumed asking for shrinkToMB.
func shrinkSandbox(guest *shrinkGuest, shrinkToMB int64, wait time.Duration, reclaim func() (envd.MemoryReclaimResult, error)) *Sandbox {
	s := &Sandbox{
		Metadata: &Metadata{
			Runtime: sandboxtypes.RuntimeMetadata{SandboxID: "shrink-test"},
			Config:  NewConfig(Config{RamMB: 1024, MemoryMB: 4096, MemoryShrinkToMB: shrinkToMB, MemoryShrinkWait: wait}),
		},
		memoryHotplugMB: 3072,
		hotplugOps:      guest,
		APIStoredConfig: &orchestrator.SandboxConfig{RamMb: 1024, MemoryMb: 4096, MemoryShrinkToMb: &shrinkToMB},
	}
	s.memoryHotplugRequestedMB.Store(3072)
	s.memoryReclaim = func(context.Context, int64, time.Duration) (envd.MemoryReclaimResult, error) { return reclaim() }
	s.memoryReinit = func(context.Context) *envdReinit { return nil }
	if sh := newMemoryShrink(s.Config, 3072); sh != nil {
		s.memoryShrink.Store(sh)
	}

	return s
}

func reclaimReturns(r envd.MemoryReclaimResult, err error) func() (envd.MemoryReclaimResult, error) {
	return func() (envd.MemoryReclaimResult, error) { return r, err }
}

func TestShrinkMemory(t *testing.T) {
	t.Parallel()
	busy := envd.MemoryReclaimResult{MemTotal: 4048 << 20, Used: 2600 << 20, Reserve: 176 << 20}

	tests := []struct {
		name     string
		guest    *shrinkGuest
		shrinkTo int64
		wait     time.Duration
		reclaim  func() (envd.MemoryReclaimResult, error)
		outcome  string
		keptMB   int64
		requests []int64
		settled  bool
	}{
		{
			name: "an idle guest reaches the size asked for", guest: &shrinkGuest{plugged: 3072, requested: 3072, stepMB: 512},
			shrinkTo: 1024, wait: time.Second, reclaim: reclaimReturns(idleGuestMemory, nil),
			outcome: memoryShrinkReached, keptMB: 0, requests: []int64{0}, settled: true,
		},
		{
			name: "processes using memory stop it at the floor", guest: &shrinkGuest{plugged: 3072, requested: 3072},
			shrinkTo: 1024, wait: time.Second, reclaim: reclaimReturns(busy, nil),
			outcome: memoryShrinkFloor, keptMB: 2176, requests: []int64{2176}, settled: true,
		},
		{
			name:  "a guest that cannot give the memory back in time keeps the rest, rounded up to a slot",
			guest: &shrinkGuest{plugged: 3072, requested: 3072, stuckMB: 1950}, shrinkTo: 1024, wait: 50 * time.Millisecond,
			reclaim: reclaimReturns(idleGuestMemory, nil), outcome: memoryShrinkPartial, keptMB: 2048, requests: []int64{0, 2048}, settled: true,
		},
		{
			name:  "a failed cancel reports the size it started with",
			guest: &shrinkGuest{plugged: 3072, requested: 3072, stuckMB: 1950, failRequest: 2}, shrinkTo: 1024, wait: 50 * time.Millisecond,
			reclaim: reclaimReturns(idleGuestMemory, nil), outcome: memoryShrinkFirecrackerError, keptMB: 3072, requests: []int64{0, 2048},
		},
		{
			name:  "a failed unplug request keeps the size",
			guest: &shrinkGuest{plugged: 3072, requested: 3072, failRequest: 1}, shrinkTo: 1024, wait: time.Second,
			reclaim: reclaimReturns(idleGuestMemory, nil), outcome: memoryShrinkFirecrackerError, keptMB: 3072, requests: []int64{0},
		},
		{
			name: "an envd without the endpoint keeps the size", guest: &shrinkGuest{plugged: 3072, requested: 3072},
			shrinkTo: 1024, wait: time.Second, reclaim: reclaimReturns(envd.MemoryReclaimResult{}, errEnvdMemoryReclaimUnsupported),
			outcome: memoryShrinkEnvdUnsupported, keptMB: 3072,
		},
		{
			name: "an envd that fails keeps the size", guest: &shrinkGuest{plugged: 3072, requested: 3072},
			shrinkTo: 1024, wait: time.Second, reclaim: reclaimReturns(envd.MemoryReclaimResult{}, errors.New("memory/reclaim returned 500")),
			outcome: memoryShrinkEnvdUnavailable, keptMB: 3072,
		},
		{
			name: "a size that is not whole slots keeps the size", guest: &shrinkGuest{plugged: 3072, requested: 3072},
			shrinkTo: 1100, wait: time.Second, reclaim: reclaimReturns(idleGuestMemory, nil), outcome: memoryShrinkInvalidTarget, keptMB: 3072,
		},
		{
			name: "a size below boot RAM keeps the size", guest: &shrinkGuest{plugged: 3072, requested: 3072},
			shrinkTo: 512, wait: time.Second, reclaim: reclaimReturns(idleGuestMemory, nil), outcome: memoryShrinkInvalidTarget, keptMB: 3072,
		},
		{
			name: "a size at the paused one has nothing to unplug", guest: &shrinkGuest{plugged: 3072, requested: 3072},
			shrinkTo: 4096, wait: time.Second, reclaim: reclaimReturns(idleGuestMemory, nil), outcome: memoryShrinkNothing, keptMB: 3072,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := shrinkSandbox(tt.guest, tt.shrinkTo, tt.wait, tt.reclaim)
			r := s.shrinkMemory(t.Context(), s.memoryShrink.Load())
			s.stopMemoryRelease()
			assert.Equal(t, tt.outcome, r.outcome, "err: %v", r.err)
			assert.Equal(t, tt.keptMB, r.keptMB)
			assert.Equal(t, tt.keptMB, s.MemoryHotplugRequestedMB(), "the sandbox reports the size it kept")
			assert.Equal(t, tt.requests, tt.guest.sent())
			assert.Equal(t, tt.settled, r.settled)
			assert.Equal(t, tt.settled, r.release, "the release starts only once the guest settled")
		})
	}
}

// The start's deadline bounds the shrink: with less than the margin left, it does not begin.
func TestShrinkMemoryRespectsTheStartDeadline(t *testing.T) {
	t.Parallel()
	guest := &shrinkGuest{plugged: 3072, requested: 3072}
	s := shrinkSandbox(guest, 1024, time.Second, reclaimReturns(idleGuestMemory, nil))
	ctx, cancel := context.WithTimeout(t.Context(), memoryResizeDeadlineMargin/2)
	defer cancel()
	r := s.shrinkMemory(ctx, s.memoryShrink.Load())
	assert.Equal(t, memoryShrinkDeadline, r.outcome)
	assert.Empty(t, guest.sent())
}

// A start deadline that ends the unplug's wait leaves the cancel its own budget, so the shrink
// keeps what the guest gave back instead of failing at the size it paused with.
func TestShrinkMemoryCancelsPastTheStartDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		guest := &shrinkGuest{plugged: 3072, requested: 3072, stuckMB: 1950}
		s := shrinkSandbox(guest, 1024, 5*time.Second, reclaimReturns(idleGuestMemory, nil))
		ctx, cancel := context.WithTimeout(t.Context(), memoryResizeDeadlineMargin+500*time.Millisecond)
		defer cancel()
		r := s.shrinkMemory(ctx, s.memoryShrink.Load())
		s.stopMemoryRelease()
		require.NoError(t, r.err)
		assert.Equal(t, memoryShrinkPartial, r.outcome)
		assert.Equal(t, int64(2048), r.keptMB)
		assert.True(t, r.release, "the release starts though the guest had no time to settle within the start")
		assert.Equal(t, []int64{0, 2048}, guest.sent())
	})
}

// A start deadline too close for a hotplug request to answer in time sends none: a request applied
// with its answer lost would leave the guest unplugging while the start reports the larger size.
func TestShrinkMemoryNeedsTimeForTheRequest(t *testing.T) {
	t.Parallel()
	guest := &shrinkGuest{plugged: 3072, requested: 3072}
	s := shrinkSandbox(guest, 1024, time.Second, reclaimReturns(idleGuestMemory, nil))
	ctx, cancel := context.WithTimeout(t.Context(), memoryResizeDeadlineMargin+memoryShrinkRequestTimeout/2)
	defer cancel()
	r := s.shrinkMemory(ctx, s.memoryShrink.Load())
	assert.Equal(t, memoryShrinkDeadline, r.outcome)
	assert.Empty(t, guest.sent())
}

// After a shrink the sandbox's configuration names the size it kept and no shrink, so a migration
// or a resume-fresh checkpoint neither refuses it, nor shrinks again, nor grows back.
func TestCompleteMemoryShrinkSettlesTheConfig(t *testing.T) {
	t.Parallel()
	guest := &shrinkGuest{plugged: 3072, requested: 3072, stuckMB: 1950}
	s := shrinkSandbox(guest, 1024, 50*time.Millisecond, reclaimReturns(idleGuestMemory, nil))
	s.completeMemoryShrink(t.Context())
	s.stopMemoryRelease()
	assert.Equal(t, int64(3072), s.MemoryMB())
	assert.Equal(t, int64(3072), s.Config.MemoryMB)
	assert.Zero(t, s.Config.MemoryShrinkToMB)
	assert.Equal(t, int64(3072), s.APIStoredConfig.GetMemoryMb())
	assert.Nil(t, s.APIStoredConfig.MemoryShrinkToMb)
	assert.Nil(t, s.memoryShrink.Load(), "the shrink runs once")
}

func TestNewMemoryShrink(t *testing.T) {
	t.Parallel()
	cfg := func(memoryMB, shrinkTo int64, wait time.Duration) *Config {
		return NewConfig(Config{RamMB: 1024, MemoryMB: memoryMB, MemoryShrinkToMB: shrinkTo, MemoryShrinkWait: wait})
	}
	skipEnvd := cfg(4096, 2048, time.Second)
	skipEnvd.SkipEnvdWait = true

	for name, tc := range map[string]struct {
		config     *Config
		none       bool
		invalid    bool
		wantTarget int64
	}{
		"a node whose shrinking is off ignores the request": {config: cfg(4096, 2048, 0), none: true},
		"no request, no shrink":                             {config: cfg(4096, 0, time.Second), none: true},
		"a start that skips envd cannot shrink":             {config: skipEnvd, none: true},
		"a size it can take":                                {config: cfg(4096, 2048, time.Second), wantTarget: 1024},
		"a start that names no size to shrink from":         {config: cfg(0, 2048, time.Second), invalid: true},
		"a size below boot RAM":                             {config: cfg(4096, 512, time.Second), invalid: true},
		"a size that is not whole slots":                    {config: cfg(4096, 1100, time.Second), invalid: true},
		"a size above the start's is nothing to unplug":     {config: cfg(4096, 8192, time.Second), wantTarget: 3072},
		"not below the paused size, whole slots or not":     {config: cfg(4096, 4100, time.Second), wantTarget: 3072},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sh := newMemoryShrink(tc.config, 3072)
			if tc.none {
				assert.Nil(t, sh)

				return
			}
			require.NotNil(t, sh)
			if tc.invalid {
				require.Error(t, sh.invalid)

				return
			}
			require.NoError(t, sh.invalid)
			assert.Equal(t, tc.wantTarget, sh.targetMB)
			assert.Equal(t, time.Second, sh.wait)
		})
	}
}

// The host stats wait for a shrink's done, which closes however the shrink ends.
func TestMemoryShrinkDoneClosesOnEveryEnd(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		shrinkTo int64
		end      func(*Sandbox, context.Context)
	}{
		"the shrink ran":            {shrinkTo: 1024, end: (*Sandbox).completeMemoryShrink},
		"the size asked is invalid": {shrinkTo: 1100, end: (*Sandbox).completeMemoryShrink},
		"a cold boot took it":       {shrinkTo: 1024, end: (*Sandbox).shrinkOnColdBoot},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			guest := &shrinkGuest{plugged: 3072, requested: 3072}
			s := shrinkSandbox(guest, tc.shrinkTo, 50*time.Millisecond, reclaimReturns(idleGuestMemory, nil))
			sh := s.memoryShrink.Load()
			require.NotNil(t, sh)
			tc.end(s, t.Context())
			s.stopMemoryRelease()
			select {
			case <-sh.done:
			default:
				require.Fail(t, "done is still open")
			}
		})
	}
}

func TestColdBootShrinkTarget(t *testing.T) {
	t.Parallel()
	got, err := ColdBootShrinkTarget(2048, 4096, 1024, 3072)
	require.NoError(t, err)
	assert.Equal(t, int64(2048), got)
	got, err = ColdBootShrinkTarget(1024, 4096, 1024, 3072)
	require.NoError(t, err)
	assert.Equal(t, int64(1024), got, "down to boot RAM")
	for _, bad := range [][2]int64{{512, 4096}, {1100, 4096}, {2048, 0}} {
		_, err := ColdBootShrinkTarget(bad[0], bad[1], 1024, 3072)
		require.Error(t, err, "shrink to %d from %d", bad[0], bad[1])
		require.NotErrorIs(t, err, ErrMemoryShrinkNotSmaller)
	}
	_, err = ColdBootShrinkTarget(2048, 8192, 1024, 512)
	require.Error(t, err, "above the region")
	// Not below the paused size is nothing to unplug, as on a resume, whatever else is wrong with it.
	for _, notSmaller := range []int64{4096, 4100, 8192} {
		_, err := ColdBootShrinkTarget(notSmaller, 4096, 1024, 3072)
		require.ErrorIs(t, err, ErrMemoryShrinkNotSmaller, "shrink to %d", notSmaller)
	}
}

func TestMemoryShrinkFloorMB(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	// A 1 GiB guest with 2 GiB plugged: MemTotal about 2.95 GiB.
	reading := envd.MemoryReclaimResult{MemTotal: 3020 * mib, Used: 600 * mib, Reserve: 160 * mib}

	// Need 600+160+256 = 1016 MiB of MemTotal; 2004 MiB spare, so 2048-2004 = 44 MiB stays.
	assert.Equal(t, int64(44), memoryShrinkFloorMB(reading, 2048, 256))

	reading.Used = 2900 * mib
	assert.Equal(t, int64(2048), memoryShrinkFloorMB(reading, 2048, 256), "no spare memory keeps everything plugged")

	reading.Used = 10 * mib
	assert.Equal(t, int64(0), memoryShrinkFloorMB(reading, 2048, 0), "an idle guest can unplug the whole region")
}

func TestMemoryShrinkMappedUnfitBytes(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20

	for name, tc := range map[string]struct {
		keptMB int64
		mapped int64
		want   int64
	}{
		"the mapped pages still fit":                      {keptMB: 2048, mapped: 1500 * mib, want: 0},
		"part of the mapped pages no longer fits":         {keptMB: 1024, mapped: 1500 * mib, want: 772 * mib},
		"never more than the mapped pages":                {keptMB: 0, mapped: 1500 * mib, want: 1500 * mib},
		"a shrink that unplugged nothing dropped nothing": {keptMB: 4096, mapped: 1500 * mib, want: 0},
		"an envd that does not report mapped pages":       {keptMB: 0, mapped: 0, want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := memoryShrinkResult{
				readMB:        4096,
				memTotalBytes: 6000 * mib,
				usedBytes:     2000 * mib,
				reserveBytes:  200 * mib,
				mappedBytes:   tc.mapped,
				keptMB:        tc.keptMB,
			}
			assert.Equal(t, tc.want, r.mappedUnfitBytes())
		})
	}
}

func TestMemoryShrinkTargetMB(t *testing.T) {
	t.Parallel()
	assert.Equal(t, int64(512), memoryShrinkTargetMB(512, 44, 2048), "the floor below the ask leaves the ask")
	assert.Equal(t, int64(768), memoryShrinkTargetMB(512, 700, 2048), "a floor above the ask rounds up to a slot")
	assert.Equal(t, int64(2048), memoryShrinkTargetMB(0, 2047, 2048), "never above the size the start runs at")
	assert.Equal(t, int64(0), memoryShrinkTargetMB(0, 0, 2048))
}

func TestReleasableRanges(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	ram, slot := 1024*mib, 128*mib
	boot := block.NewRange(0, ram)
	mappedEnd := ram + 1024*mib

	assert.Equal(t, []block.Range{block.NewRange(ram, 1024*mib)}, releasableRanges(ram, mappedEnd, slot, []block.Range{boot}),
		"a guest that kept nothing above boot RAM releases the whole mapped region")
	assert.Empty(t, releasableRanges(ram, mappedEnd, slot, []block.Range{boot, block.NewRange(ram, 1024*mib)}), "everything plugged releases nothing")

	// Kept two slots: the floor is the end of slot 1. Slot 5 still holds a busy sub-block.
	plugged := []block.Range{boot, block.NewRange(ram, 2*slot), block.NewRange(ram+5*slot+2*mib, 2*mib)}
	assert.Equal(t, []block.Range{
		block.NewRange(ram+2*slot, 3*slot),
		block.NewRange(ram+6*slot, 2*slot),
	}, releasableRanges(ram+2*slot, mappedEnd, slot, plugged))

	// An unplugged slot below the kept size is left alone: the guest may plug back into it.
	assert.Equal(t, []block.Range{block.NewRange(ram+4*slot, 4*slot)},
		releasableRanges(ram+4*slot, mappedEnd, slot, []block.Range{boot, block.NewRange(ram, slot)}))

	// The tail past this process's mapping holds no reservation.
	assert.Equal(t, []block.Range{block.NewRange(ram+2*slot, 2*slot)},
		releasableRanges(ram+2*slot, ram+4*slot, slot, []block.Range{boot, block.NewRange(ram, 2*slot)}))
}

func TestMemoryReleaseOutcome(t *testing.T) {
	t.Parallel()
	assert.Equal(t, memoryReleaseReleased, memoryReleaseOutcome(128<<20, nil))
	assert.Equal(t, memoryReleaseSkipped, memoryReleaseOutcome(0, nil))
	assert.Equal(t, memoryReleaseCancelled, memoryReleaseOutcome(0, context.Canceled))
	assert.Equal(t, memoryReleaseCancelled, memoryReleaseOutcome(0, block.ErrMemfdClosed))
	assert.Equal(t, memoryReleaseError, memoryReleaseOutcome(0, errors.New("punch failed")))
	assert.Equal(t, memoryReleaseUnsettled, memoryReleaseOutcome(0, fmt.Errorf("wrapped: %w", errMemoryUnsettled)))
}

// Pause, Stop and Close wait for a running release, which a cancel ends.
func TestStopMemoryReleaseWaitsForTheRelease(t *testing.T) {
	t.Parallel()
	s := &Sandbox{Metadata: &Metadata{Config: NewConfig(Config{RamMB: 1024})}}
	never := make(chan struct{})
	s.prefetchDone = never
	s.startMemoryRelease(t.Context(), 0, 128)
	h := s.memoryRelease.Load()
	require.NotNil(t, h)
	select {
	case <-h.done:
		require.Fail(t, "the release waits for the prefetcher")
	case <-time.After(20 * time.Millisecond):
	}
	s.stopMemoryRelease()
	select {
	case <-h.done:
	default:
		require.Fail(t, "stopMemoryRelease returned before the release ended")
	}
	s.stopMemoryRelease()
}

// A release a Pause cut runs again once the sandbox runs on; a finished one does not.
func TestRestartMemoryRelease(t *testing.T) {
	t.Parallel()
	s := &Sandbox{Metadata: &Metadata{Config: NewConfig(Config{RamMB: 1024})}}
	prefetched := make(chan struct{})
	s.prefetchDone = prefetched
	s.startMemoryRelease(t.Context(), 0, 128)
	cut := s.memoryRelease.Load()
	s.stopMemoryRelease()
	require.True(t, cut.cut)
	close(prefetched)
	s.restartMemoryRelease(t.Context())
	again := s.memoryRelease.Load()
	require.NotSame(t, cut, again)
	<-again.done
	assert.False(t, again.cut)
	assert.Equal(t, int64(128), again.slotMB)
	s.restartMemoryRelease(t.Context())
	assert.Same(t, again, s.memoryRelease.Load())
}

// The release punches nothing until the guest settled at the size the shrink kept.
func TestWaitMemorySettled(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		guest   *shrinkGuest
		wantErr error
	}{
		"settled already":                {guest: &shrinkGuest{plugged: 2048, requested: 2048}},
		"plugs back up to the kept size": {guest: &shrinkGuest{plugged: 1920, requested: 2048}},
		"still unplugging, then done":    {guest: &shrinkGuest{plugged: 2560, requested: 2048, stepMB: 128}},
		"never gets there":               {guest: &shrinkGuest{plugged: 2560, requested: 2048, stuckMB: 2560}, wantErr: errMemoryUnsettled},
		// The cancel reaches a guest driver busy migrating a block only once that is done.
		"settles after the start's wait": {guest: &shrinkGuest{plugged: 3072, requested: 2048, stepMB: 64}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s := &Sandbox{hotplugOps: tc.guest}
				err := s.waitMemorySettled(t.Context(), 2048)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)

					return
				}
				require.NoError(t, err)
			})
		})
	}
}

// A release whose guest had not settled runs again at the next restart point, like a cancelled one;
// one that ended for good does not.
func TestMemoryReleaseRunsAgain(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"cancelled by a pause":    {err: context.Canceled, want: true},
		"the guest never settled": {err: fmt.Errorf("wrapped: %w", errMemoryUnsettled), want: true},
		"the memory file closed":  {err: block.ErrMemfdClosed},
		"the VM exited":           {err: ErrFcProcessExited},
		"a punch failed":          {err: errors.New("punch failed")},
		"finished":                {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, memoryReleaseRunsAgain(memoryReleaseOutcome(0, tc.err), tc.err))
		})
	}
}

func TestUnreleasedRanges(t *testing.T) {
	t.Parallel()
	ranges := []block.Range{block.NewRange(0, 256), block.NewRange(512, 128)}
	for name, tc := range map[string]struct {
		released int64
		want     []block.Range
	}{
		"nothing released":  {released: 0, want: ranges},
		"part of the first": {released: 128, want: []block.Range{block.NewRange(128, 128), block.NewRange(512, 128)}},
		"the first exactly": {released: 256, want: []block.Range{block.NewRange(512, 128)}},
		"into the second":   {released: 300, want: []block.Range{block.NewRange(556, 84)}},
		"everything":        {released: 384, want: nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, unreleasedRanges(ranges, tc.released))
		})
	}
}

// envd's reclaim has a budget of its own: a reclaim slower than the whole wait still leaves the
// unplug its wait, which starts once envd answered.
func TestShrinkMemoryReclaimHasItsOwnBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		guest := &shrinkGuest{plugged: 3072, requested: 3072, stepMB: 128}
		slowReclaim := func() (envd.MemoryReclaimResult, error) {
			time.Sleep(800 * time.Millisecond)

			return idleGuestMemory, nil
		}
		s := shrinkSandbox(guest, 1024, 300*time.Millisecond, slowReclaim)
		r := s.shrinkMemory(t.Context(), s.memoryShrink.Load())
		s.stopMemoryRelease()
		assert.Equal(t, memoryShrinkReached, r.outcome, "err: %v", r.err)
		assert.Zero(t, r.keptMB)
		assert.Equal(t, 800*time.Millisecond, r.envd)
	})
}

// The /init that has envd recompute its limit is cut when its wait ends unanswered, so none is left
// in flight across the envd upgrade that follows a resume.
func TestRecomputeEnvdLimitCutsAnUnansweredInit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := shrinkSandbox(&shrinkGuest{}, 1024, time.Second, reclaimReturns(idleGuestMemory, nil))
		var cut error
		rd := newEnvdReinit(func(err error) { cut = err })
		require.True(t, rd.begin(true), "the /init is in flight")
		s.memoryReinit = func(context.Context) *envdReinit { return rd }
		s.recomputeEnvdLimit(t.Context(), time.Now().Add(10*time.Millisecond))
		rd.mu.Lock()
		replaced := rd.replaced
		rd.mu.Unlock()
		assert.True(t, replaced)
		assert.ErrorIs(t, cut, errEnvdReinitCut, "the cut cancels the /init in flight")
	})
}

// A resume whose guest reset before envd answered never ran its shrink; the cold boot that
// replaces it plugs the smaller size and starts from a configuration that names it.
func TestShrinkOnColdBoot(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		shrinkTo int64
		pending  bool
		wantMB   int64
	}{
		"the boot plugs the smaller size":  {shrinkTo: 1024, pending: true, wantMB: 1024},
		"a size it cannot take keeps size": {shrinkTo: 1100, pending: true, wantMB: 4096},
		"a size not below it keeps size":   {shrinkTo: 8192, pending: true, wantMB: 4096},
		"nothing pending changes nothing":  {shrinkTo: 1024, pending: false, wantMB: 4096},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := shrinkSandbox(&shrinkGuest{}, tc.shrinkTo, time.Second, reclaimReturns(idleGuestMemory, nil))
			if !tc.pending {
				s.memoryShrink.Store(nil)
			}
			s.shrinkOnColdBoot(t.Context())
			assert.Equal(t, tc.wantMB, s.Config.MemoryMB)
			assert.Equal(t, tc.wantMB, s.MemoryMB(), "the ended sandbox's host stats name the boot's size")
			assert.Nil(t, s.memoryShrink.Load())
			if tc.pending {
				assert.Zero(t, s.Config.MemoryShrinkToMB)
				assert.Equal(t, tc.wantMB, s.APIStoredConfig.GetMemoryMb())
				assert.Nil(t, s.APIStoredConfig.MemoryShrinkToMb)
			}
		})
	}
}

// A memory export never copies a range a shrink released, whatever the dirty tracking says.
func TestMaskReleasedMemory(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	s := &Sandbox{}
	s.recordReleasedMemory([]block.Range{block.NewRange(2048*mib, 256*mib)})
	s.recordReleasedMemory([]block.Range{block.NewRange(3072*mib, 128*mib)})
	// 2 MiB pages: 1024 to 1151 and 1536 to 1599 were released.
	meta := &header.DiffMetadata{Dirty: roaring.BitmapOf(10, 1023, 1024, 1100, 1151, 1152, 1536, 1599, 1600), BlockSize: 2 * mib}
	s.maskReleasedMemory(meta)
	assert.Equal(t, []uint32{10, 1023, 1152, 1600}, meta.Dirty.ToArray())

	untouched := &header.DiffMetadata{Dirty: roaring.BitmapOf(1024), BlockSize: 2 * mib}
	(&Sandbox{}).maskReleasedMemory(untouched)
	assert.Equal(t, []uint32{1024}, untouched.Dirty.ToArray(), "a sandbox that released nothing copies everything")
}
