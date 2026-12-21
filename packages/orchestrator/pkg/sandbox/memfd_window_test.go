//go:build linux

package sandbox

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
)

// windowHandler is a uffd.Handler that only records what the restore does to its memfd window; the
// methods the tests never reach stay nil.
type windowHandler struct {
	uffd.Handler

	memfd    *block.Memfd
	extended []int64
	sealed   int
}

func (h *windowHandler) ExtendMemfd(n int64) error {
	h.extended = append(h.extended, n)

	return nil
}

func (h *windowHandler) SealMemfd() { h.sealed++ }

func (h *windowHandler) PeekMemfd(context.Context) *block.Memfd {
	return h.memfd
}

// resizingHandler is a windowHandler whose window follows the guest's size both ways.
type resizingHandler struct {
	windowHandler

	resized []int64
	refuse  error
}

func (h *resizingHandler) ResizeMemfd(_ context.Context, unusedTail int64) error {
	h.resized = append(h.resized, unusedTail)

	return h.refuse
}

// emptyMemfd is a memfd of size bytes with no page written, mapped whole: a guest memory file as
// a cold boot creates it.
func emptyMemfd(t *testing.T, size int64) *block.Memfd {
	t.Helper()

	fd, err := unix.MemfdCreate("window-test", unix.MFD_CLOEXEC)
	require.NoError(t, err)
	file := os.NewFile(uintptr(fd), "window-test")
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	require.NoError(t, file.Truncate(size))
	owned, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	require.NoError(t, err)
	memfd, err := block.NewFromFd(owned)
	require.NoError(t, err)
	t.Cleanup(func() { memfd.Close() })

	return memfd
}

func TestResizeMemfdWindowTellsAResizerTheSize(t *testing.T) {
	t.Parallel()

	plain := &windowHandler{}
	require.NoError(t, resizeMemfdWindow(t.Context(), plain, 512<<20))
	assert.Equal(t, []int64{512 << 20}, plain.extended, "a handler that only grows is extended")

	resizer := &resizingHandler{}
	require.NoError(t, resizeMemfdWindow(t.Context(), resizer, 512<<20))
	assert.Equal(t, []int64{512 << 20}, resizer.resized, "a resizer is told the size")
	assert.Empty(t, resizer.extended, "and never extended")

	resizer.refuse = errors.New("window refused")
	assert.ErrorIs(t, resizeMemfdWindow(t.Context(), resizer, 0), resizer.refuse)
}

func TestSealMemfdAfterRestoreKeepsAResizerOpen(t *testing.T) {
	t.Parallel()

	plain := &windowHandler{memfd: emptyMemfd(t, 4<<20)}
	sealMemfdAfterRestore(t.Context(), plain)
	assert.Equal(t, 1, plain.sealed, "a handler that only grows seals its window")
	require.NoError(t, plain.memfd.Extend(0), "and the orchestrator's copy stays as SealMemfd left it")

	resizer := &resizingHandler{windowHandler: windowHandler{memfd: emptyMemfd(t, 4<<20)}}
	sealMemfdAfterRestore(t.Context(), resizer)
	assert.Zero(t, resizer.sealed, "a resizer's window follows the guest")
	require.ErrorIs(t, resizer.memfd.Extend(0), block.ErrMemfdSealed, "the orchestrator's own copy is sealed")

	none := &resizingHandler{}
	sealMemfdAfterRestore(t.Context(), none)
	assert.Zero(t, none.sealed, "no memfd, nothing to seal")
}

func TestMemfdUnusedTailForKept(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	file := (1024 + 3072) * mib

	assert.Equal(t, memoryHotplugUnusedBytes(3072, 128, 1024), memfdUnusedTailForKept(file, 1024, 1024, 128), "the shrink's tail is the restore's for the same size")
	assert.Equal(t, int64(0), memfdUnusedTailForKept(file, 1024, 3072, 128), "keeping the whole region leaves no tail")
	assert.Equal(t, int64(0), memfdUnusedTailForKept(file, 1024, 4096, 128), "a kept size above the region never asks for a negative tail")
}

// releasingMemory is a memory backend that owns the guest memfd: the sandbox asks it to release
// and to resize, and its own copy of the memfd is left alone.
type releasingMemory struct {
	*uffd.NoopMemory

	memfd    *block.Memfd
	released [][]block.Range
	resized  []int64
	refuse   error
	short    int64
}

func (m *releasingMemory) PeekMemfd(context.Context) *block.Memfd { return m.memfd }

func (m *releasingMemory) ReleaseMemory(_ context.Context, ranges []block.Range) (int64, error) {
	m.released = append(m.released, ranges)
	if m.refuse != nil {
		return m.short, m.refuse
	}
	var n int64
	for _, r := range ranges {
		n += r.Size
	}

	return n, nil
}

func (m *releasingMemory) ResizeMemfd(_ context.Context, unusedTail int64) error {
	m.resized = append(m.resized, unusedTail)

	return nil
}

// peekingMemory is a memory backend that hands the sandbox its memfd and nothing more: the
// sandbox punches the ranges in that copy itself.
type peekingMemory struct {
	*uffd.NoopMemory

	memfd *block.Memfd
}

func (m *peekingMemory) PeekMemfd(context.Context) *block.Memfd { return m.memfd }

func TestReleaseUnpluggedMemoryAsksTheBackendThatOwnsTheMemfd(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	ranges := []block.Range{block.NewRange(2048*mib, 1024*mib), block.NewRange(3584*mib, 512*mib)}

	t.Run("the backend releases and its window follows the guest down", func(t *testing.T) {
		t.Parallel()
		mem := &releasingMemory{NoopMemory: uffd.NewNoopMemory(4096*mib, 4096), memfd: emptyMemfd(t, 4096*mib)}
		s := shrinkSandbox(&shrinkGuest{}, 1024, time.Second, reclaimReturns(idleGuestMemory, nil))
		s.Resources = &Resources{memory: mem}

		released, left, err := s.releaseUnpluggedMemory(t.Context(), 1024, 128, ranges)
		require.NoError(t, err)
		assert.Equal(t, 1536*mib, released)
		assert.Empty(t, left)
		assert.Equal(t, [][]block.Range{ranges}, mem.released)
		assert.Equal(t, []int64{memfdUnusedTailForKept(4096*mib, 1024, 1024, 128)}, mem.resized, "resized to the kept size after the release")
		assert.Equal(t, 4096*mib, mem.memfd.MappedBytes(), "the orchestrator's copy is not punched or resized")
	})

	t.Run("a release the backend cuts short leaves the window where it is", func(t *testing.T) {
		t.Parallel()
		refused := errors.New("punch refused")
		mem := &releasingMemory{NoopMemory: uffd.NewNoopMemory(4096*mib, 4096), memfd: emptyMemfd(t, 4096*mib), refuse: refused, short: 1024 * mib}
		s := shrinkSandbox(&shrinkGuest{}, 1024, time.Second, reclaimReturns(idleGuestMemory, nil))
		s.Resources = &Resources{memory: mem}

		released, left, err := s.releaseUnpluggedMemory(t.Context(), 1024, 128, ranges)
		require.ErrorIs(t, err, refused)
		assert.Equal(t, 1024*mib, released)
		assert.Equal(t, ranges[1:], left, "the second range was not reached")
		assert.Empty(t, mem.resized, "no resize after a failed release")
	})

	t.Run("a backend that only hands over its memfd has it punched by the sandbox", func(t *testing.T) {
		t.Parallel()
		mem := &peekingMemory{NoopMemory: uffd.NewNoopMemory(4096*mib, 4096), memfd: emptyMemfd(t, 4096*mib)}
		s := shrinkSandbox(&shrinkGuest{}, 1024, time.Second, reclaimReturns(idleGuestMemory, nil))
		s.Resources = &Resources{memory: mem}

		released, left, err := s.releaseUnpluggedMemory(t.Context(), 1024, 128, ranges)
		require.NoError(t, err)
		assert.Equal(t, 1536*mib, released)
		assert.Empty(t, left)
	})

	t.Run("without a process the plugged ranges cannot be read", func(t *testing.T) {
		t.Parallel()
		mem := &releasingMemory{NoopMemory: uffd.NewNoopMemory(4096*mib, 4096), memfd: emptyMemfd(t, 4096*mib)}
		s := shrinkSandbox(&shrinkGuest{}, 1024, time.Second, reclaimReturns(idleGuestMemory, nil))
		s.Resources = &Resources{memory: mem}

		released, left, err := s.releaseUnpluggedMemory(t.Context(), 1024, 128, nil)
		require.NoError(t, err)
		assert.Zero(t, released)
		assert.Empty(t, left)
		assert.Empty(t, mem.released)
	})
}

func TestColdBootMemoryResizeOpensTheWindowBeforeTheRequest(t *testing.T) {
	t.Parallel()

	t.Run("a resizer is told the size first", func(t *testing.T) {
		t.Parallel()
		hotplug := &fakeHotplug{}
		s, _ := resizeSandbox(hotplug, &memoryResize{requestedMB: 2048, coldBoot: true}, memoryHeader(3171225600, 3037007872, 2048<<20, false))
		mem := &orderedResizer{NoopMemory: uffd.NewNoopMemory(4096<<20, 4096), hotplug: hotplug}
		s.Resources = &Resources{memory: mem}

		outcome, settled := s.driveMemoryResize(t.Context(), s.memoryResize.Load(), StartTypeCreate, time.Now().Add(time.Second))
		assert.Equal(t, memoryResizeConfirmed, outcome)
		assert.True(t, settled)
		assert.Equal(t, []int64{2048}, hotplug.sent())
		assert.Equal(t, []int64{memoryHotplugUnusedBytes(3072, fc.MemoryHotplugSlotMiB, 2048)}, mem.resized)
		assert.Equal(t, []int{0}, mem.sentBefore, "the window opened before any request went out")
	})

	t.Run("a window the backend refuses settles without a request", func(t *testing.T) {
		t.Parallel()
		hotplug := &fakeHotplug{}
		s, _ := resizeSandbox(hotplug, &memoryResize{requestedMB: 2048, coldBoot: true}, "")
		mem := &orderedResizer{NoopMemory: uffd.NewNoopMemory(4096<<20, 4096), hotplug: hotplug, refuse: errors.New("window refused")}
		s.Resources = &Resources{memory: mem}

		outcome, settled := s.driveMemoryResize(t.Context(), s.memoryResize.Load(), StartTypeCreate, time.Now().Add(time.Second))
		assert.Equal(t, memoryResizeBackendError, outcome)
		assert.True(t, settled)
		assert.Empty(t, hotplug.sent())
	})

	t.Run("a backend without a window of its own is left alone", func(t *testing.T) {
		t.Parallel()
		hotplug := &fakeHotplug{}
		s, _ := resizeSandbox(hotplug, &memoryResize{requestedMB: 2048, coldBoot: true}, memoryHeader(3171225600, 3037007872, 2048<<20, false))
		s.Resources = &Resources{memory: uffd.NewNoopMemory(4096<<20, 4096)}

		outcome, settled := s.driveMemoryResize(t.Context(), s.memoryResize.Load(), StartTypeCreate, time.Now().Add(time.Second))
		assert.Equal(t, memoryResizeConfirmed, outcome)
		assert.True(t, settled)
		assert.Equal(t, []int64{2048}, hotplug.sent())
	})
}

// orderedResizer records, at each resize, how many hotplug requests had gone out by then.
type orderedResizer struct {
	*uffd.NoopMemory

	hotplug    *fakeHotplug
	resized    []int64
	sentBefore []int
	refuse     error
}

func (m *orderedResizer) ResizeMemfd(_ context.Context, unusedTail int64) error {
	m.resized = append(m.resized, unusedTail)
	m.sentBefore = append(m.sentBefore, len(m.hotplug.sent()))

	return m.refuse
}
