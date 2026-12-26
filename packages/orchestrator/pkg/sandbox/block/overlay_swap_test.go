//go:build linux

package block

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// fill returns a blockSize-long slice of the given byte.
func fill(blockSize int64, b byte) []byte {
	buf := make([]byte, blockSize)
	for i := range buf {
		buf[i] = b
	}

	return buf
}

// TestOverlaySwapCache_ReadChain verifies that after swapping in a fresh cache,
// reads resolve through the three layers in order: writable cache (post-swap
// writes) → sealing cache (pre-swap writes) → base device (never written).
func TestOverlaySwapCache_ReadChain(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)
	numBlocks := int64(4)

	// Base device: block 3 carries a distinctive pattern; the rest is zero.
	baseData := make([]byte, blockSize*numBlocks)
	copy(baseData[3*blockSize:4*blockSize], fill(blockSize, 0xCC))
	base := &fakeOriginalDevice{data: baseData}

	c0, err := NewCache(blockSize*numBlocks, blockSize, t.TempDir()+"/c0", false)
	require.NoError(t, err)
	o := NewOverlay(base, c0)

	// Pre-swap write to block 0.
	_, err = o.WriteAt(fill(blockSize, 0xAA), 0)
	require.NoError(t, err)

	// Swap in a fresh cache; c0 becomes the sealing cache.
	c1, err := NewCache(blockSize*numBlocks, blockSize, t.TempDir()+"/c1", false)
	require.NoError(t, err)
	old, err := o.SwapCache(c1)
	require.NoError(t, err)
	require.Same(t, c0, old)

	// Post-swap write to block 1 lands in c1.
	_, err = o.WriteAt(fill(blockSize, 0xBB), blockSize)
	require.NoError(t, err)

	read := func(blockIdx int64) []byte {
		buf := make([]byte, blockSize)
		_, rerr := o.ReadAt(t.Context(), buf, blockIdx*blockSize)
		require.NoError(t, rerr)

		return buf
	}

	require.Equal(t, fill(blockSize, 0xAA), read(0), "block 0 must resolve via the sealing cache")
	require.Equal(t, fill(blockSize, 0xBB), read(1), "block 1 must resolve via the writable cache")
	require.Equal(t, fill(blockSize, 0xCC), read(3), "block 3 must resolve via the base device")

	require.NoError(t, o.Close())
	// Both caches are closed by Close.
	require.True(t, c0.isClosed())
	require.True(t, c1.isClosed())
}

// TestOverlaySwapCache_RefusesSecondSwap verifies only one cache may be sealing
// at a time: a second SwapCache before ReleaseSealing errors.
func TestOverlaySwapCache_RefusesSecondSwap(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)
	base := &fakeOriginalDevice{data: make([]byte, blockSize)}
	c0, err := NewCache(blockSize, blockSize, t.TempDir()+"/c0", false)
	require.NoError(t, err)
	o := NewOverlay(base, c0)

	c1, err := NewCache(blockSize, blockSize, t.TempDir()+"/c1", false)
	require.NoError(t, err)
	_, err = o.SwapCache(c1)
	require.NoError(t, err)

	c2, err := NewCache(blockSize, blockSize, t.TempDir()+"/c2", false)
	require.NoError(t, err)
	_, err = o.SwapCache(c2)
	require.Error(t, err, "a second swap while sealing is outstanding must be refused")
	require.NoError(t, c2.Close())

	require.NoError(t, o.Close())
}

// TestOverlaySwapCache_ReleaseAllowsNextSwap verifies ReleaseSealing detaches
// the sealing cache (for the caller to close) and frees the slot for the next
// swap.
func TestOverlaySwapCache_ReleaseAllowsNextSwap(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)
	base := &fakeOriginalDevice{data: make([]byte, blockSize)}
	c0, err := NewCache(blockSize, blockSize, t.TempDir()+"/c0", false)
	require.NoError(t, err)
	o := NewOverlay(base, c0)

	c1, err := NewCache(blockSize, blockSize, t.TempDir()+"/c1", false)
	require.NoError(t, err)
	old, err := o.SwapCache(c1)
	require.NoError(t, err)
	require.Same(t, c0, old)

	// Release + close the sealing cache; the slot is now free.
	released := o.ReleaseSealing()
	require.Same(t, c0, released)
	require.NoError(t, released.Close())
	require.Nil(t, o.ReleaseSealing(), "second release returns nil")

	// A subsequent swap now succeeds.
	c2, err := NewCache(blockSize, blockSize, t.TempDir()+"/c2", false)
	require.NoError(t, err)
	old2, err := o.SwapCache(c2)
	require.NoError(t, err)
	require.Same(t, c1, old2)

	require.NoError(t, o.Close())
}

// TestOverlaySwapCache_ErrsWhenEjected verifies a swap is refused once the cache
// has been ejected by the destroy path.
func TestOverlaySwapCache_ErrsWhenEjected(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)
	base := &fakeOriginalDevice{data: make([]byte, blockSize)}
	c0, err := NewCache(blockSize, blockSize, t.TempDir()+"/c0", false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c0.Close() })
	o := NewOverlay(base, c0)

	_, err = o.EjectCache()
	require.NoError(t, err)

	c1, err := NewCache(blockSize, blockSize, t.TempDir()+"/c1", false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c1.Close() })
	_, err = o.SwapCache(c1)
	require.Error(t, err)
}

// TestOverlayFoldSealing_MakesWritableComplete verifies fold-forward: after
// FoldSealing, the writable cache holds every block from the sealing cache it
// didn't already have (older blocks), while post-swap writes keep their newer
// values, and the sealing cache is detached. Reads then resolve entirely from
// the writable cache + base.
func TestOverlayFoldSealing_MakesWritableComplete(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)
	numBlocks := int64(5)
	base := &fakeOriginalDevice{data: make([]byte, blockSize*numBlocks)}

	c0, err := NewCache(blockSize*numBlocks, blockSize, t.TempDir()+"/c0", false)
	require.NoError(t, err)
	o := NewOverlay(base, c0)

	// Pre-swap: block 0 = 0xAA (dirty), block 1 zeroed (zero-state).
	_, err = o.WriteAt(fill(blockSize, 0xAA), 0)
	require.NoError(t, err)
	_, err = o.WriteZeroesAt(blockSize, blockSize)
	require.NoError(t, err)

	// Swap; c0 becomes sealing.
	c1, err := NewCache(blockSize*numBlocks, blockSize, t.TempDir()+"/c1", false)
	require.NoError(t, err)
	_, err = o.SwapCache(c1)
	require.NoError(t, err)

	// Post-swap: overwrite block 0 = 0xBB (newer), write block 2 = 0xCC.
	_, err = o.WriteAt(fill(blockSize, 0xBB), 0)
	require.NoError(t, err)
	_, err = o.WriteAt(fill(blockSize, 0xCC), 2*blockSize)
	require.NoError(t, err)

	// Fold the sealing cache down into the writable cache.
	detached, err := o.FoldSealing(t.Context())
	require.NoError(t, err)
	require.Same(t, c0, detached)
	require.NoError(t, detached.Close())
	require.Nil(t, o.ReleaseSealing(), "sealing slot is free after fold")

	read := func(blockIdx int64) []byte {
		buf := make([]byte, blockSize)
		_, rerr := o.ReadAt(t.Context(), buf, blockIdx*blockSize)
		require.NoError(t, rerr)

		return buf
	}

	// Block 0: post-swap 0xBB wins over the sealing cache's 0xAA.
	require.Equal(t, fill(blockSize, 0xBB), read(0))
	// Block 1: only in the sealing cache (zeroed) → folded in as zeroes.
	require.Equal(t, make([]byte, blockSize), read(1))
	// Block 2: post-swap write, resolves from the writable cache.
	require.Equal(t, fill(blockSize, 0xCC), read(2))
	// Block 3: never written → base device (zeroes).
	require.Equal(t, make([]byte, blockSize), read(3))

	require.NoError(t, o.Close())
}

// TestOverlaySwapCache_ClosedSealingFallsThrough verifies the read safety net:
// if the sealing cache is closed out from under an in-flight read (as a collapse
// would do after a header rebase), ReadAt falls through to the base device
// instead of erroring.
func TestOverlaySwapCache_ClosedSealingFallsThrough(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)

	// Base serves block 0 (post-collapse it would carry the sealed bytes).
	baseData := fill(blockSize, 0xCC)
	base := &fakeOriginalDevice{data: baseData}

	c0, err := NewCache(blockSize, blockSize, t.TempDir()+"/c0", false)
	require.NoError(t, err)
	o := NewOverlay(base, c0)

	// Write block 0 into c0, then swap so c0 becomes sealing.
	_, err = o.WriteAt(fill(blockSize, 0xAA), 0)
	require.NoError(t, err)
	c1, err := NewCache(blockSize, blockSize, t.TempDir()+"/c1", false)
	require.NoError(t, err)
	_, err = o.SwapCache(c1)
	require.NoError(t, err)

	// Close the sealing cache directly, leaving the slot pointer set (the race
	// window between ReleaseSealing's swap and the caller's Close).
	require.NoError(t, c0.Close())

	buf := make([]byte, blockSize)
	_, err = o.ReadAt(t.Context(), buf, 0)
	require.NoError(t, err, "a closed sealing cache must not fail the read")
	require.Equal(t, fill(blockSize, 0xCC), buf, "read falls through to the base device")

	// Detach the already-closed sealing cache so Close doesn't double-close it.
	o.ReleaseSealing()
	require.NoError(t, o.Close())
}

// TestOverlaySwapCache_ClosedSealingPrefersFoldedCache pins the fold-flavor
// contract of the closed-sealing fall-through: when a fold moved the sealing
// cache's blocks into the WRITABLE cache before closing it, a reader must
// resolve those blocks from the cache — never from the base device, whose
// copy is the stale pre-swap template content. (The mid-read interleaving —
// cache miss, then fold+close, then the sealing read observing
// CacheClosedError — is what ReadAt's re-read-the-cache retry exists for;
// it cannot be constructed statically, so this test pins the end state and
// the retry is exercised by the ordering argument in isCacheClosed's doc.)
func TestOverlaySwapCache_ClosedSealingPrefersFoldedCache(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)

	base := &fakeOriginalDevice{data: fill(blockSize, 0xCC)}

	c0, err := NewCache(blockSize, blockSize, t.TempDir()+"/c0", false)
	require.NoError(t, err)
	o := NewOverlay(base, c0)

	// Pre-swap dirty block, then swap: c0 becomes sealing.
	_, err = o.WriteAt(fill(blockSize, 0xAA), 0)
	require.NoError(t, err)
	c1, err := NewCache(blockSize, blockSize, t.TempDir()+"/c1", false)
	require.NoError(t, err)
	_, err = o.SwapCache(c1)
	require.NoError(t, err)

	// Fold (moves 0xAA into c1), then close the detached sealing cache.
	detached, err := o.FoldSealing(t.Context())
	require.NoError(t, err)
	require.NoError(t, detached.Close())

	buf := make([]byte, blockSize)
	_, err = o.ReadAt(t.Context(), buf, 0)
	require.NoError(t, err)
	require.Equal(t, fill(blockSize, 0xAA), buf,
		"pre-swap dirty block must resolve from the folded writable cache, not the base")

	require.NoError(t, o.Close())
}

// Filling base blocks into the writable cache copies the blocks the guest
// never touched and keeps every block it wrote or zeroed, also blocks it
// writes after the fill.
func TestOverlayFillMissingFromBase(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)
	numBlocks := int64(4)
	baseData := make([]byte, blockSize*numBlocks)
	for i := range numBlocks {
		copy(baseData[i*blockSize:(i+1)*blockSize], fill(blockSize, byte(0xA0+i)))
	}
	base := &fakeOriginalDevice{data: baseData}
	cache, err := NewCache(blockSize*numBlocks, blockSize, t.TempDir()+"/cache", false)
	require.NoError(t, err)
	o := NewOverlay(base, cache)

	_, err = o.WriteAt(fill(blockSize, 0x11), 1*blockSize)
	require.NoError(t, err)
	_, err = o.WriteZeroesAt(2*blockSize, blockSize)
	require.NoError(t, err)

	blocks := roaring.New()
	blocks.AddRange(0, 3) // blocks 0..2; block 3 is not asked for
	uncached, err := o.UncachedBlocks(blocks)
	require.NoError(t, err)
	require.Equal(t, uint64(1), uncached, "the written and zeroed blocks are the cache's already")
	filled, err := o.FillMissingFromBase(t.Context(), blocks)
	require.NoError(t, err)
	require.Equal(t, blockSize, filled, "only block 0 is copied from the base")
	uncached, err = o.UncachedBlocks(blocks)
	require.NoError(t, err)
	require.Zero(t, uncached)
	_, err = o.WriteAt(fill(blockSize, 0x22), 0)
	require.NoError(t, err)

	// What the cache holds on its own, as a snapshot exports it.
	read := func(blockIdx int64) ([]byte, error) {
		buf := make([]byte, blockSize)
		_, err := cache.ReadAt(buf, blockIdx*blockSize)

		return buf, err
	}
	got, err := read(0)
	require.NoError(t, err)
	require.Equal(t, fill(blockSize, 0x22), got, "a write after the fill wins")
	got, err = read(1)
	require.NoError(t, err)
	require.Equal(t, fill(blockSize, 0x11), got, "the guest's write wins over the base")
	got, err = read(2)
	require.NoError(t, err)
	require.Equal(t, make([]byte, blockSize), got, "the guest's zeroes win over the base")
	_, err = read(3)
	require.ErrorAs(t, err, &BytesNotAvailableError{}, "a block not asked for stays the base's")

	fresh, err := NewCache(blockSize*numBlocks, blockSize, t.TempDir()+"/fresh", false)
	require.NoError(t, err)
	_, err = o.SwapCache(fresh)
	require.NoError(t, err)
	_, err = o.FillMissingFromBase(t.Context(), blocks)
	require.Error(t, err, "a sealing cache would be shadowed by the filled blocks")
}

// deadlineDevice represents the node-local base reads reached by one NBD command.
type deadlineDevice struct {
	*fakeOriginalDevice

	pending   bool
	deadlines []time.Time
}

func (d *deadlineDevice) NodeLocalDiffPending() bool { return d.pending }
func (d *deadlineDevice) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	deadline, _ := ctx.Deadline()
	d.deadlines = append(d.deadlines, deadline)

	return d.fakeOriginalDevice.ReadAt(ctx, p, off)
}

func TestNodeLocalOverlayReadSharesDeadlineAcrossBlocks(t *testing.T) {
	t.Parallel()
	const size = 4 * header.PageSize
	data := fill(size, 0xA5)
	device := &deadlineDevice{fakeOriginalDevice: &fakeOriginalDevice{data: data}, pending: true}
	cache, err := NewCache(size, header.PageSize, t.TempDir()+"/cache", false)
	require.NoError(t, err)
	overlay := NewOverlay(device, cache)
	t.Cleanup(func() { require.NoError(t, overlay.Close()) })
	got := make([]byte, size)
	before := time.Now()
	_, err = overlay.ReadAt(t.Context(), got, 0)
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.Len(t, device.deadlines, 4)
	require.False(t, device.deadlines[0].Before(before.Add(NodeLocalReadTimeout)))
	for _, deadline := range device.deadlines {
		require.Equal(t, device.deadlines[0], deadline)
	}
	device.pending = false
	_, err = overlay.ReadAt(t.Context(), got, 0)
	require.NoError(t, err)
	require.True(t, device.deadlines[4].IsZero(), "ordinary reads after independence use the original context")
}

type faultingDevice struct {
	ReadonlyDevice

	err error
}

func (d faultingDevice) ReadAt(context.Context, []byte, int64) (int, error) { return 0, d.err }

// A fill that cannot write a cache page, as on a full disk, can succeed
// later and fails with a CacheBackingError. A fault reading the base cannot,
// and keeps its own error.
func TestOverlayFillMissingFromBaseFaults(t *testing.T) {
	t.Parallel()

	blockSize := int64(header.PageSize)
	blocks := roaring.New()
	blocks.Add(0)

	path := t.TempDir() + "/cache"
	cache, err := NewCache(blockSize, blockSize, path, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cache.Close() })
	require.NoError(t, os.Truncate(path, 0))
	_, err = NewOverlay(&fakeOriginalDevice{data: fill(blockSize, 0xA0)}, cache).FillMissingFromBase(t.Context(), blocks)
	_, backing := errors.AsType[*CacheBackingError](err)
	require.True(t, backing, "expected a CacheBackingError, got %v", err)

	cache, err = NewCache(blockSize, blockSize, t.TempDir()+"/cache", false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cache.Close() })
	base := faultingDevice{ReadonlyDevice: &fakeOriginalDevice{}, err: &MemoryFaultError{Addr: 1}}
	_, err = NewOverlay(base, cache).FillMissingFromBase(t.Context(), blocks)
	_, fault := errors.AsType[*MemoryFaultError](err)
	_, backing = errors.AsType[*CacheBackingError](err)
	require.True(t, fault)
	require.False(t, backing, "a fault outside the cache is not the cache's disk")
}
