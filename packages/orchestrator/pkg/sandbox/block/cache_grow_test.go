//go:build linux

package block

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const growBlock = 4096

func newGrowCache(t *testing.T, blocks int64) *Cache {
	t.Helper()
	c, err := NewCache(blocks*growBlock, growBlock, filepath.Join(t.TempDir(), "cow"), false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	return c
}

func TestCacheGrowKeepsDataAndZeroesTheTail(t *testing.T) {
	t.Parallel()
	c := newGrowCache(t, 4)
	one := bytes.Repeat([]byte{1}, 4096)
	_, err := c.WriteAt(one, 3*4096)
	require.NoError(t, err)

	require.NoError(t, c.Grow(t.Context(), 8*4096))
	size, err := c.Size()
	require.NoError(t, err)
	require.EqualValues(t, 8*4096, size)

	got := make([]byte, 4096)
	_, err = c.ReadAt(got, 3*4096)
	require.NoError(t, err)
	require.Equal(t, one, got)
	_, err = c.ReadAt(got, 0)
	require.ErrorAs(t, err, &BytesNotAvailableError{}, "an unwritten block of the original range still falls through")
	for b := int64(4); b < 8; b++ {
		_, err = c.ReadAt(got, b*4096)
		require.NoError(t, err)
		require.Equal(t, make([]byte, 4096), got)
	}

	// A retry of the same grow must not clear what was written since.
	_, err = c.WriteAt(one, 7*4096)
	require.NoError(t, err)
	require.NoError(t, c.Grow(t.Context(), 8*4096))
	_, err = c.ReadAt(got, 7*4096)
	require.NoError(t, err)
	require.Equal(t, one, got)

	meta, err := c.DiffMetadata()
	require.NoError(t, err)
	require.Equal(t, []uint32{3, 7}, meta.Dirty.ToArray())
	require.Equal(t, []uint32{4, 5, 6}, meta.Empty.ToArray())
}

func TestCacheUndoGrowLeavesNoTrace(t *testing.T) {
	t.Parallel()
	c := newGrowCache(t, 4)
	require.NoError(t, c.Grow(t.Context(), 8*4096))
	require.NoError(t, c.UndoGrow(4*4096))
	size, err := c.Size()
	require.NoError(t, err)
	require.EqualValues(t, 4*4096, size)
	meta, err := c.DiffMetadata()
	require.NoError(t, err)
	require.True(t, meta.Empty.IsEmpty(), "a header at the old size must not map the undone tail")

	// Bytes left in the file past the size never surface in a later grow.
	f, err := os.OpenFile(c.filePath, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt(bytes.Repeat([]byte{0xEE}, 4096), 5*4096)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, c.Grow(t.Context(), 6*4096))
	got := make([]byte, 4096)
	_, err = c.ReadAt(got, 5*4096)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 4096), got)

	_, err = c.WriteAt(bytes.Repeat([]byte{1}, 4096), 5*4096)
	require.NoError(t, err)
	require.Error(t, c.UndoGrow(4*4096), "a written tail is not undone")
}

func TestCacheGrowRefusals(t *testing.T) {
	t.Parallel()
	c := newGrowCache(t, 4)
	require.Error(t, c.Grow(t.Context(), 4*4096+1))
	require.Error(t, c.Grow(t.Context(), 0))
	require.NoError(t, c.Grow(t.Context(), 2*4096), "smaller than the cache: nothing to do")

	lease := c.TryBorrow()
	require.ErrorIs(t, c.Grow(t.Context(), 8*4096), ErrCacheLeased)
	lease.Release()
	require.NoError(t, c.Grow(t.Context(), 8*4096))

	require.NoError(t, c.Close())
	var closed *CacheClosedError
	require.ErrorAs(t, c.Grow(t.Context(), 16*4096), &closed)
}

func TestCacheGrowUnderConcurrentIO(t *testing.T) {
	t.Parallel()
	c := newGrowCache(t, 64)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range int64(4) {
		wg.Go(func() {
			b, got := bytes.Repeat([]byte{byte(w + 1)}, 4096), make([]byte, 4096)
			for i := int64(0); ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				off := (w*16 + i%16) * 4096
				_, writeErr := c.WriteAt(b, off)
				_, readErr := c.ReadAt(got, off)
				assert.True(t, writeErr == nil && readErr == nil && bytes.Equal(b, got), "block at %d: %v, %v", off, writeErr, readErr)
				_ = c.isCached(off, 4096)
				_, _ = c.Size()
			}
		})
	}
	for n := int64(65); n < 512; n += 7 {
		require.NoError(t, c.Grow(t.Context(), n*4096))
	}
	close(stop)
	wg.Wait()
}

// TestFoldAfterLargeGrow keeps the fold after an in-place checkpoint from
// visiting a grown tail block by block.
func TestFoldAfterLargeGrow(t *testing.T) {
	t.Parallel()

	const size, grown = 64 * growBlock, 8 << 30
	older := newGrowCache(t, size/growBlock)
	require.NoError(t, older.Grow(t.Context(), grown))
	fresh := newGrowCache(t, grown/growBlock)
	written := bytes.Repeat([]byte{0x7e}, growBlock)
	_, err := fresh.WriteAt(written, grown-growBlock)
	require.NoError(t, err)

	start := time.Now()
	require.NoError(t, fresh.FillMissingFrom(older))
	t.Logf("folded a tail of %d MiB in %s", (grown-size)>>20, time.Since(start))

	got := make([]byte, growBlock)
	_, err = fresh.ReadAt(got, grown-growBlock)
	require.NoError(t, err)
	require.Equal(t, written, got, "a write after the swap stays")
	_, err = fresh.ReadAt(got, size)
	require.NoError(t, err)
	require.Equal(t, make([]byte, growBlock), got)
}

// The disk may grow between a checkpoint's swap and the fold of the cache it
// sealed: the writable cache is then the longer one.
func TestGrowDuringABackgroundFold(t *testing.T) {
	t.Parallel()
	block := func(b byte) []byte { return bytes.Repeat([]byte{b}, growBlock) }
	cache := newGrowCache(t, 4)
	overlay := NewOverlay(&fakeOriginalDevice{data: make([]byte, 4*growBlock)}, cache)
	for i := range int64(4) {
		_, err := overlay.WriteAt(block(1), i*growBlock)
		require.NoError(t, err)
	}
	sealed, err := overlay.SwapCache(newGrowCache(t, 4))
	require.NoError(t, err)
	require.Same(t, cache, sealed)

	require.NoError(t, overlay.Grow(t.Context(), 8*growBlock))
	for _, i := range []int64{0, 6} {
		_, err = overlay.WriteAt(block(2), i*growBlock)
		require.NoError(t, err)
	}
	check := func() {
		got := make([]byte, growBlock)
		for i, want := range []byte{2, 1, 1, 1, 0, 0, 2, 0} {
			_, err := overlay.ReadAt(t.Context(), got, int64(i)*growBlock)
			require.NoError(t, err)
			require.Equal(t, block(want), got, "block %d", i)
		}
	}
	check()
	folded, err := overlay.FoldSealing(t.Context())
	require.NoError(t, err)
	require.Same(t, sealed, folded)
	require.NoError(t, folded.Close())
	check()
	size, err := overlay.Size(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 8*growBlock, size)
	meta, err := overlay.cache.Load().DiffMetadata()
	require.NoError(t, err)
	require.Equal(t, []uint32{0, 1, 2, 3, 6}, meta.Dirty.ToArray())
	require.Equal(t, []uint32{4, 5, 7}, meta.Empty.ToArray())
}

// Nothing changes the file for a grow whose caller is gone, whichever call the
// caller went away in, and the grow stops at the first call that fails.
func TestCacheGrowStopsBetweenTruncates(t *testing.T) { //nolint:paralleltest // replaces truncateCacheFile
	prev := truncateCacheFile
	t.Cleanup(func() { truncateCacheFile = prev })
	failure := errors.New("no space")
	for name, want := range map[string]error{"cancelled": context.Canceled, "failed": failure} { //nolint:paralleltest // replaces truncateCacheFile
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			c := newGrowCache(t, 4)
			var sizes []int64
			truncateCacheFile = func(f *os.File, size int64) error {
				sizes = append(sizes, size)
				if want == failure { //nolint:errorlint // the very value
					return failure
				}
				cancel()

				return prev(f, size)
			}
			require.ErrorIs(t, c.Grow(ctx, 8*growBlock), want)
			require.Equal(t, []int64{4 * growBlock}, sizes)
			require.ErrorIs(t, c.Grow(ctx, 8*growBlock), want)
			cancel()
			size, err := c.Size()
			require.NoError(t, err)
			require.EqualValues(t, 4*growBlock, size)

			sizes, truncateCacheFile = nil, prev
			require.NoError(t, c.Grow(t.Context(), 8*growBlock), "a retry works")
		})
	}
}

// The reader of a cache may be stuck in a copy from its mapping. Closing the
// cache waits for it, so whoever stopped waiting for the read left it no
// unmapped memory.
func TestCacheCloseWaitsForAReader(t *testing.T) {
	t.Parallel()
	c, err := NewCache(growBlock, growBlock, filepath.Join(t.TempDir(), "cow"), false)
	require.NoError(t, err)
	c.mu.RLock() // what ReadAt holds while it copies
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case <-closed:
		require.Fail(t, "the mapping went away under a reader")
	case <-time.After(50 * time.Millisecond):
	}
	require.False(t, c.isClosed())
	c.mu.RUnlock()
	require.NoError(t, <-closed)
}
