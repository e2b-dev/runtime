//go:build linux

package block

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

const foldBlock = 4096

func newFoldCache(t *testing.T, blocks int64) *Cache {
	t.Helper()
	c, err := NewCache(blocks*foldBlock, foldBlock, filepath.Join(t.TempDir(), "cow"), false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	return c
}

// One hold of the lock does not cover a run this long. Each punch is one hold.
func TestFoldLongZeroRun(t *testing.T) { //nolint:paralleltest // replaces punchOps
	const blocks = 3*maxZeroRun/foldBlock + 5
	older, fresh := newFoldCache(t, blocks), newFoldCache(t, blocks)
	_, err := older.WriteZeroesAt(0, blocks*foldBlock)
	require.NoError(t, err)
	written := bytes.Repeat([]byte{0x7e}, foldBlock)
	const at = maxZeroRun/foldBlock + 3
	_, err = fresh.WriteAt(written, at*foldBlock)
	require.NoError(t, err)

	prev := punchOps
	t.Cleanup(func() { punchOps = prev })
	var punched []int
	punchOps.remove = func(b []byte) error {
		punched = append(punched, len(b)/foldBlock)

		return prev.remove(b)
	}
	require.NoError(t, fresh.FillMissingFrom(older))
	const most = maxZeroRun / foldBlock
	// The second step is halved around the written block, its fourth.
	require.Equal(t, []int{most, 2, 1, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, most, 5}, punched)

	meta, err := fresh.DiffMetadata()
	require.NoError(t, err)
	require.Equal(t, []uint32{at}, meta.Dirty.ToArray())
	require.EqualValues(t, blocks-1, meta.Empty.GetCardinality())
	got := make([]byte, foldBlock)
	_, err = fresh.ReadAt(got, at*foldBlock)
	require.NoError(t, err)
	require.Equal(t, written, got)
}

// A block that is still being installed has no bytes, so the fold zeroes it.
func TestFoldZeroesAnInstallingBlock(t *testing.T) {
	t.Parallel()

	const step = maxZeroRun / foldBlock
	for name, tc := range map[string]struct{ start, end, at uint32 }{
		"inside a run":    {start: 2, end: 12, at: 5},
		"the only block":  {start: 5, end: 6, at: 5},
		"first of a step": {start: 0, end: 2 * step, at: step},
		"last of a step":  {start: 0, end: 2 * step, at: step - 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			older, fresh := newFoldCache(t, 2*step), newFoldCache(t, 2*step)
			_, err := older.WriteZeroesAt(int64(tc.start)*foldBlock, int64(tc.end-tc.start)*foldBlock)
			require.NoError(t, err)
			off := int64(tc.at) * foldBlock
			copy((*fresh.mmap)[off:], bytes.Repeat([]byte{0x55}, foldBlock))
			_, claimed := fresh.tracker.BeginInstall(tc.at)
			require.True(t, claimed)

			require.NoError(t, fresh.FillMissingFrom(older))
			got := make([]byte, foldBlock)
			_, err = fresh.ReadAt(got, off)
			require.NoError(t, err)
			require.Equal(t, make([]byte, foldBlock), got)
			meta, err := fresh.DiffMetadata()
			require.NoError(t, err)
			require.True(t, meta.Empty.Contains(tc.at))
			require.EqualValues(t, tc.end-tc.start, meta.Empty.GetCardinality())
			require.True(t, meta.Dirty.IsEmpty())
		})
	}
}

// The last block of a cache is shorter than the others if the size of its disk
// is not a multiple of the block size. The fold zeroes it up to the end of the
// cache, and keeps a newer write in it or before it. A write takes a whole block
// there too, and the cache cuts it off at its end.
func TestFoldShortLastBlock(t *testing.T) { //nolint:paralleltest // replaces punchOps
	prev := punchOps
	t.Cleanup(func() { punchOps = prev })
	stale, written := bytes.Repeat([]byte{0x55}, foldBlock), bytes.Repeat([]byte{0x7e}, foldBlock)
	const none = -1
	for _, punching := range []bool{true, false} { //nolint:paralleltest // see above
		if !punching {
			punchOps.remove = func([]byte) error { return unix.EOPNOTSUPP }
		}
		for _, size := range []int64{1, 100, foldBlock - 1, foldBlock, foldBlock + 1, 4*foldBlock - 1, 4 * foldBlock, 4*foldBlock + 1, 4*foldBlock + 100} {
			blocks := (size + foldBlock - 1) / foldBlock
			for _, newer := range slices.Compact([]int64{none, 0, blocks / 2, blocks - 1}) {
				t.Run(fmt.Sprintf("punching %t, %d bytes, newer block %d", punching, size, newer), func(t *testing.T) {
					var caches [2]*Cache
					for i := range caches {
						c, err := NewCache(size, foldBlock, filepath.Join(t.TempDir(), "cow"), false)
						require.NoError(t, err)
						t.Cleanup(func() { _ = c.Close() })
						caches[i] = c
					}
					older, fresh := caches[0], caches[1]
					_, err := older.WriteZeroesAt(0, size)
					require.NoError(t, err)
					want, empty, dirty := make([]byte, size), make([]uint32, 0, blocks), make([]uint32, 0, 1)
					for at := range blocks {
						block := (*fresh.mmap)[at*foldBlock : min((at+1)*foldBlock, size)]
						if at != newer {
							copy(block, stale) // what a refused punch would leave behind
							empty = append(empty, uint32(at))

							continue
						}
						n, err := fresh.WriteAt(written, at*foldBlock)
						require.NoError(t, err)
						require.Equal(t, len(block), n)
						copy(want[at*foldBlock:], written)
						dirty = append(dirty, uint32(at))
					}

					require.NoError(t, fresh.FillMissingFrom(older))
					require.True(t, bytes.Equal(want, *fresh.mmap), "the bytes after the fold")
					meta, err := fresh.DiffMetadata()
					require.NoError(t, err)
					require.Equal(t, empty, meta.Empty.ToArray())
					require.Equal(t, dirty, meta.Dirty.ToArray())
				})
			}
		}
	}
}

func TestFoldFragmentedZeroes(t *testing.T) {
	t.Parallel()

	const blocks = 1 << 30 / foldBlock
	older, fresh := newFoldCache(t, blocks), newFoldCache(t, blocks)
	for i := int64(0); i < blocks; i += 2 {
		_, err := older.WriteZeroesAt(i*foldBlock, foldBlock)
		require.NoError(t, err)
	}
	written := bytes.Repeat([]byte{0x7e}, foldBlock)
	stop, longest := make(chan struct{}), make(chan time.Duration)
	go func() {
		var most time.Duration
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				longest <- most

				return
			default:
				start := time.Now()
				_, err := fresh.WriteAt(written, i%blocks*foldBlock)
				assert.NoError(t, err)
				most = max(most, time.Since(start))
			}
		}
	}()

	start := time.Now()
	require.NoError(t, fresh.FillMissingFrom(older))
	took := time.Since(start)
	close(stop)
	t.Logf("folded %d runs in %s; the longest write took %s", blocks/2, took, <-longest)

	got := make([]byte, foldBlock)
	_, err := fresh.ReadAt(got, 0)
	require.NoError(t, err)
	require.Equal(t, written, got, "a write during the fold stays")
	require.True(t, fresh.isCached((blocks-2)*foldBlock, foldBlock))
}

// A cache filesystem that cannot free a range gets zeroes written, and the fold
// has the same result.
func TestFoldWithoutPunching(t *testing.T) { //nolint:paralleltest // replaces punchOps
	prev := punchOps
	t.Cleanup(func() { punchOps = prev })
	punchOps.remove = func([]byte) error { return unix.EOPNOTSUPP }

	const blocks = maxZeroRun/foldBlock + 9
	requireFoldOverStaleBlocks(t, newFoldCache(t, blocks), newFoldCache(t, blocks), blocks)
}

// The same on a filesystem that really has no hole punching. Nodes keep their
// caches on ext4 or XFS, which both have it.
func TestFoldOnAFilesystemWithoutPunching(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		t.Skip("mounts a filesystem, which requires root")
	}
	dir := t.TempDir()
	err := unix.Mount("ramfs", dir, "ramfs", 0, "")
	if errors.Is(err, unix.EPERM) {
		t.Skip("root may not mount a filesystem here, as in a container without CAP_SYS_ADMIN")
	}
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unix.Unmount(dir, 0)) })

	const blocks = maxZeroRun/foldBlock + 9
	var caches [2]*Cache
	for i := range caches {
		c, err := NewCache(blocks*foldBlock, foldBlock, filepath.Join(dir, strconv.Itoa(i)), false)
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		caches[i] = c
	}
	require.ErrorIs(t, punchOps.remove((*caches[1].mmap)[:foldBlock]), unix.EOPNOTSUPP, "what this test is about")
	requireFoldOverStaleBlocks(t, caches[0], caches[1], blocks)
}

func requireFoldOverStaleBlocks(t *testing.T, older, fresh *Cache, blocks int64) {
	t.Helper()
	stale := bytes.Repeat([]byte{0x55}, foldBlock)
	for _, at := range []int64{0, blocks - 1} {
		// What a refused punch would leave behind.
		copy((*fresh.mmap)[at*foldBlock:], stale)
	}
	_, err := older.WriteZeroesAt(0, blocks*foldBlock)
	require.NoError(t, err)
	written := bytes.Repeat([]byte{0x7e}, foldBlock)
	_, err = fresh.WriteAt(written, 5*foldBlock)
	require.NoError(t, err)
	require.NoError(t, fresh.FillMissingFrom(older))
	got := make([]byte, foldBlock)
	for at, want := range map[int64][]byte{0: make([]byte, foldBlock), 5: written, blocks - 1: make([]byte, foldBlock)} {
		copy(got, (*fresh.mmap)[at*foldBlock:])
		require.Equal(t, want, got, "block %d", at)
	}
	meta, err := fresh.DiffMetadata()
	require.NoError(t, err)
	require.EqualValues(t, blocks-1, meta.Empty.GetCardinality())
}
