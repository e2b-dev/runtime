//go:build linux

package block

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

func TestFrozenMemfdMatchesPackedExport(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		blockSize int64
	}{
		{"base page", header.PageSize},
		{"huge page", 2 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src, _ := newTestMemfd(t, 6*tc.blockSize)
			t.Cleanup(func() { _ = src.Close() })
			meta := header.NewDiffMetadata(tc.blockSize, roaring.BitmapOf(1, 3, 4), roaring.BitmapOf(2))
			packed, err := NewCacheFromMemfdKeepOpen(t.Context(), tc.blockSize, filepath.Join(t.TempDir(), "packed-memory"), src, meta.Dirty)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, packed.Close()) })

			frozen, err := src.OpenFrozenRanges(meta)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, frozen.Close()) })
			require.NoError(t, src.Close())
			want, err := packed.Slice(0, 3*tc.blockSize)
			require.NoError(t, err)
			checkFrozenReads(t, frozen, want, tc.blockSize)
		})
	}
}

func checkFrozenReads(t *testing.T, frozen *FrozenRanges, want []byte, blockSize int64) {
	t.Helper()

	size, err := frozen.Size()
	require.NoError(t, err)
	require.Equal(t, int64(len(want)), size)
	require.Equal(t, blockSize, frozen.BlockSize())

	got := make([]byte, len(want)+1)
	n, err := frozen.ReadAt(got, 0)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, len(want), n)
	require.Equal(t, want, got[:n])

	part, err := frozen.Slice(blockSize-2, 7)
	require.NoError(t, err)
	require.Equal(t, want[blockSize-2:blockSize+5], part)
	_, err = frozen.Slice(size-1, 2)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = frozen.ReadAt(got[:1], -1)
	require.ErrorIs(t, err, os.ErrInvalid)
	n, err = frozen.ReadAt(got[:1], size-1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, want[len(want)-1], got[0])
}

func TestFrozenMemfdRejectsOutOfBoundsAndPreservesEmpty(t *testing.T) {
	t.Parallel()

	const bs = header.PageSize
	src, _ := newTestMemfd(t, 2*bs)
	t.Cleanup(func() { _ = src.Close() })
	_, err := src.OpenFrozenRanges(header.NewDiffMetadata(bs, roaring.BitmapOf(2), nil))
	require.Error(t, err)

	frozen, err := src.OpenFrozenRanges(header.NewDiffMetadata(bs, nil, roaring.BitmapOf(1)))
	require.NoError(t, err)
	require.NoError(t, frozen.Close())
	size, err := frozen.Size()
	require.NoError(t, err)
	require.Zero(t, size)

	require.NoError(t, src.Close())
	_, err = src.OpenFrozenRanges(header.NewDiffMetadata(bs, roaring.BitmapOf(1), nil))
	require.ErrorIs(t, err, ErrMemfdClosed)
}

func TestFrozenOverlayMatchesPackedExport(t *testing.T) {
	t.Parallel()

	const bs = header.PageSize
	for _, tc := range []struct {
		name  string
		dirty bool
		zero  bool
	}{
		{name: "sparse with discard", dirty: true, zero: true},
		{name: "zero only", zero: true},
		{name: "empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			overlay, cache := newFrozenOverlay(t)
			if tc.dirty {
				_, err := overlay.WriteAt(fill(bs, 0xa5), 0)
				require.NoError(t, err)
				_, err = overlay.WriteAt(fill(bs, 0x3c), 3*bs)
				require.NoError(t, err)
			}
			if tc.zero {
				_, err := overlay.WriteZeroesAt(bs, bs)
				require.NoError(t, err)
			}
			frozen, meta, err := overlay.OpenFrozenDiff()
			require.NoError(t, err)
			if frozen != nil {
				t.Cleanup(func() { require.NoError(t, frozen.Close()) })
			}

			file, err := os.CreateTemp(t.TempDir(), "packed-disk")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, file.Close()) })
			packedMeta, err := overlay.ExportDiffInPlace(t.Context(), file)
			require.NoError(t, err)
			require.Equal(t, packedMeta.Dirty.ToArray(), meta.Dirty.ToArray())
			require.Equal(t, packedMeta.Empty.ToArray(), meta.Empty.ToArray())

			parent, err := header.NewHeader(header.NewTemplateMetadata(uuid.New(), bs, 4*bs), nil)
			require.NoError(t, err)
			buildID := uuid.New()
			wantHeader, err := packedMeta.ToDiffHeader(t.Context(), parent, buildID)
			require.NoError(t, err)
			gotHeader, err := meta.ToDiffHeader(t.Context(), parent, buildID)
			require.NoError(t, err)
			require.Equal(t, wantHeader.Mapping.Slice(), gotHeader.Mapping.Slice())

			files, err := os.ReadDir(filepath.Dir(cache.filePath))
			require.NoError(t, err)
			// The cache file and its presence bitmap, nothing else: direct
			// serving must not create a packed copy.
			var names []string
			for _, f := range files {
				if !strings.HasSuffix(f.Name(), PresenceFileSuffix) {
					names = append(names, f.Name())
				}
			}
			require.Len(t, names, 1, "direct serving must not create a packed copy")
			require.NoError(t, overlay.Close())

			if !tc.dirty {
				require.Nil(t, frozen)

				return
			}

			require.NotNil(t, frozen)
			want, err := os.ReadFile(file.Name())
			require.NoError(t, err)
			checkFrozenReads(t, frozen, want, bs)
		})
	}
}

// An overlay whose changes are not all in its writable cache is not served
// frozen: the checkpoint would lack the blocks of a sealing cache, or every
// block once the cache is ejected.
func TestFrozenOverlayNeedsTheCompleteWritableLayer(t *testing.T) {
	t.Parallel()

	const bs = header.PageSize
	for name, detach := range map[string]func(*testing.T, *Overlay){
		"a previous cache is sealing": func(t *testing.T, overlay *Overlay) {
			t.Helper()
			fresh, err := NewCache(4*bs, bs, filepath.Join(t.TempDir(), "fresh"), false)
			require.NoError(t, err)
			_, err = overlay.SwapCache(fresh)
			require.NoError(t, err)
		},
		"the cache is ejected": func(t *testing.T, overlay *Overlay) {
			t.Helper()
			ejected, err := overlay.EjectCache()
			require.NoError(t, err)
			t.Cleanup(func() { _ = ejected.Close() })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			overlay, _ := newFrozenOverlay(t)
			_, err := overlay.WriteAt(fill(bs, 0xa5), 0)
			require.NoError(t, err)
			require.True(t, overlay.CanOpenFrozenDiff())

			detach(t, overlay)
			require.False(t, overlay.CanOpenFrozenDiff())
			frozen, _, err := overlay.OpenFrozenDiff()
			require.Error(t, err)
			require.Nil(t, frozen)
		})
	}
}

func TestFrozenOverlayOpenFailureAndPrematureEOF(t *testing.T) {
	t.Parallel()

	overlay, cache := newFrozenOverlay(t)
	_, err := overlay.WriteAt(fill(header.PageSize, 0xa5), 0)
	require.NoError(t, err)
	frozen, _, err := overlay.OpenFrozenDiff()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, frozen.Close()) })
	require.NoError(t, os.Truncate(cache.filePath, 1))
	n, err := frozen.ReadAt(make([]byte, header.PageSize), 0)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, n)

	require.NoError(t, os.Remove(cache.filePath))
	source, _, err := overlay.OpenFrozenDiff()
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Nil(t, source)
}

func newFrozenOverlay(t *testing.T) (*Overlay, *Cache) {
	t.Helper()

	const bs = header.PageSize
	cache, err := NewCache(4*bs, bs, filepath.Join(t.TempDir(), "overlay"), false)
	require.NoError(t, err)
	overlay := NewOverlay(&fakeOriginalDevice{data: fill(4*bs, 0x11)}, cache)
	t.Cleanup(func() { _ = overlay.Close() })

	return overlay, cache
}
