//go:build linux

package build

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Reverse offsets expose any use of a guest offset as a build offset.
func buildPage(pages, i int) int { return pages - 1 - i }

func newPagesFile(tb testing.TB, pageBuilds []uuid.UUID) (*File, *DiffStore) {
	tb.Helper()

	mappings := make([]header.BuildMap, len(pageBuilds))
	for i, id := range pageBuilds {
		mappings[i] = header.BuildMap{
			Offset:             uint64(i) * header.PageSize,
			Length:             header.PageSize,
			BuildId:            id,
			BuildStorageOffset: uint64(buildPage(len(pageBuilds), i)) * header.PageSize,
		}
	}
	meta := header.NewTemplateMetadata(uuid.New(), header.PageSize, uint64(len(pageBuilds))*header.PageSize)
	meta.Version = header.MetadataVersionV4
	h, err := header.NewHeader(meta, mappings)
	require.NoError(tb, err)

	store, err := NewDiffStore(cfg.Config{}, &featureflags.Client{}, tb.TempDir(), time.Hour, time.Minute)
	require.NoError(tb, err)
	tb.Cleanup(store.Close)
	m, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(tb, err)

	return NewFile(h, store, Memfile, nil, m), store
}

func addCacheDiff(tb testing.TB, store *DiffStore, id uuid.UUID, pages int) []byte {
	tb.Helper()

	data := make([]byte, pages*header.PageSize)
	_, err := rand.Read(data)
	require.NoError(tb, err)
	cache, err := block.NewCache(int64(len(data)), header.PageSize, filepath.Join(tb.TempDir(), "diff"), true)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = cache.Close() })
	_, err = cache.WriteAt(data, 0)
	require.NoError(tb, err)
	diff, err := NewLocalDiffFromCache(GetDiffStoreKey(id.String(), Memfile), cache)
	require.NoError(tb, err)
	store.Add(diff)

	return data
}

// zeroDevice is an all-zero dedup parent: every random page differs from it.
type zeroDevice struct{ size int64 }

func (z zeroDevice) ReadAt(_ context.Context, p []byte, _ int64) (int, error) {
	clear(p)

	return len(p), nil
}

func (z zeroDevice) Slice(_ context.Context, _, length int64) ([]byte, error) {
	return make([]byte, length), nil
}
func (z zeroDevice) Size(context.Context) (int64, error) { return z.size, nil }
func (z zeroDevice) Close() error                        { return nil }
func (z zeroDevice) BlockSize() int64                    { return header.PageSize }
func (z zeroDevice) Header() *header.Header              { return nil }
func (z zeroDevice) SwapHeader(*header.Header)           {}

// addDrainedDedupDiff adds a pause's dedup cache with inflight serving on,
// after its drain finished and before the next pause compares against it.
func addDrainedDedupDiff(tb testing.TB, store *DiffStore, id uuid.UUID, pages int) []byte {
	tb.Helper()

	size := int64(pages) * header.PageSize
	fd, err := unix.MemfdCreate("dedup-parent", 0)
	require.NoError(tb, err)
	require.NoError(tb, unix.Ftruncate(fd, size))
	data := make([]byte, size)
	_, err = rand.Read(data)
	require.NoError(tb, err)
	_, err = unix.Pwrite(fd, data, 0)
	require.NoError(tb, err)
	memfd, err := block.NewFromFd(fd)
	require.NoError(tb, err)
	dirty := roaring.New()
	dirty.AddRange(0, uint64(pages))
	cache, err := block.NewCacheFromMemfdDeduped(
		tb.Context(), zeroDevice{size: size}, header.PageSize, filepath.Join(tb.TempDir(), "dedup"), memfd, dirty,
		false, false, block.DedupBudget{}, nil, utils.NewSetOnce[*header.DiffMetadata](), true, false,
	)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = cache.Close() })
	waitCtx, cancel := context.WithTimeout(tb.Context(), 15*time.Second)
	defer cancel()
	_, err = cache.Wait(waitCtx)
	require.NoError(tb, err)
	diff, err := NewLocalDiffFromCache(GetDiffStoreKey(id.String(), Memfile), cache)
	require.NoError(tb, err)
	store.Add(diff)

	return data
}

func readPages(t *testing.T, store *DiffStore, slice func(context.Context, int64, int64) ([]byte, error), pages []int) ([]byte, uint64) {
	t.Helper()

	asksBefore := store.cache.Metrics().Hits
	var read []byte
	for _, page := range pages {
		p, err := slice(t.Context(), int64(page)*header.PageSize, header.PageSize)
		require.NoError(t, err)
		read = append(read, p...)
	}

	return read, store.cache.Metrics().Hits - asksBefore
}

func TestSliceSessionAsksStoreOncePerBuild(t *testing.T) {
	t.Parallel()

	const blockPages = 512
	first, second := uuid.New(), uuid.New()
	pageBuilds := make([]uuid.UUID, blockPages)
	pages := make([]int, blockPages)
	buildPages := 0
	for i := range pageBuilds {
		pageBuilds[i] = []uuid.UUID{first, second, uuid.Nil}[i%3]
		pages[i] = i
		if pageBuilds[i] != uuid.Nil {
			buildPages++
		}
	}
	file, store := newPagesFile(t, pageBuilds)
	firstData := addCacheDiff(t, store, first, blockPages)
	secondData := addCacheDiff(t, store, second, blockPages)

	want, perPageAsks := readPages(t, store, file.Slice, pages)
	asksBefore := store.cache.Metrics().Hits
	var stats block.SliceSessionStats
	session := file.BeginSliceSession(&stats)
	t.Cleanup(session.Release)
	got, sessionAsks := readPages(t, store, session.Slice, pages)
	session.Release()

	page := func(data []byte, i int) []byte { return data[i*header.PageSize : (i+1)*header.PageSize] }
	require.True(t, bytes.Equal(page(want, 0), page(firstData, buildPage(blockPages, 0))), "page 0 is the first build's")
	require.True(t, bytes.Equal(page(want, 1), page(secondData, buildPage(blockPages, 1))), "page 1 is the second build's")
	require.True(t, bytes.Equal(page(want, 2), make([]byte, header.PageSize)), "page 2 is a hole")
	assert.True(t, bytes.Equal(want, got), "the session reads what File.Slice reads")
	assert.EqualValues(t, buildPages, perPageAsks, "File.Slice asks the store for every page in a build")
	assert.EqualValues(t, 2, sessionAsks, "the session asks once per build")

	session = file.BeginSliceSession(&stats)
	t.Cleanup(session.Release)
	_, nextSessionAsks := readPages(t, store, session.Slice, pages)
	assert.EqualValues(t, 2, nextSessionAsks, "sessions do not share handles")
	assert.EqualValues(t, store.cache.Metrics().Hits-asksBefore, stats.StoreLookups)
	assert.EqualValues(t, 2*perPageAsks-sessionAsks-nextSessionAsks, stats.ReusedReads)
	assert.Zero(t, stats.ReadRetries)
	assert.Zero(t, stats.UnleasedCopies)

	acrossBuilds, err := session.Slice(t.Context(), 0, 2*header.PageSize)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(want[:2*header.PageSize], acrossBuilds), "a read across two builds goes to File.Slice")
	assert.Zero(t, stats.ReadRetries, "direct per-page reads are not retries")
	assert.EqualValues(t, store.cache.Metrics().Hits-asksBefore, stats.StoreLookups)
	asksBefore = store.cache.Metrics().Hits
	empty, err := session.Slice(t.Context(), 0, 0)
	require.NoError(t, err)
	assert.Empty(t, empty)
	assert.Equal(t, asksBefore, store.cache.Metrics().Hits, "an empty read goes to File.Slice and asks for no build")
}

// The memfile dedup compares each page against the previous pause's diff,
// which is still a dedup cache with inflight serving on. A leased page is a
// view of its mapping, not a copy.
//
//nolint:paralleltest // AllocsPerRun panics in a parallel test
func TestSliceSessionDrainedDedupParentAllocatesNothing(t *testing.T) {
	const pages = 64
	parent := uuid.New()
	pageBuilds := make([]uuid.UUID, pages)
	for i := range pageBuilds {
		pageBuilds[i] = parent
	}
	file, store := newPagesFile(t, pageBuilds)
	data := addDrainedDedupDiff(t, store, parent, pages)

	var stats block.SliceSessionStats
	session := file.BeginSliceSession(&stats)
	t.Cleanup(session.Release)
	got, err := session.Slice(t.Context(), 5*header.PageSize, header.PageSize)
	require.NoError(t, err)
	want := data[buildPage(pages, 5)*header.PageSize : (buildPage(pages, 5)+1)*header.PageSize]
	require.True(t, bytes.Equal(want, got), "the session reads the parent's page")

	allocs := testing.AllocsPerRun(10, func() {
		for page := range int64(pages) {
			_, _ = session.Slice(t.Context(), page*header.PageSize, header.PageSize)
		}
	})
	assert.Zero(t, allocs, "a session read of a drained dedup parent allocates")
	assert.Zero(t, stats.UnleasedCopies, "the drained parent is leased")
}

func TestSliceSessionUnleasedPagesKeepOtherBuilds(t *testing.T) {
	t.Parallel()

	a, b := uuid.New(), uuid.New()
	file, store := newPagesFile(t, []uuid.UUID{a, b, b, a})
	addCacheDiff(t, store, a, 4)

	// A source mid-drain can serve bytes but has no mapping to lease yet.
	cache, err := block.NewCache(4*header.PageSize, header.PageSize, filepath.Join(t.TempDir(), "diff"), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cache.Close() })
	_, err = cache.WriteAt(bytes.Repeat([]byte{17}, header.PageSize), header.PageSize)
	require.NoError(t, err)
	diff, err := NewLocalDiffFromCache(GetDiffStoreKey(b.String(), Memfile), struct{ block.DiffSource }{cache})
	require.NoError(t, err)
	store.Add(diff)

	pages := []int{0, 1, 2, 3}
	want, _ := readPages(t, store, file.Slice, pages)
	var stats block.SliceSessionStats
	session := file.BeginSliceSession(&stats)
	t.Cleanup(session.Release)
	got, asks := readPages(t, store, session.Slice, pages)
	assert.True(t, bytes.Equal(want, got))
	assert.EqualValues(t, 3, asks, "one lookup for A and one for each B page")
	assert.Equal(t, block.SliceSessionStats{StoreLookups: 3, ReusedReads: 1, UnleasedCopies: 2}, stats)
}

func TestSliceSessionReadsMoreBuildsThanItKeeps(t *testing.T) {
	t.Parallel()

	pageBuilds := make([]uuid.UUID, buildCacheSize+1)
	for i := range pageBuilds {
		pageBuilds[i] = uuid.New()
	}
	file, store := newPagesFile(t, pageBuilds)
	var want []byte
	pages := make([]int, len(pageBuilds))
	for i, id := range pageBuilds {
		data := addCacheDiff(t, store, id, len(pageBuilds))
		p := buildPage(len(pageBuilds), i)
		want = append(want, data[p*header.PageSize:(p+1)*header.PageSize]...)
		pages[i] = i
	}
	session := beginSliceSession(t, file)

	got, asks := readPages(t, store, session.Slice, pages)
	assert.True(t, bytes.Equal(want, got))
	assert.EqualValues(t, len(pageBuilds), asks)

	// Crossing the cap must allow the first build to close before the block ends.
	key := GetDiffStoreKey(pageBuilds[0].String(), Memfile)
	first, ok := store.Lookup(key)
	require.True(t, ok)
	path, err := first.CachePath(t.Context())
	require.NoError(t, err)
	store.cache.Delete(key)
	waitRemoved(t, path)
}

func beginSliceSession(t *testing.T, f *File) block.SliceSession {
	t.Helper()
	s := f.BeginSliceSession(nil)
	t.Cleanup(s.Release)

	return s
}

func TestSliceSessionPageSurvivesEviction(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	f, store := newPagesFile(t, []uuid.UUID{id, id})
	key := GetDiffStoreKey(id.String(), Memfile)
	for range 8 {
		data := addCacheDiff(t, store, id, 2)
		d, ok := store.Lookup(key)
		require.True(t, ok)
		path, err := d.CachePath(t.Context())
		require.NoError(t, err)
		a, b := beginSliceSession(t, f), beginSliceSession(t, f)
		_, err = a.Slice(t.Context(), 0, header.PageSize)
		require.NoError(t, err)
		view, err := b.Slice(t.Context(), 0, header.PageSize)
		require.NoError(t, err)

		// Eviction starts Close asynchronously. Race it with reads on A
		// while B keeps the same page for a later comparison.
		store.cache.Delete(key)
		for i := range 512 {
			off := (i % 2) * header.PageSize
			page, err := a.Slice(t.Context(), int64(off), header.PageSize)
			require.NoError(t, err)
			start := header.PageSize - off
			require.True(t, bytes.Equal(page, data[start:start+header.PageSize]))
		}
		waitForClosing(t, d)
		a.Release()
		_, err = d.Size(t.Context())
		require.NoError(t, err)
		require.True(t, bytes.Equal(view, data[header.PageSize:]))
		b.Release()
		waitRemoved(t, path)
	}
}

func waitForClosing(t *testing.T, d Diff) {
	t.Helper()
	require.Eventually(t, func() bool {
		l := borrowDiff(d)
		if l == (block.MappingLease{}) {
			return true
		}
		l.Release()

		return false
	}, 5*time.Second, time.Millisecond)
}

func waitRemoved(t *testing.T, path string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := os.Stat(path)

		return errors.Is(err, os.ErrNotExist)
	}, 5*time.Second, time.Millisecond)
}

func TestSliceSessionKeepsNodeLocalReadDeadline(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	file, _ := newPagesFile(t, []uuid.UUID{id})
	diff := &deadlineDiff{}
	file.nodeLocal, file.nodeLocalBuild = diff, id
	file.nodeLocalPending.Store(true)

	var stats block.SliceSessionStats
	session := file.BeginSliceSession(&stats)
	t.Cleanup(session.Release)
	before := time.Now()
	_, err := session.Slice(t.Context(), 0, header.PageSize)
	require.NoError(t, err)
	assert.Zero(t, stats, "a node-local read bypasses reuse without retrying")
	require.Len(t, diff.deadlines, 1)
	require.WithinDuration(t, before.Add(block.NodeLocalReadTimeout), diff.deadlines[0], time.Second)
}

func TestSliceSessionFailsAsFileSlice(t *testing.T) {
	t.Parallel()

	file, _ := newPagesFile(t, []uuid.UUID{uuid.New()})
	file.fileType = "no-such-diff-type"

	_, fileErr := file.Slice(t.Context(), 0, header.PageSize)
	require.ErrorAs(t, fileErr, &UnknownDiffTypeError{})
	_, sessionErr := beginSliceSession(t, file).Slice(t.Context(), 0, header.PageSize)
	require.EqualError(t, sessionErr, fileErr.Error())
}

func TestSliceSessionFailedReuseCountsFallbackLookups(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	file, store := newPagesFile(t, []uuid.UUID{id, id})
	// The reverse mapping puts guest page 0 past the end of this short diff.
	addCacheDiff(t, store, id, 1)
	var stats block.SliceSessionStats
	session := file.BeginSliceSession(&stats)
	t.Cleanup(session.Release)
	before := store.cache.Metrics().Hits
	_, err := session.Slice(t.Context(), header.PageSize, header.PageSize)
	require.NoError(t, err)
	_, err = session.Slice(t.Context(), 0, header.PageSize)
	require.Error(t, err)
	assert.Zero(t, stats.ReusedReads)
	assert.EqualValues(t, 1, stats.ReadRetries)
	assert.Zero(t, stats.UnleasedCopies)
	assert.EqualValues(t, store.cache.Metrics().Hits-before, stats.StoreLookups)
}

func BenchmarkDedupParentRead(b *testing.B) {
	const blockPages = 512
	id := uuid.New()
	pageBuilds := make([]uuid.UUID, blockPages)
	for i := range pageBuilds {
		pageBuilds[i] = id
	}
	file, store := newPagesFile(b, pageBuilds)
	addCacheDiff(b, store, id, blockPages)

	for _, reuse := range []bool{false, true} {
		b.Run(map[bool]string{false: "per-page", true: "slice-session"}[reuse], func(b *testing.B) {
			b.SetParallelism(8)
			b.RunParallel(func(pb *testing.PB) {
				var stats block.SliceSessionStats
				for pb.Next() {
					slice := file.Slice
					var session block.SliceSession
					if reuse {
						session = file.BeginSliceSession(&stats)
						slice = session.Slice
					}
					for i := range int64(blockPages) {
						if _, err := slice(b.Context(), i*header.PageSize, header.PageSize); err != nil {
							assert.NoError(b, err)

							break
						}
					}
					if session != nil {
						session.Release()
					}
				}
			})
		})
	}
}

func TestSliceSessionColdReadSurvivesEviction(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	f, store := newPagesFile(t, []uuid.UUID{id})
	data := bytes.Repeat([]byte{27}, header.PageSize)
	entered, proceed := make(chan struct{}), make(chan struct{})
	up := storage.NewMockSeekable(t)
	up.EXPECT().OpenRangeReader(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _, _ int64, _ *storage.FrameTable) (storage.RangeReader, storage.Source, error) {
		close(entered)
		select {
		case <-proceed:
		case <-ctx.Done():
			return nil, storage.UnknownSource, ctx.Err()
		}

		return storage.NewRangeReader(io.NopCloser(bytes.NewReader(data))), storage.SourceFS, nil
	}).Once()
	d, err := newStorageDiff(t.TempDir(), id.String(), Memfile, storage.MemfileObjectType, header.PageSize, f.metrics, nil, up, int64(len(data)), storage.UncompressedFullFrameTable, "", store.flags)
	require.NoError(t, err)
	store.Add(d)
	session := beginSliceSession(t, f)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var view []byte
	read := make(chan error, 1)
	go func() {
		var readErr error
		view, readErr = session.Slice(ctx, 0, header.PageSize)
		read <- readErr
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		require.NoError(t, ctx.Err(), "waiting for the cold fetch to start")
	}
	store.cache.Delete(d.CacheKey())
	waitForClosing(t, d)
	close(proceed)
	require.NoError(t, <-read)
	require.True(t, bytes.Equal(view, data))
	session.Release()
	waitRemoved(t, d.cachePath)
}
