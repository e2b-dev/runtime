//go:build linux

package prefetch

import (
	"bytes"
	"context"
	"crypto/rand"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	fetchTestBlockSize = int64(64 << 10)
	fetchTestBlocks    = 128
	fetchTestSize      = fetchTestBlockSize * fetchTestBlocks
)

func BenchmarkBufferManagerReuse(b *testing.B) {
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
	otel.SetMeterProvider(provider)
	b.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(b.Context())) })
	buffers := newBufferManager(b.Context(), logger.NewNopLogger(), 1, fetchTestBlockSize, false)
	defer buffers.close(b.Context())
	buffer, err := buffers.take(b.Context())
	require.NoError(b, err)
	buffer.release(b.Context())
	b.ReportAllocs()
	for b.Loop() {
		buffer, err := buffers.take(b.Context())
		if err != nil {
			require.NoError(b, err)
		}
		buffer.release(b.Context())
	}
}

// newMappedFile is a memfile whose mappings are given, read from store.
func newMappedFile(tb testing.TB, mappings []header.BuildMap) (*template.Storage, *build.DiffStore) {
	tb.Helper()

	meta := header.NewTemplateMetadata(uuid.New(), header.PageSize, uint64(fetchTestSize))
	meta.Version = header.MetadataVersionV4
	h, err := header.NewHeader(meta, mappings)
	require.NoError(tb, err)
	store, err := build.NewDiffStore(cfg.Config{}, &featureflags.Client{}, tb.TempDir(), time.Hour, time.Minute)
	require.NoError(tb, err)
	tb.Cleanup(store.Close)
	m, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(tb, err)

	file, err := template.NewStorage(tb.Context(), store, meta.BuildId.String(), build.Memfile, h, nil, m)
	require.NoError(tb, err)

	return file, store
}

func wholeMapping(id uuid.UUID) []header.BuildMap {
	return []header.BuildMap{{Length: uint64(fetchTestSize), BuildId: id}}
}

func randomBytes(tb testing.TB) []byte {
	tb.Helper()

	data := make([]byte, fetchTestSize)
	_, err := rand.Read(data)
	require.NoError(tb, err)

	return data
}

func addCacheDiff(tb testing.TB, store *build.DiffStore, id uuid.UUID, data []byte) {
	tb.Helper()

	cache, err := block.NewCache(int64(len(data)), header.PageSize, filepath.Join(tb.TempDir(), "diff"), true)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = cache.Close() })
	_, err = cache.WriteAt(data, 0)
	require.NoError(tb, err)
	diff, err := build.NewLocalDiffFromCache(build.GetDiffStoreKey(id.String(), build.Memfile), cache)
	require.NoError(tb, err)
	store.Add(diff)
}

// provisionalFile is a resume's memfile during the pause's dedup: one mapping
// to the provisional source, which serves the pause's memfd.
func provisionalFile(tb testing.TB) (*template.Storage, []byte) {
	tb.Helper()

	data := randomBytes(tb)
	fd, err := unix.MemfdCreate("prefetch-provisional", 0)
	require.NoError(tb, err)
	require.NoError(tb, unix.Ftruncate(fd, fetchTestSize))
	_, err = unix.Pwrite(fd, data, 0)
	require.NoError(tb, err)
	memfd, err := block.NewFromFd(fd)
	require.NoError(tb, err)

	zeroBase, _ := newMappedFile(tb, wholeMapping(uuid.Nil))
	dirty := roaring.New()
	dirty.AddRange(0, uint64(fetchTestSize/header.PageSize))
	dedup, err := block.NewCacheFromMemfdDeduped(
		tb.Context(), zeroBase, header.PageSize, filepath.Join(tb.TempDir(), "dedup"), memfd, dirty,
		false, false, block.DedupBudget{}, nil, utils.NewSetOnce[*header.DiffMetadata](), true, false,
	)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = dedup.Close() })

	provisional := uuid.New()
	file, store := newMappedFile(tb, wholeMapping(provisional))
	diff, err := build.NewLocalDiffFromCache(
		build.GetDiffStoreKey(provisional.String(), build.Memfile),
		block.NewMemfdIdentitySource(dedup, fetchTestSize),
	)
	require.NoError(tb, err)
	store.Add(diff)

	return file, data
}

// multiMappingFile maps every other page to a second build, so no block is
// held by one mapping.
func multiMappingFile(tb testing.TB) (*template.Storage, []byte) {
	tb.Helper()

	even, odd := uuid.New(), uuid.New()
	pages := fetchTestSize / header.PageSize
	mappings := make([]header.BuildMap, pages)
	for i := range pages {
		id := even
		if i%2 == 1 {
			id = odd
		}
		mappings[i] = header.BuildMap{
			Offset:             uint64(i * header.PageSize),
			Length:             header.PageSize,
			BuildId:            id,
			BuildStorageOffset: uint64(i * header.PageSize),
		}
	}
	file, store := newMappedFile(tb, mappings)
	evenData := randomBytes(tb)
	oddData := randomBytes(tb)
	addCacheDiff(tb, store, even, evenData)
	addCacheDiff(tb, store, odd, oddData)

	data := make([]byte, fetchTestSize)
	for i := range pages {
		src := evenData
		if i%2 == 1 {
			src = oddData
		}
		copy(data[i*header.PageSize:(i+1)*header.PageSize], src[i*header.PageSize:])
	}

	return file, data
}

// singleMappingFile is a memfile held by one mapped cache: every block is a view.
func singleMappingFile(tb testing.TB) (*template.Storage, []byte) {
	tb.Helper()

	id := uuid.New()
	file, store := newMappedFile(tb, wholeMapping(id))
	data := randomBytes(tb)
	addCacheDiff(tb, store, id, data)

	return file, data
}

// installBackend checks each prefaulted page against the source's bytes at
// the moment Prefault runs, after which the prefetcher may reuse the buffer.
type installBackend struct {
	uffd.MemoryBackend

	want       []byte
	ready      chan struct{}
	installed  atomic.Int64
	mismatched atomic.Int64
}

func (b *installBackend) Ready() chan struct{} { return b.ready }

func (b *installBackend) Prefault(_ context.Context, off int64, data []byte) (bool, error) {
	if !bytes.Equal(data, b.want[off:off+int64(len(data))]) {
		b.mismatched.Add(1)
	}
	b.installed.Add(1)

	return true, nil
}

func newFetchTestPrefetcher(t *testing.T, source block.Slicer, backend uffd.MemoryBackend, prefault bool) *Prefetcher {
	t.Helper()

	log, err := logger.NewDevelopmentLogger()
	require.NoError(t, err)
	ff, err := featureflags.NewClient("", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })
	indices := make([]uint64, fetchTestBlocks)
	for i := range indices {
		indices[i] = uint64(i)
	}

	return &Prefetcher{
		logger:       log,
		source:       source,
		uffd:         backend,
		mapping:      &metadata.MemoryPrefetchMapping{Indices: indices, BlockSize: fetchTestBlockSize},
		Prefault:     prefault,
		featureFlags: ff,
	}
}

// prefetchFlags serves values, and its fallback for every other flag.
func prefetchFlags(t *testing.T, values map[featureflags.IntFlag]int) *featureflags.Client {
	t.Helper()

	source := ldtestdata.DataSource()
	for flag, value := range values {
		source.Update(source.Flag(flag.Key()).ValueForAll(ldvalue.Int(value)))
	}
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })

	return flags
}

// startAllocatedBytes runs Start and returns the heap bytes allocated meanwhile.
func startAllocatedBytes(t *testing.T, p *Prefetcher) uint64 {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	//nolint:revive // discard earlier fixtures before measuring this run
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, p.Start(ctx))
	runtime.ReadMemStats(&after)
	require.NoError(t, ctx.Err(), "Start returned on its deadline")

	return after.TotalAlloc - before.TotalAlloc
}

// With a buffer per fetch worker, a fetch that copies reads into those buffers,
// not a fresh buffer per extent. Without a limit each of the 128 extents
// allocates its own.
//
//nolint:paralleltest // measures process-wide allocation
func TestStartFetchOnlyReusesBuffers(t *testing.T) {
	fetchWorkers := int64(featureflags.MemoryPrefetchMaxFetchWorkers.Fallback())
	require.Less(t, fetchWorkers, int64(fetchTestBlocks)/4, "the bound below needs fewer workers than extents")
	bound := uint64(fetchWorkers*fetchTestBlockSize + fetchTestSize/8)

	for name, newFile := range map[string]func(testing.TB) (*template.Storage, []byte){
		"provisional source": provisionalFile,
		"multi-mapping":      multiMappingFile,
	} {
		t.Run(name, func(t *testing.T) {
			file, _ := newFile(t)
			p := newFetchTestPrefetcher(t, file, &installBackend{}, false)
			p.featureFlags = prefetchFlags(t, map[featureflags.IntFlag]int{featureflags.MemoryPrefetchMaxBuffers: int(fetchWorkers)})
			allocated := startAllocatedBytes(t, p)
			t.Logf("allocated %d bytes for %d bytes fetched", allocated, fetchTestSize)
			assert.Less(t, allocated, bound, "the fetch allocates per extent")
		})
	}
}

// A block held by one mapping is a view of it: no buffer, no copy.
//
//nolint:paralleltest // measures process-wide allocation
func TestStartFetchOnlySingleMappingStaysView(t *testing.T) {
	for name, limit := range map[string]int{"no buffer limit": 0, "buffer limit": 1} {
		t.Run(name, func(t *testing.T) {
			file, _ := singleMappingFile(t)
			p := newFetchTestPrefetcher(t, file, &installBackend{}, false)
			p.featureFlags = prefetchFlags(t, map[featureflags.IntFlag]int{featureflags.MemoryPrefetchMaxBuffers: limit})
			p.mapping.BlockSize = header.HugepageSize
			p.mapping.Indices = p.mapping.Indices[:fetchTestSize/header.HugepageSize]
			allocated := startAllocatedBytes(t, p)
			t.Logf("allocated %d bytes for %d bytes fetched", allocated, fetchTestSize)
			assert.Less(t, allocated, uint64(header.HugepageSize/2), "a view fetch allocates a page-sized buffer")
		})
	}
}

// Buffers lent to the copy workers come back only after their pages are
// installed: every page reaches Prefault with the source's bytes, also when
// two buffers serve all 128 extents.
func TestStartPrefaultInstallsBufferedPages(t *testing.T) {
	t.Parallel()

	for name, newFile := range map[string]func(testing.TB) (*template.Storage, []byte){
		"provisional source": provisionalFile,
		"multi-mapping":      multiMappingFile,
		"single mapping":     singleMappingFile,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			file, data := newFile(t)
			backend := &installBackend{want: data, ready: make(chan struct{})}
			close(backend.ready)
			p := newFetchTestPrefetcher(t, file, backend, true)
			p.featureFlags = prefetchFlags(t, map[featureflags.IntFlag]int{featureflags.MemoryPrefetchMaxBuffers: 2})
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, p.Start(ctx))
			require.NoError(t, ctx.Err(), "Start returned on its deadline")
			assert.EqualValues(t, fetchTestBlocks, backend.installed.Load())
			assert.Zero(t, backend.mismatched.Load(), "a page was installed from a reused buffer")
		})
	}
}
