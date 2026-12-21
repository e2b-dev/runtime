//go:build linux

package template

import (
	"crypto/rand"
	"path/filepath"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// A pause hands the memfile dedup a Storage as the parent. For one 2 MiB block
// whose parent pages alternate between two builds, the dedup plans the same
// diff whether or not it reuses build handles.
func TestStorageDedupReusingBuildHandles(t *testing.T) {
	t.Parallel()

	const blockPages = 512
	blockSize := int64(blockPages * header.PageSize)
	store, err := build.NewDiffStore(cfg.Config{}, &featureflags.Client{}, t.TempDir(), time.Hour, time.Minute)
	require.NoError(t, err)
	t.Cleanup(store.Close)

	builds := []uuid.UUID{uuid.New(), uuid.New()}
	buildData := make([][]byte, len(builds))
	for i, id := range builds {
		buildData[i] = make([]byte, blockSize)
		_, err := rand.Read(buildData[i])
		require.NoError(t, err)
		cache, err := block.NewCache(blockSize, header.PageSize, filepath.Join(t.TempDir(), "diff"), true)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cache.Close() })
		_, err = cache.WriteAt(buildData[i], 0)
		require.NoError(t, err)
		diff, err := build.NewLocalDiffFromCache(build.GetDiffStoreKey(id.String(), build.Memfile), cache)
		require.NoError(t, err)
		store.Add(diff)
	}

	mappings := make([]header.BuildMap, blockPages)
	mem := make([]byte, blockSize)
	for page := range mappings {
		off := page * header.PageSize
		// The builds hold the pages in reverse order, so a read that takes
		// the memfile offset for the build offset compares the wrong page.
		buildOff := (blockPages - 1 - page) * header.PageSize
		mappings[page] = header.BuildMap{
			Offset:             uint64(off),
			Length:             header.PageSize,
			BuildId:            builds[page%2],
			BuildStorageOffset: uint64(buildOff),
		}
		copy(mem[off:off+header.PageSize], buildData[page%2][buildOff:])
	}
	meta := header.NewTemplateMetadata(uuid.New(), header.PageSize, uint64(blockSize))
	meta.Version = header.MetadataVersionV4
	h, err := header.NewHeader(meta, mappings)
	require.NoError(t, err)
	m, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(t, err)
	parent := &Storage{source: build.NewFile(h, store, build.Memfile, nil, m)}

	const changedInFirst, changedInSecond, zeroPage = 10, 3, 20
	mem[changedInFirst*header.PageSize]++
	mem[changedInSecond*header.PageSize]++
	clear(mem[zeroPage*header.PageSize : (zeroPage+1)*header.PageSize])
	dirty := roaring.New()
	dirty.Add(0)

	for _, budget := range []block.DedupBudget{{}, {ReuseBuildHandles: true}} {
		src, err := block.NewCache(blockSize, blockSize, filepath.Join(t.TempDir(), "src"), false)
		require.NoError(t, err)
		t.Cleanup(func() { _ = src.Close() })
		_, err = src.WriteAt(mem, 0)
		require.NoError(t, err)

		deduped, diffMeta, err := src.Dedup(t.Context(), parent, dirty, blockSize, filepath.Join(t.TempDir(), "dedup"), false, false, budget)
		require.NoError(t, err)
		t.Cleanup(func() { _ = deduped.Close() })

		assert.Equal(t, []uint32{changedInSecond, changedInFirst}, diffMeta.Dirty.ToArray(), "reuse %t", budget.ReuseBuildHandles)
		assert.Equal(t, []uint32{zeroPage}, diffMeta.Empty.ToArray(), "reuse %t", budget.ReuseBuildHandles)
	}
}
