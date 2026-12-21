package build

import (
	"bytes"
	"context"
	"io"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// The two hooks an external page server reaches through the plane,
// EnsureRange and ServeFile, resolve only builds this file's own header maps
// or a layout of this file named. A build outside that set is refused before
// the store is asked, so the file never opens another build's object with the
// node's credentials. The provider mock is the witness: it expects the one
// open of the chain's build and fails the test on any other.
func TestEnsureRangeAndServeFileRefuseABuildOutsideTheChain(t *testing.T) {
	t.Parallel()

	const payloadSize = 256 * 1024
	aID := uuid.New()
	payload := bytes.Repeat([]byte("in-the-chain-"), payloadSize/len("in-the-chain-")+1)[:payloadSize]
	h := buildHeader(t, aID, payloadSize, aID)
	h.SetBuild(aID, header.BuildData{Size: payloadSize})

	seekable := storage.NewMockSeekable(t)
	seekable.EXPECT().
		OpenRangeReader(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, off, length int64, _ *storage.FrameTable) (storage.RangeReader, storage.Source, error) {
			end := min(off+length, int64(len(payload)))

			return storage.NewRangeReader(io.NopCloser(bytes.NewReader(payload[off:end]))), storage.SourcePeer, nil
		})
	provider := storage.NewMockStorageProvider(t)
	provider.EXPECT().
		OpenSeekable(mock.Anything, storage.Paths{BuildID: aID.String()}.DataFile(storage.MemfileName, storage.CompressionNone)).
		Return(seekable, nil).Once()

	store, err := NewDiffStore(cfg.Config{}, &featureflags.Client{}, t.TempDir(), time.Hour, time.Minute)
	require.NoError(t, err)
	m, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(t, err)
	f := NewFile(h, store, Memfile, provider, m)
	ctx := t.Context()
	// The chain's build is this file's own node-local diff, as on a resume
	// from a snapshot taken on this node; its bytes come from the seekable.
	_, err = f.CreateNodeLocalDiff(ctx, false)
	require.NoError(t, err)
	f.FinishNodeLocalDiff()

	require.NoError(t, f.EnsureRange(ctx, aID, 0, testBlockSize))
	served, err := f.ServeFile(ctx, aID)
	require.NoError(t, err)
	require.NoError(t, served.Close())

	// A range that is not inside the build's file is refused before
	// anything is sliced or fetched, also when off+length would wrap.
	for name, r := range map[string][2]int64{
		"negative offset":          {-testBlockSize, testBlockSize},
		"at the end":               {payloadSize, testBlockSize},
		"past the end":             {payloadSize + testBlockSize, testBlockSize},
		"runs past the end":        {payloadSize - testBlockSize, 2 * testBlockSize},
		"zero length":              {0, 0},
		"negative length":          {0, -1},
		"length wraps the offset":  {testBlockSize, math.MaxInt64},
		"offset at the top":        {math.MaxInt64, testBlockSize},
		"length just under a wrap": {testBlockSize, math.MaxInt64 - testBlockSize},
	} {
		require.ErrorIs(t, f.EnsureRange(ctx, aID, r[0], r[1]), ErrRangeOutsideBuild, name)
	}
	require.NoError(t, f.EnsureRange(ctx, aID, payloadSize-testBlockSize, testBlockSize), "the last block is inside")

	// A build the header never mapped is refused by both hooks, and the
	// provider is never asked for it (the mock would fail the test).
	foreign := uuid.New()
	err = f.EnsureRange(ctx, foreign, 0, testBlockSize)
	require.ErrorIs(t, err, ErrBuildOutsideChain)
	_, err = f.ServeFile(ctx, foreign)
	require.ErrorIs(t, err, ErrBuildOutsideChain)

	// A header swap that drops the build does not refuse a request issued
	// against the layout that named it: the handler may still be asking for
	// a source of the layout it holds. The frame table comes from the header
	// that named the build, since the new one has none for it.
	_, first, err := f.Layout(ctx, nil)
	require.NoError(t, err)
	key := GetDiffStoreKey(aID.String(), Memfile)
	require.True(t, store.isPinned(key), "a build a layout named is pinned against eviction")
	// A second handler on the same template file takes a lease of its own.
	_, second, err := f.Layout(ctx, nil)
	require.NoError(t, err)
	f.SwapHeader(buildHeader(t, uuid.New(), payloadSize, uuid.New()))
	require.NoError(t, f.EnsureRange(ctx, aID, 0, testBlockSize))
	served, err = f.ServeFile(ctx, aID)
	require.NoError(t, err)
	require.NoError(t, served.Close())
	_, err = f.ServeFile(ctx, foreign)
	require.ErrorIs(t, err, ErrBuildOutsideChain)

	first.Release()
	require.True(t, store.isPinned(key), "the other handler's lease still holds the build")
	second.Release()
	require.False(t, store.isPinned(key), "released with the last lease")
	require.NoError(t, f.EnsureRange(ctx, aID, 0, testBlockSize), "the chain memory outlives the leases")

	// A handler that let the build go under disk pressure asks for it again
	// on its own: one source, pinned for that holder, describing the file as
	// it is now; the current header no longer maps the build, so this is the
	// chain memory answering. A foreign build is refused here too.
	holder := &fakeHolder{store: store}
	src, lease, err := f.LayoutSource(ctx, aID, holder)
	require.NoError(t, err)
	require.Equal(t, aID.String(), src.BuildID)
	require.NotEmpty(t, src.Path)
	require.Equal(t, int64(payloadSize), src.Size)
	holders, fixed := store.holdersOf(key)
	require.Equal(t, []PinHolder{holder}, holders, "pinned for the holder that asked")
	require.Zero(t, fixed)
	_, _, err = f.LayoutSource(ctx, foreign, holder)
	require.ErrorIs(t, err, ErrBuildOutsideChain)
	require.True(t, store.isPinned(key))
	lease.Release()
	require.False(t, store.isPinned(key))
}

// A node-local diff over a cache file answers the layout's probe and not
// the dedup predicate. A layout must learn which of its chunks are on disk,
// but File.IsCached deciding that a page with such a parent is cached would
// make a best-effort dedup compare and drop pages it stores as new today.
func TestALocalDiffAnswersTheLayoutProbeNotTheDedupPredicate(t *testing.T) {
	t.Parallel()

	cache, err := block.NewCache(testBlockSize, testBlockSize, t.TempDir()+"/local", true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cache.Close() })
	require.True(t, cache.IsCached(t.Context(), 0, testBlockSize), "the cache itself has the block")

	local := uuid.New()
	diff, err := NewLocalDiffFromCache(GetDiffStoreKey(local.String(), Memfile), cache)
	require.NoError(t, err)

	_, peeks := diff.(block.CachePeeker)
	require.False(t, peeks, "a local diff is not a dedup peeker")
	prober, ok := diff.(presenceProber)
	require.True(t, ok)
	require.True(t, prober.PresentInFile(t.Context(), 0, testBlockSize), "the layout's probe sees the block")

	f := newResidencyFile(t, local, diff)
	require.False(t, f.IsCached(t.Context(), 0, testBlockSize), "the dedup predicate is unchanged")
}
