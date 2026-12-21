//go:build linux

package prefetch

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

//nolint:paralleltest // measures process-wide allocation
func TestStartCoalescedCopiesUseRequiredMemory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stride     int
		coalesceMB int
		bound      uint64
	}{
		{name: "sparse pages", stride: 2, coalesceMB: 4, bound: 1 << 20},
		{name: "coalesced pages", stride: 1, coalesceMB: 1, bound: 2 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file, data := provisionalFile(t)
			backend := &installBackend{want: data, ready: make(chan struct{})}
			close(backend.ready)
			p := newFetchTestPrefetcher(t, file, backend, true)
			p.mapping.Indices = p.mapping.Indices[:0]
			for i := 0; i < fetchTestBlocks; i += tc.stride {
				p.mapping.Indices = append(p.mapping.Indices, uint64(i))
			}
			settings := ldtestdata.DataSource()
			settings.Update(settings.Flag(featureflags.MemoryPrefetchMaxBuffers.Key()).ValueForAll(ldvalue.Int(1)))
			settings.Update(settings.Flag(featureflags.MemoryPrefetchCoalesceMaxMB.Key()).ValueForAll(ldvalue.Int(tc.coalesceMB)))
			flags, err := featureflags.NewClientWithDatasource(settings)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
			p.featureFlags = flags

			allocated := startAllocatedBytes(t, p)
			t.Logf("allocated %d bytes for %d pages, coalesce cap %d MiB", allocated, len(p.mapping.Indices), tc.coalesceMB)
			assert.Less(t, allocated, tc.bound, "buffers reserve unused coalescing capacity")
			assert.EqualValues(t, len(p.mapping.Indices), backend.installed.Load())
			assert.Zero(t, backend.mismatched.Load(), "a coalesced page was overwritten before installation")
		})
	}
}

func newPendingReadFile(t *testing.T, split bool) *template.Storage {
	t.Helper()

	id := uuid.New()
	meta := header.NewTemplateMetadata(id, header.PageSize, uint64(fetchTestBlockSize))
	meta.Version = header.MetadataVersionV4
	mappings := []header.BuildMap{{Length: uint64(fetchTestBlockSize), BuildId: id}}
	if split {
		half := uint64(fetchTestBlockSize / 2)
		mappings = []header.BuildMap{
			{Length: half, BuildId: id},
			{Offset: half, Length: half, BuildId: id},
		}
	}
	h, err := header.NewHeader(meta, mappings)
	require.NoError(t, err)
	h.SetBuild(id, header.BuildData{Size: fetchTestBlockSize})
	store, err := build.NewDiffStore(cfg.Config{}, &featureflags.Client{}, t.TempDir(), time.Hour, time.Minute)
	require.NoError(t, err)
	t.Cleanup(store.Close)
	metrics, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(t, err)
	upstream := storage.NewMockSeekable(t)
	stop := make(chan struct{})
	if !split {
		upstream.EXPECT().OpenRangeReader(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, _, _ int64, _ *storage.FrameTable) (storage.RangeReader, storage.Source, error) {
				select {
				case <-ctx.Done():
					return nil, storage.SourcePeer, ctx.Err()
				case <-stop:
					return nil, storage.SourcePeer, context.Canceled
				}
			}).Once()
	}
	provider := storage.NewMockStorageProvider(t)
	provider.EXPECT().OpenSeekable(mock.Anything, storage.Paths{BuildID: id.String()}.Memfile()).Return(upstream, nil).Once()
	file, err := template.NewStorage(t.Context(), store, id.String(), build.Memfile, h, provider, metrics)
	require.NoError(t, err)
	_, err = file.CreateNodeLocalDiff(t.Context(), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	t.Cleanup(func() {
		close(stop)
		synctest.Wait()
	})

	return file
}

func TestReadExtentNodeLocalDeadlineIncludesFallbackAndBufferWait(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		bufferHeld bool
		completed  bool
		want       time.Duration
	}{
		{name: "view timeout and fallback", want: block.NodeLocalReadTimeout},
		{name: "buffer wait", bufferHeld: true, want: block.NodeLocalReadTimeout},
		{name: "completed local source", bufferHeld: true, completed: true, want: 2 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				file := newPendingReadFile(t, tc.bufferHeld)
				if tc.completed {
					file.FinishNodeLocalDiff()
				}
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				buffers := newBufferManager(ctx, logger.NewNopLogger(), 1, fetchTestBlockSize, false)
				defer buffers.close(ctx)
				if tc.bufferHeld {
					held, err := buffers.take(ctx)
					require.NoError(t, err)
					defer held.release(ctx)
				}
				p := &Prefetcher{source: file}
				began := time.Now()
				_, buffer, err := p.readExtent(ctx, 0, fetchTestBlockSize, buffers, &extentReads{})
				buffer.release(ctx)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Equal(t, tc.want, time.Since(began), "one read must not restart its deadline between phases")
			})
		})
	}
}
