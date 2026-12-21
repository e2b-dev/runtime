//go:build linux

package block

import (
	"context"
	"crypto/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// sessionDevice is a fakeOriginalDevice that is also a
// SliceSessionProvider. It counts the sessions it starts and the reads
// through them; fakeOriginalDevice counts the reads that go around them.
type sessionDevice struct {
	fakeOriginalDevice

	sessions     int
	sessionReads int
	released     int
	fail         bool
}

func (d *sessionDevice) BeginSliceSession(stats *SliceSessionStats) SliceSession {
	d.sessions++

	return &countingSession{device: d, stats: stats}
}

type countingSession struct {
	device *sessionDevice
	stats  *SliceSessionStats
}

func (s *countingSession) Release() { s.device.released++ }

func (s *countingSession) BlockSize() int64 { return s.device.BlockSize() }

func (s *countingSession) Slice(_ context.Context, off, length int64) ([]byte, error) {
	s.device.sessionReads++
	s.stats.StoreLookups++
	if s.device.fail {
		s.stats.ReadRetries++

		return nil, context.Canceled
	}

	return s.device.data[off : off+length], nil
}

// Reuse must produce the same diff as direct reads, including when the
// parent does not support sessions.
func TestCacheDedup_ReuseBuildHandles(t *testing.T) {
	t.Parallel()

	const blocks = 3
	blockSize := 4 * int64(header.PageSize)
	parent := make([]byte, blocks*blockSize)
	_, err := rand.Read(parent)
	require.NoError(t, err)
	const changedPage, zeroPage = 1, 6
	mem := slices.Clone(parent)
	mem[changedPage*header.PageSize]++
	clear(mem[zeroPage*header.PageSize : (zeroPage+1)*header.PageSize])
	comparedPages := int(blocks*blockSize/header.PageSize) - 1 // a zero page is not compared
	dirty := fullDirty(int64(len(mem)), blockSize)

	dedup := func(base ReadonlyDevice, budget DedupBudget) *header.DiffMetadata {
		src := buildPackedSrcCache(t, mem, dirty, blockSize)
		cache, meta, err := src.Dedup(t.Context(), base, dirty, blockSize, t.TempDir()+"/dedup", false, false, budget)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cache.Close() })

		return meta
	}

	off := &sessionDevice{fakeOriginalDevice: fakeOriginalDevice{data: parent}}
	offMeta := dedup(off, DedupBudget{})
	assert.Zero(t, off.sessions, "off never asks the parent for a session")
	assert.Equal(t, comparedPages, off.reads)
	assert.Equal(t, []uint32{changedPage}, offMeta.Dirty.ToArray())
	assert.Equal(t, []uint32{zeroPage}, offMeta.Empty.ToArray())

	on := &sessionDevice{fakeOriginalDevice: fakeOriginalDevice{data: parent}}
	onMeta := dedup(on, DedupBudget{ReuseBuildHandles: true})
	assert.Equal(t, blocks, on.sessions, "each session lasts one block")
	assert.Equal(t, blocks, on.released)
	assert.Equal(t, comparedPages, on.sessionReads)
	assert.Zero(t, on.reads, "all parent reads go through the session")

	plain := &fakeOriginalDevice{data: parent}
	plainMeta := dedup(plain, DedupBudget{ReuseBuildHandles: true})
	assert.Equal(t, comparedPages, plain.reads)

	for _, meta := range []*header.DiffMetadata{onMeta, plainMeta} {
		assert.True(t, offMeta.Dirty.Equals(meta.Dirty))
		assert.True(t, offMeta.Empty.Equals(meta.Empty))
	}
}

func TestDedupSkipsSessionsForSinglePageBlocks(t *testing.T) {
	t.Parallel()

	page := make([]byte, header.PageSize)
	page[0] = 1
	base := &sessionDevice{fakeOriginalDevice: fakeOriginalDevice{data: page}}
	_, err := dedupCompare(t.Context(), func(int64) ([]byte, error) { return page, nil },
		base, fullDirty(header.PageSize, header.PageSize), header.PageSize, false, DedupBudget{ReuseBuildHandles: true})
	require.NoError(t, err)
	assert.Equal(t, 1, base.reads)
	assert.Zero(t, base.sessions)
}

func TestDedupReleasesFailedBlock(t *testing.T) {
	t.Parallel()
	ctx, span := sdktrace.NewTracerProvider().Tracer("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block").Start(t.Context(), "dedup-pages")
	defer span.End()
	src := make([]byte, 2*header.PageSize)
	src[0] = 1
	size := int64(len(src))
	base := &sessionDevice{fakeOriginalDevice: fakeOriginalDevice{data: src}}
	_, err := dedupCompare(ctx, func(off int64) ([]byte, error) {
		base.fail = off == size

		return src, nil
	}, base, fullDirty(2*size, size), size, false, DedupBudget{ReuseBuildHandles: true})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 2, base.released)
	attrs := span.(sdktrace.ReadOnlySpan).Attributes()
	assert.Contains(t, attrs, attribute.Int64("dedup.build_store_lookups", 2))
	assert.Contains(t, attrs, attribute.Int64("dedup.reused_build_reads", 0))
	assert.Contains(t, attrs, attribute.Int64("dedup.unleased_build_copies", 0))
	assert.Contains(t, attrs, attribute.Int64("dedup.build_read_retries", 1))
}
