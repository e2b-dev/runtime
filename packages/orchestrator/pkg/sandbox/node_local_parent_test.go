//go:build linux

package sandbox

import (
	"context"
	"errors"
	"iter"
	"slices"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

type foldTemplate struct {
	template.Template

	device block.ReadonlyDevice
}

func (t foldTemplate) Memfile(context.Context) (block.ReadonlyDevice, error) {
	return t.device, nil
}

func (t foldTemplate) Rootfs(context.Context) (block.ReadonlyDevice, error) {
	return t.device, nil
}

// cacheFiller holds the blocks the writable cache has. Its one failure fills
// one block before it returns, as a fold cut short does.
type cacheFiller struct {
	rootfs.Provider

	held  *roaring.Bitmap
	fail  error
	calls int
}

func (f *cacheFiller) FillMissingFromBase(_ context.Context, blocks *roaring.Bitmap) (int64, error) {
	f.calls++
	missing := roaring.AndNot(blocks, f.held)
	if err := f.fail; err != nil {
		f.fail = nil
		f.held.Add(missing.Minimum())

		return header.PageSize, err
	}
	f.held.Or(missing)

	return int64(missing.GetCardinality()) * header.PageSize, nil
}

func (f *cacheFiller) UncachedBlocks(blocks *roaring.Bitmap) (uint64, error) {
	return roaring.AndNot(blocks, f.held).GetCardinality(), nil
}

type pageInstaller struct {
	uffd.MemoryBackend

	installed []block.Range
}

func (p *pageInstaller) InstallMissing(_ context.Context, ranges iter.Seq[block.Range]) (int64, error) {
	p.installed = slices.AppendSeq(p.installed, ranges)

	return 0, nil
}

// A fold copies the parent's disk blocks first and its memory pages only for
// a capture that keeps memory. One cut short continues where it stopped, and
// the disk estimate counts only what it has left to copy.
func TestFoldNodeLocalParent(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	parent, other := uuid.New(), uuid.New()
	page := uint64(header.PageSize)
	h, err := header.NewHeader(&header.Metadata{Version: header.MetadataVersionV5, BlockSize: page, Size: 4 * page, Generation: 1, BuildId: uuid.New()}, []header.BuildMap{
		{Offset: 0, Length: page, BuildId: parent},
		{Offset: page, Length: page, BuildId: other},
		{Offset: 2 * page, Length: page, BuildId: parent},
		{Offset: 3 * page, Length: page, BuildId: uuid.Nil},
	})
	require.NoError(t, err)
	errFull := errors.New("disk full")
	filler := &cacheFiller{held: roaring.New(), fail: errFull}
	installer := &pageInstaller{}
	sbx := &Sandbox{Resources: &Resources{rootfs: filler, memory: installer}, Template: foldTemplate{device: headerDevice{header: h}}}
	sbx.SetNodeLocalParent(parent)()

	diskBytes := func() int64 {
		t.Helper()
		n, err := sbx.NodeLocalParentDiskBytes(ctx)
		require.NoError(t, err)

		return n
	}
	assert.Equal(t, int64(2*page), diskBytes())

	_, err = sbx.FoldNodeLocalParent(ctx, true, nil)
	require.ErrorIs(t, err, errFull)
	assert.Empty(t, installer.installed, "memory waits for the disk")
	assert.Equal(t, int64(page), diskBytes(), "the block already copied is not counted again")

	folded, err := sbx.FoldNodeLocalParent(ctx, false, nil)
	require.NoError(t, err)
	assert.True(t, folded)
	assert.Empty(t, installer.installed, "a capture without memory folds no pages")
	assert.Zero(t, diskBytes())

	folded, err = sbx.FoldNodeLocalParent(ctx, true, nil)
	require.NoError(t, err)
	assert.True(t, folded)
	assert.Equal(t, 2, filler.calls, "the disk is not folded twice")
	assert.Equal(t, []block.Range{{Start: 0, Size: int64(page)}, {Start: 2 * int64(page), Size: int64(page)}}, installer.installed)

	folded, err = sbx.FoldNodeLocalParent(ctx, true, nil)
	require.NoError(t, err)
	assert.False(t, folded, "nothing is left to fold")
}

func TestFoldNodeLocalParentUnsupported(t *testing.T) {
	t.Parallel()

	h, err := header.NewHeader(&header.Metadata{Version: header.MetadataVersionV5, BlockSize: header.PageSize, Size: header.PageSize, Generation: 1, BuildId: uuid.New()}, nil)
	require.NoError(t, err)
	sbx := &Sandbox{Resources: &Resources{}, Template: foldTemplate{device: headerDevice{header: h}}}
	sbx.SetNodeLocalParent(uuid.New())()

	_, err = sbx.FoldNodeLocalParent(t.Context(), false, nil)
	require.ErrorIs(t, err, ErrNodeLocalParentUnsupported)
}

// durableDevice serves a provisional header while the durable one, which a
// snapshot parents off, already maps the parent's pages.
type durableDevice struct {
	headerDevice

	durable *header.Header
}

func (d durableDevice) DurableHeader(context.Context) (*header.Header, error) { return d.durable, nil }

// The memory fold installs the pages the snapshot's header will map to the
// parent: those of the durable header, not of a provisional one.
func TestFoldNodeLocalParentMemoryFromTheDurableHeader(t *testing.T) {
	t.Parallel()

	parent := uuid.New()
	page := uint64(header.PageSize)
	headerOf := func(owner uuid.UUID) *header.Header {
		h, err := header.NewHeader(&header.Metadata{Version: header.MetadataVersionV5, BlockSize: page, Size: page, Generation: 1, BuildId: uuid.New()},
			[]header.BuildMap{{Offset: 0, Length: page, BuildId: owner}})
		require.NoError(t, err)

		return h
	}
	installer := &pageInstaller{}
	sbx := &Sandbox{
		Resources: &Resources{rootfs: &cacheFiller{held: roaring.New()}, memory: installer},
		Template:  foldTemplate{device: durableDevice{headerDevice: headerDevice{header: headerOf(uuid.New())}, durable: headerOf(parent)}},
	}
	sbx.SetNodeLocalParent(parent)()

	_, err := sbx.FoldNodeLocalParent(t.Context(), true, nil)
	require.NoError(t, err)
	assert.Equal(t, []block.Range{{Start: 0, Size: int64(page)}}, installer.installed)
}

// A fold asks for the disk it still has to fill before it copies anything,
// holds it until it returns, and copies nothing when refused. A sandbox that
// still depends on its previous node is refused before it is asked.
func TestFoldNodeLocalParentReservesItsDisk(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	parent := uuid.New()
	page := uint64(header.PageSize)
	h, err := header.NewHeader(&header.Metadata{Version: header.MetadataVersionV5, BlockSize: page, Size: 2 * page, Generation: 1, BuildId: uuid.New()},
		[]header.BuildMap{{Offset: 0, Length: 2 * page, BuildId: parent}})
	require.NoError(t, err)
	filler := &cacheFiller{held: roaring.BitmapOf(0)}
	sbx := &Sandbox{Resources: &Resources{rootfs: filler, memory: &pageInstaller{}}, Template: foldTemplate{device: headerDevice{header: h}}}
	complete := sbx.SetNodeLocalParent(parent)

	var asked []int64
	var short error
	released := 0
	reserve := func(_ context.Context, bytes int64) (func(), error) {
		asked = append(asked, bytes)
		if short != nil {
			return nil, short
		}

		return func() { released++ }, nil
	}

	_, err = sbx.FoldNodeLocalParent(ctx, false, reserve)
	require.ErrorIs(t, err, ErrSourceDependent)
	assert.Empty(t, asked, "a sandbox still copying from its previous node reserves nothing")

	complete()
	short = errors.New("disk short")
	_, err = sbx.FoldNodeLocalParent(ctx, false, reserve)
	require.ErrorIs(t, err, short)
	assert.Zero(t, filler.calls, "a fold the disk is short for copies nothing")

	short = nil
	_, err = sbx.FoldNodeLocalParent(ctx, false, reserve)
	require.NoError(t, err)
	assert.Equal(t, []int64{int64(page), int64(page)}, asked, "only the block the cache lacks is reserved")
	assert.Equal(t, 1, released, "the reservation ends with the fold")
}

// An episode of fold refusals goes on while each retry arrives within the
// gap of the previous refusal, however long its own fold then ran, and ends
// when a fold copies something.
func TestRecordFoldRefusalEpisodes(t *testing.T) {
	t.Parallel()

	parent := uuid.New()
	page := uint64(header.PageSize)
	h, err := header.NewHeader(&header.Metadata{Version: header.MetadataVersionV5, BlockSize: page, Size: 2 * page, Generation: 1, BuildId: uuid.New()},
		[]header.BuildMap{{Offset: 0, Length: 2 * page, BuildId: parent}})
	require.NoError(t, err)
	filler := &cacheFiller{held: roaring.New()}
	sbx := &Sandbox{Resources: &Resources{rootfs: filler, memory: &pageInstaller{}}, Template: foldTemplate{device: headerDevice{header: h}}}
	sbx.SetNodeLocalParent(parent)()

	// A fold cut by its deadline is refused this long after it arrived.
	const attempt = 75 * time.Second
	first := time.Now()
	assert.Equal(t, first, sbx.RecordFoldRefusal(first.Add(-attempt), first))
	arrived := first.Add(foldRefusalEpisodeGap)
	refused := arrived.Add(attempt)
	assert.Equal(t, first, sbx.RecordFoldRefusal(arrived, refused), "a retry that arrived within the gap continues the episode, whenever it is refused")

	errCut := errors.New("cut short")
	filler.fail = errCut
	_, err = sbx.FoldNodeLocalParent(t.Context(), false, nil)
	require.ErrorIs(t, err, errCut)
	arrived = refused.Add(time.Second)
	refused = arrived.Add(attempt)
	assert.Equal(t, refused, sbx.RecordFoldRefusal(arrived, refused), "a fold that copied a block ends the episode")

	arrived = refused.Add(foldRefusalEpisodeGap + time.Second)
	assert.Equal(t, arrived, sbx.RecordFoldRefusal(arrived, arrived), "a retry that arrived after the gap starts a new one")
}

// blockingFiller holds a fold in progress until release closes.
type blockingFiller struct {
	cacheFiller

	started, release chan struct{}
}

func (f *blockingFiller) FillMissingFromBase(ctx context.Context, blocks *roaring.Bitmap) (int64, error) {
	close(f.started)
	<-f.release

	return f.cacheFiller.FillMissingFromBase(ctx, blocks)
}

// A fold waiting for another one gives up with its context, so a snapshot
// with a deadline is refused in time instead of waiting out a long fold.
func TestFoldNodeLocalParentWaitsWithItsContext(t *testing.T) {
	t.Parallel()

	page := uint64(header.PageSize)
	parent := uuid.New()
	h, err := header.NewHeader(&header.Metadata{Version: header.MetadataVersionV5, BlockSize: page, Size: page, Generation: 1, BuildId: uuid.New()},
		[]header.BuildMap{{Offset: 0, Length: page, BuildId: parent}})
	require.NoError(t, err)
	filler := &blockingFiller{cacheFiller: cacheFiller{held: roaring.New()}, started: make(chan struct{}), release: make(chan struct{})}
	sbx := &Sandbox{Resources: &Resources{rootfs: filler, memory: &pageInstaller{}}, Template: foldTemplate{device: headerDevice{header: h}}}
	sbx.SetNodeLocalParent(parent)()

	first := make(chan error, 1)
	go func() {
		_, err := sbx.FoldNodeLocalParent(t.Context(), false, nil)
		first <- err
	}()
	<-filler.started
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	_, err = sbx.FoldNodeLocalParent(ctx, false, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, ErrFoldInProgress)

	close(filler.release)
	require.NoError(t, <-first)
}
