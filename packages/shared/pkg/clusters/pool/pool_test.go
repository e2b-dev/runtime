package pool

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type record struct {
	id      uuid.UUID
	version int
}

type fakeCluster struct {
	record  record
	starts  atomic.Int32
	closes  atomic.Int32
	onClose func()
}

func (c *fakeCluster) Start(context.Context) {
	c.starts.Add(1)
}

func (c *fakeCluster) Close(context.Context) error {
	c.closes.Add(1)
	if c.onClose != nil {
		c.onClose()
	}

	return nil
}

type fakeSource struct {
	mu      sync.Mutex
	records []record
	listErr error
	built   []*fakeCluster
	build   func(context.Context, record) (*fakeCluster, error)
	prepare func(context.Context, *fakeCluster) error
}

func (s *fakeSource) set(records ...record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records, s.listErr = records, nil
}

func (s *fakeSource) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listErr = err
}

func (s *fakeSource) source() Source[record, *fakeCluster] {
	return Source[record, *fakeCluster]{
		List: func(context.Context) ([]record, error) {
			s.mu.Lock()
			defer s.mu.Unlock()

			return slices.Clone(s.records), s.listErr
		},
		ID:        func(r record) uuid.UUID { return r.id },
		Unchanged: func(r record, c *fakeCluster) bool { return r == c.record },
		Build: func(ctx context.Context, r record) (*fakeCluster, error) {
			if s.build != nil {
				return s.build(ctx, r)
			}
			c := &fakeCluster{record: r}
			s.mu.Lock()
			s.built = append(s.built, c)
			s.mu.Unlock()

			return c, nil
		},
		PrepareReplacement: s.prepare,
	}
}

func newTestPool(t *testing.T, source *fakeSource) *Pool[record, *fakeCluster] {
	t.Helper()

	p := New(source.source())
	t.Cleanup(func() { p.Close(t.Context()) })

	return p
}

func TestPoolSyncAddsAndStartsListedClusters(t *testing.T) {
	t.Parallel()

	a, b := record{id: uuid.New()}, record{id: uuid.New()}
	source := &fakeSource{}
	source.set(a, b)
	p := newTestPool(t, source)

	require.NoError(t, p.Sync(t.Context()))

	require.Len(t, p.Items(), 2)
	for _, r := range []record{a, b} {
		c, ok := p.Get(r.id)
		require.True(t, ok)
		assert.Equal(t, r, c.record)
		assert.Equal(t, int32(1), c.starts.Load())
	}
}

func TestPoolSyncKeepsAnUnchangedCluster(t *testing.T) {
	t.Parallel()

	a := record{id: uuid.New()}
	source := &fakeSource{}
	source.set(a)
	p := newTestPool(t, source)
	require.NoError(t, p.Sync(t.Context()))
	first, _ := p.Get(a.id)

	require.NoError(t, p.Sync(t.Context()))

	still, ok := p.Get(a.id)
	require.True(t, ok)
	assert.Same(t, first, still)
	assert.Len(t, source.built, 1)
	assert.Zero(t, first.closes.Load())
}

func TestPoolSyncSwapsInAChangedClusterBeforeClosingTheOldOne(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	source := &fakeSource{}
	source.set(record{id: id, version: 1})
	p := newTestPool(t, source)
	require.NoError(t, p.Sync(t.Context()))
	old, _ := p.Get(id)
	var duringClose *fakeCluster
	old.onClose = func() { duringClose, _ = p.Get(id) }

	source.set(record{id: id, version: 2})
	require.NoError(t, p.Sync(t.Context()))

	replacement, ok := p.Get(id)
	require.True(t, ok)
	require.NotSame(t, old, replacement)
	assert.Equal(t, 2, replacement.record.version)
	assert.Equal(t, int32(1), replacement.starts.Load())
	assert.Equal(t, int32(1), old.closes.Load())
	assert.Same(t, replacement, duringClose)
}

func TestPoolSyncSwapsInAChangedClusterOnlyAfterPreparingIt(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	source := &fakeSource{}
	source.set(record{id: id, version: 1})
	var p *Pool[record, *fakeCluster]
	var duringPrepare *fakeCluster
	var startsDuringPrepare int32
	source.prepare = func(_ context.Context, replacement *fakeCluster) error {
		duringPrepare, _ = p.Get(id)
		startsDuringPrepare = replacement.starts.Load()

		return nil
	}
	p = newTestPool(t, source)
	require.NoError(t, p.Sync(t.Context()))
	old, _ := p.Get(id)

	source.set(record{id: id, version: 2})
	require.NoError(t, p.Sync(t.Context()))

	replacement, ok := p.Get(id)
	require.True(t, ok)
	assert.Equal(t, 2, replacement.record.version)
	assert.Same(t, old, duringPrepare)
	assert.Zero(t, startsDuringPrepare)
	assert.Equal(t, int32(1), replacement.starts.Load())
	assert.Equal(t, int32(1), old.closes.Load())
}

func TestPoolSyncKeepsAChangedClusterWhoseReplacementFailedToPrepare(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	source := &fakeSource{}
	source.set(record{id: id, version: 1})
	var failPrepare atomic.Bool
	failPrepare.Store(true)
	source.prepare = func(context.Context, *fakeCluster) error {
		if failPrepare.Load() {
			return errors.New("nodes unreachable")
		}

		return nil
	}
	p := newTestPool(t, source)
	require.NoError(t, p.Sync(t.Context()))
	old, _ := p.Get(id)

	source.set(record{id: id, version: 2})
	require.NoError(t, p.Sync(t.Context()))

	kept, ok := p.Get(id)
	require.True(t, ok)
	assert.Same(t, old, kept)
	assert.Zero(t, old.closes.Load())
	require.Len(t, source.built, 2)
	unready := source.built[1]
	assert.Zero(t, unready.starts.Load())
	assert.Equal(t, int32(1), unready.closes.Load())

	failPrepare.Store(false)
	require.NoError(t, p.Sync(t.Context()))

	replacement, _ := p.Get(id)
	assert.Equal(t, 2, replacement.record.version)
	assert.Equal(t, int32(1), old.closes.Load())
}

func TestPoolSyncRemovesAndClosesAClusterNoLongerListed(t *testing.T) {
	t.Parallel()

	a, b := record{id: uuid.New()}, record{id: uuid.New()}
	source := &fakeSource{}
	source.set(a, b)
	p := newTestPool(t, source)
	require.NoError(t, p.Sync(t.Context()))
	gone, _ := p.Get(b.id)

	source.set(a)
	require.NoError(t, p.Sync(t.Context()))

	_, ok := p.Get(b.id)
	assert.False(t, ok)
	assert.Equal(t, int32(1), gone.closes.Load())
	_, ok = p.Get(a.id)
	assert.True(t, ok)
}

func TestPoolSyncKeepsEveryClusterWhenTheListFails(t *testing.T) {
	t.Parallel()

	a := record{id: uuid.New()}
	source := &fakeSource{}
	source.set(a)
	p := newTestPool(t, source)
	require.NoError(t, p.Sync(t.Context()))
	kept, _ := p.Get(a.id)

	listErr := errors.New("registry unavailable")
	source.fail(listErr)
	require.ErrorIs(t, p.Sync(t.Context()), listErr)

	still, ok := p.Get(a.id)
	require.True(t, ok)
	assert.Same(t, kept, still)
	assert.Zero(t, kept.closes.Load())
}

func TestPoolSyncRetriesAClusterThatFailedToBuild(t *testing.T) {
	t.Parallel()

	a := record{id: uuid.New()}
	source := &fakeSource{}
	source.set(a)
	var failBuild atomic.Bool
	failBuild.Store(true)
	source.build = func(_ context.Context, r record) (*fakeCluster, error) {
		if failBuild.Load() {
			return nil, errors.New("build failed")
		}

		return &fakeCluster{record: r}, nil
	}
	p := newTestPool(t, source)

	require.NoError(t, p.Sync(t.Context()))
	_, ok := p.Get(a.id)
	require.False(t, ok)

	failBuild.Store(false)
	require.NoError(t, p.Sync(t.Context()))
	_, ok = p.Get(a.id)
	assert.True(t, ok)
}

func TestPoolCloseClosesEveryCluster(t *testing.T) {
	t.Parallel()

	a, b := record{id: uuid.New()}, record{id: uuid.New()}
	source := &fakeSource{}
	source.set(a, b)
	p := New(source.source())
	require.NoError(t, p.Sync(t.Context()))

	p.Close(t.Context())

	for _, c := range source.built {
		assert.Equal(t, int32(1), c.closes.Load())
	}
}

func TestPoolRejectsAddAndStartAfterClose(t *testing.T) {
	t.Parallel()

	p := New((&fakeSource{}).source())
	p.Close(t.Context())
	c := &fakeCluster{}

	require.ErrorIs(t, p.Add(t.Context(), uuid.New(), c), ErrClosed)
	assert.False(t, p.Start(t.Context(), 1, 1, false, nil))
	assert.Empty(t, p.Items())
	assert.Zero(t, c.starts.Load())
}

func TestPoolRejectsAClusterBuiltWhileThePoolClosed(t *testing.T) {
	t.Parallel()

	buildEntered := make(chan struct{})
	releaseBuild := make(chan struct{})
	built := &fakeCluster{}
	source := &fakeSource{build: func(context.Context, record) (*fakeCluster, error) {
		close(buildEntered)
		<-releaseBuild

		return built, nil
	}}
	source.set(record{id: uuid.New()})
	p := New(source.source())
	syncDone := make(chan error, 1)
	go func() { syncDone <- p.Sync(t.Context()) }()

	<-buildEntered
	p.Close(t.Context())
	close(releaseBuild)

	require.NoError(t, <-syncDone)
	assert.Empty(t, p.Items())
	assert.Zero(t, built.starts.Load())
	assert.False(t, p.Start(t.Context(), 1, 1, false, nil))
}

func TestPoolAddReplacesAndStartsTheCluster(t *testing.T) {
	t.Parallel()

	p := newTestPool(t, &fakeSource{})
	id := uuid.New()
	first, second := &fakeCluster{}, &fakeCluster{}

	require.NoError(t, p.Add(t.Context(), id, first))
	require.NoError(t, p.Add(t.Context(), id, second))

	got, ok := p.Get(id)
	require.True(t, ok)
	assert.Same(t, second, got)
	assert.Equal(t, int32(1), second.starts.Load())
}

func TestNewStaticHoldsTheClustersWithoutStartingThem(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	c := &fakeCluster{}
	p := NewStatic[record](map[uuid.UUID]*fakeCluster{id: c})

	got, ok := p.Get(id)
	require.True(t, ok)
	assert.Same(t, c, got)
	assert.Zero(t, c.starts.Load())
}

func TestPoolStartRunsOnStartUnderTheLockWhenItStarts(t *testing.T) {
	t.Parallel()

	p := newTestPool(t, &fakeSource{})
	calls := 0
	lockHeld := false

	started := p.Start(t.Context(), time.Hour, time.Hour, false, func() {
		calls++
		lockHeld = !p.mu.TryLock()
		if !lockHeld {
			p.mu.Unlock()
		}
	})

	require.True(t, started)
	assert.Equal(t, 1, calls)
	assert.True(t, lockHeld)
}

func TestPoolStartNeverRunsOnStartAfterClose(t *testing.T) {
	t.Parallel()

	p := New((&fakeSource{}).source())
	p.Close(t.Context())
	calls := 0

	started := p.Start(t.Context(), time.Hour, time.Hour, false, func() { calls++ })

	assert.False(t, started)
	assert.Zero(t, calls)
}
