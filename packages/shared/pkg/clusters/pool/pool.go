package pool

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
	"github.com/e2b-dev/infra/packages/shared/pkg/synchronization"
)

// ErrClosed is returned by Add once the pool is closed.
var ErrClosed = errors.New("clusters pool is closed")

// Cluster is what a Pool keeps.
type Cluster interface {
	Start(ctx context.Context)
	Close(ctx context.Context) error
}

// Source describes the clusters a Pool keeps in step with.
type Source[R any, C Cluster] struct {
	// List returns a record for every current cluster. On error the pool keeps
	// the clusters it has.
	List func(ctx context.Context) ([]R, error)
	ID   func(record R) uuid.UUID
	// Unchanged reports whether cluster still serves record. A changed
	// cluster is replaced by one built from its current record.
	Unchanged func(record R, cluster C) bool
	// Build returns a cluster that is not started yet.
	Build func(ctx context.Context, record R) (C, error)
	// PrepareReplacement, when set, runs on a built replacement before it
	// takes the place of a changed cluster. On error the changed cluster
	// stays until a later round, and the replacement is closed.
	PrepareReplacement func(ctx context.Context, replacement C) error
}

// Pool is a set of clusters, keyed by cluster ID, kept in step with a Source.
type Pool[R any, C Cluster] struct {
	source Source[R, C]

	// mu makes Add and Start atomic against Close, so no cluster starts or
	// becomes visible, and no loop starts, after Close began.
	mu         sync.Mutex
	closed     bool
	cancelLoop context.CancelFunc

	items *smap.Map[entry[C]]
	sync  *synchronization.Synchronize[R, entry[C]]
}

type entry[C Cluster] struct {
	id      uuid.UUID
	cluster C
}

// New returns an empty pool. Its clusters run until Close.
func New[R any, C Cluster](source Source[R, C]) *Pool[R, C] {
	p := &Pool[R, C]{
		source: source,
		items:  smap.New[entry[C]](),
	}
	p.sync = synchronization.NewSynchronize("clusters-pool", "Clusters pool", poolStore[R, C]{p})

	return p
}

// NewStatic returns a pool holding clusters. It never lists, builds or starts
// a cluster.
func NewStatic[R any, C Cluster](clusters map[uuid.UUID]C) *Pool[R, C] {
	p := New(Source[R, C]{})
	for id, cluster := range clusters {
		p.items.Insert(id.String(), entry[C]{id: id, cluster: cluster})
	}

	return p
}

// Add inserts cluster under id, replacing any cluster there, and starts it.
// It returns ErrClosed once the pool is closed; the caller then still owns
// cluster. The cluster runs until Close, not until ctx is cancelled.
func (p *Pool[R, C]) Add(ctx context.Context, id uuid.UUID, cluster C) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrClosed
	}

	// Inserted before it starts, so whatever the cluster reports from its
	// first round finds it in the pool.
	p.items.Insert(id.String(), entry[C]{id: id, cluster: cluster})
	cluster.Start(context.WithoutCancel(ctx))

	return nil
}

// Start runs the sync loop in the background until Close. It reports false
// when the pool is closed or already started. onStart, when not nil, runs
// after the loop starts and before Close can begin; it must not call the pool.
func (p *Pool[R, C]) Start(ctx context.Context, interval, timeout time.Duration, runInitialSync bool, onStart func()) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed || p.cancelLoop != nil {
		return false
	}

	ctx, p.cancelLoop = context.WithCancel(ctx)
	go p.sync.Start(ctx, interval, timeout, runInitialSync)
	if onStart != nil {
		onStart()
	}

	return true
}

// Sync runs one sync round now.
func (p *Pool[R, C]) Sync(ctx context.Context) error {
	return p.sync.Sync(ctx)
}

// Synced reports whether a sync round has finished. A static pool never syncs.
func (p *Pool[R, C]) Synced() bool {
	return p.sync.Synced()
}

func (p *Pool[R, C]) Get(id uuid.UUID) (C, bool) {
	item, ok := p.items.Get(id.String())

	return item.cluster, ok
}

// Items returns a snapshot of the clusters, keyed by cluster ID.
func (p *Pool[R, C]) Items() map[string]C {
	items := p.items.Items()
	clusters := make(map[string]C, len(items))
	for key, item := range items {
		clusters[key] = item.cluster
	}

	return clusters
}

// Close stops the sync loop and closes every cluster, waiting for all of them.
func (p *Pool[R, C]) Close(ctx context.Context) {
	p.mu.Lock()
	p.closed = true
	if p.cancelLoop != nil {
		p.cancelLoop()
	}
	p.mu.Unlock()
	p.sync.Close()

	wg := &sync.WaitGroup{}
	for _, item := range p.items.Items() {
		wg.Go(func() {
			logger.L().Info(ctx, "Closing cluster", logger.WithClusterID(item.id))
			err := item.cluster.Close(ctx)
			if err != nil {
				logger.L().Error(ctx, "Error closing cluster", zap.Error(err), logger.WithClusterID(item.id))
			}
		})
	}
	wg.Wait()
}

func (p *Pool[R, C]) find(records []R, id uuid.UUID) (R, bool) {
	for _, record := range records {
		if p.source.ID(record) == id {
			return record, true
		}
	}

	var zero R

	return zero, false
}

type poolStore[R any, C Cluster] struct {
	*Pool[R, C]
}

func (s poolStore[R, C]) SourceList(ctx context.Context) ([]R, error) {
	return s.source.List(ctx)
}

func (s poolStore[R, C]) SourceExists(_ context.Context, records []R, item entry[C]) bool {
	record, ok := s.find(records, item.id)

	return ok && s.source.Unchanged(record, item.cluster)
}

func (s poolStore[R, C]) PoolList(_ context.Context) []entry[C] {
	items := make([]entry[C], 0)
	for _, item := range s.items.Items() {
		items = append(items, item)
	}

	return items
}

func (s poolStore[R, C]) PoolExists(_ context.Context, record R) bool {
	_, found := s.items.Get(s.source.ID(record).String())

	return found
}

func (s poolStore[R, C]) PoolInsert(ctx context.Context, record R) {
	id := s.source.ID(record)
	logger.L().Info(ctx, "Initializing newly discovered cluster", logger.WithClusterID(id))

	cluster, err := s.source.Build(ctx, record)
	if err != nil {
		logger.L().Error(ctx, "Initializing cluster failed", zap.Error(err), logger.WithClusterID(id))

		return
	}

	if err := s.Add(ctx, id, cluster); err != nil {
		logger.L().Info(ctx, "Skipped cluster initialization during shutdown", zap.Error(err), logger.WithClusterID(id))
		s.closeRejected(ctx, id, cluster)

		return
	}

	logger.L().Info(ctx, "Cluster initialized successfully", logger.WithClusterID(id))
}

// closeRejected closes a cluster that was built but refused by Add, which
// leaves it with the caller.
func (s poolStore[R, C]) closeRejected(ctx context.Context, id uuid.UUID, cluster C) {
	if err := cluster.Close(ctx); err != nil {
		logger.L().Error(ctx, "Error closing a cluster refused during shutdown", zap.Error(err), logger.WithClusterID(id))
	}
}

func (s poolStore[R, C]) PoolUpdate(context.Context, entry[C]) {}

// PoolReplace starts the replacement of a changed cluster and swaps it in
// before it closes the old one, so Get finds the cluster throughout the move.
func (s poolStore[R, C]) PoolReplace(ctx context.Context, records []R, old entry[C]) bool {
	record, ok := s.find(records, old.id)
	if !ok {
		return false
	}

	replacement, err := s.source.Build(ctx, record)
	if err != nil {
		logger.L().Error(ctx, "Initializing changed cluster failed", zap.Error(err), logger.WithClusterID(old.id))

		return false
	}
	if s.source.PrepareReplacement != nil {
		if err := s.source.PrepareReplacement(ctx, replacement); err != nil {
			logger.L().Warn(ctx, "Keeping changed cluster until its replacement is ready", zap.Error(err), logger.WithClusterID(old.id))
			if err := replacement.Close(ctx); err != nil {
				logger.L().Error(ctx, "Error closing an unready replacement cluster", zap.Error(err), logger.WithClusterID(old.id))
			}

			return true
		}
	}
	if err := s.Add(ctx, old.id, replacement); err != nil {
		logger.L().Info(ctx, "Skipped changed cluster replacement during shutdown", zap.Error(err), logger.WithClusterID(old.id))
		s.closeRejected(ctx, old.id, replacement)

		return false
	}
	if err := old.cluster.Close(ctx); err != nil {
		logger.L().Error(ctx, "Error closing replaced cluster", zap.Error(err), logger.WithClusterID(old.id))
	}
	logger.L().Info(ctx, "Replaced changed cluster", logger.WithClusterID(old.id))

	return true
}

func (s poolStore[R, C]) PoolRemove(ctx context.Context, item entry[C]) {
	logger.L().Info(ctx, "Removing cluster from pool", logger.WithClusterID(item.id))

	err := item.cluster.Close(ctx)
	if err != nil {
		logger.L().Error(ctx, "Error during removing cluster from pool", zap.Error(err), logger.WithClusterID(item.id))
	}

	s.items.Remove(item.id.String())
}
