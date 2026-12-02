package instances

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
	"github.com/e2b-dev/infra/packages/shared/pkg/synchronization"
)

// Member is what a Set keeps. *Instance satisfies it, and so does any type
// embedding one.
type Member interface {
	WorkloadID() string
	GetNodeID() string
	GetInfo() Info
	Sync(ctx context.Context) error
	Close() error
}

// CreateFunc builds a member for a discovered instance. It returns an error
// when the member cannot be used, and the instance is retried next round.
type CreateFunc[T Member] func(ctx context.Context, sd servicediscovery.Instance) (T, error)

// Set is the instances of one cluster, kept in step with a discovery source.
// It is keyed by WorkloadID.
type Set[T Member] struct {
	clusterID uuid.UUID
	discovery servicediscovery.Discoverer
	create    CreateFunc[T]
	onInsert  func()

	items *smap.Map[T]
	sync  *synchronization.Synchronize[servicediscovery.Instance, T]

	// mu makes an insert atomic against Close, so no member is added after
	// Close listed the members it closes.
	mu     sync.Mutex
	closed bool
}

// NewSet returns an empty set. onInsert, when not nil, runs after each
// member is added.
func NewSet[T Member](clusterID uuid.UUID, discovery servicediscovery.Discoverer, create CreateFunc[T], onInsert func()) *Set[T] {
	s := &Set[T]{
		clusterID: clusterID,
		discovery: discovery,
		create:    create,
		onInsert:  onInsert,
		items:     smap.New[T](),
	}
	s.sync = synchronization.NewSynchronize("cluster-instances", "Cluster instances", setStore[T]{s})

	return s
}

// Start runs the sync loop in the background until Close.
func (s *Set[T]) Start(ctx context.Context, interval, timeout time.Duration, runInitialSync bool) {
	go s.sync.Start(ctx, interval, timeout, runInitialSync)
}

// Sync runs one sync round now.
func (s *Set[T]) Sync(ctx context.Context) error {
	return s.sync.Sync(ctx)
}

// Synced reports whether a sync round has finished.
func (s *Set[T]) Synced() bool {
	return s.sync.Synced()
}

// Close stops the sync loop and closes every member, waiting for all of them.
func (s *Set[T]) Close(ctx context.Context) {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()

	s.sync.Close()

	wg := sync.WaitGroup{}
	for _, instance := range s.items.Items() {
		wg.Go(func() {
			if closeErr := instance.Close(); closeErr != nil {
				logger.L().Error(ctx, "Failed to close cluster instance during cluster closing",
					zap.Error(closeErr),
					logger.WithClusterID(s.clusterID),
					logger.WithNodeID(instance.GetNodeID()),
				)
			}
		})
	}

	wg.Wait()
}

// Items returns a snapshot of the members, keyed by WorkloadID.
func (s *Set[T]) Items() map[string]T {
	return s.items.Items()
}

func (s *Set[T]) Get(workloadID string) (T, bool) {
	return s.items.Get(workloadID)
}

type setStore[T Member] struct {
	*Set[T]
}

func (d setStore[T]) SourceList(ctx context.Context) ([]servicediscovery.Instance, error) {
	items, err := d.discovery.ListInstances(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster instances from service discovery: %w", err)
	}

	return items, nil
}

func (d setStore[T]) SourceExists(_ context.Context, s []servicediscovery.Instance, p T) bool {
	for _, item := range s {
		if item.WorkloadID == p.WorkloadID() {
			return true
		}
	}

	return false
}

func (d setStore[T]) PoolList(_ context.Context) []T {
	mapped := make([]T, 0)
	for _, item := range d.items.Items() {
		mapped = append(mapped, item)
	}

	return mapped
}

// Keyed on the same identity SourceExists compares, so a process that restarts
// on a machine already in the pool is replaced rather than skipped.
func (d setStore[T]) PoolExists(_ context.Context, s servicediscovery.Instance) bool {
	_, found := d.items.Get(s.WorkloadID)

	return found
}

func (d setStore[T]) PoolInsert(ctx context.Context, item servicediscovery.Instance) {
	logger.L().Info(ctx, "Adding instance into cluster pool",
		logger.WithClusterID(d.clusterID),
		logger.WithNodeID(item.NodeID),
	)

	instance, err := d.create(ctx, item)
	if err != nil {
		logger.L().Error(ctx, "Failed to create cluster instance during pool insert",
			zap.Error(err),
			logger.WithClusterID(d.clusterID),
			logger.WithNodeID(item.NodeID),
		)

		return
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		if closeErr := instance.Close(); closeErr != nil {
			logger.L().Error(ctx, "Failed to close cluster instance created during cluster closing",
				zap.Error(closeErr),
				logger.WithClusterID(d.clusterID),
				logger.WithNodeID(item.NodeID),
			)
		}

		return
	}
	d.items.Insert(item.WorkloadID, instance)
	d.mu.Unlock()

	if d.onInsert != nil {
		d.onInsert()
	}
}

func (d setStore[T]) PoolUpdate(ctx context.Context, instance T) {
	err := instance.Sync(ctx)
	if err != nil {
		info := instance.GetInfo()
		logger.L().Error(ctx, "Failed to sync cluster instance",
			zap.Error(err),
			logger.WithClusterID(d.clusterID),
			logger.WithNodeID(instance.GetNodeID()),
			logger.WithServiceInstanceID(info.ServiceInstanceID),
		)
	}
}

func (d setStore[T]) PoolRemove(ctx context.Context, instance T) {
	info := instance.GetInfo()
	logger.L().Info(ctx, "Removing instance from cluster pool",
		logger.WithClusterID(d.clusterID),
		logger.WithNodeID(instance.GetNodeID()),
		logger.WithServiceInstanceID(info.ServiceInstanceID),
	)

	if closeErr := instance.Close(); closeErr != nil {
		logger.L().Error(ctx, "Failed to close cluster instance after sync failure",
			zap.Error(closeErr),
			logger.WithClusterID(d.clusterID),
			logger.WithNodeID(instance.GetNodeID()),
			logger.WithServiceInstanceID(info.ServiceInstanceID),
		)
	}

	d.items.Remove(instance.WorkloadID())
}
