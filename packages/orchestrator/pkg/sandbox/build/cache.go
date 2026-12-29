//go:build linux

package build

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jellydator/ttlcache/v3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/units"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var (
	fallbackDiffSize = units.MBToBytes(100)

	meter                   = otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build")
	residenceDurationMetric = utils.Must(meter.Int64Histogram("orchestrator.build.cache.residence_duration",
		metric.WithDescription("How long a diff was kept in the local build cache before eviction"),
		metric.WithUnit("s")))
	pressureReleaseMetric = utils.Must(meter.Int64Counter("orchestrator.build.cache.pressure_release",
		metric.WithDescription("Pinned builds disk-pressure eviction considered asking their holders to let go of, by outcome")))
)

type deleteDiff struct {
	size      int64
	cancel    chan struct{}
	closeOnce sync.Once
}

type DiffStore struct {
	cachePath string
	cache     *ttlcache.Cache[DiffStoreKey, Diff]
	initGroup singleflight.Group
	cancel    func()
	config    cfg.Config
	flags     *featureflags.Client

	// pdSizes is used to keep track of the diff sizes
	// that are scheduled for deletion, as this won't show up in the disk usage.
	pdSizes map[DiffStoreKey]*deleteDiff
	pdMu    sync.RWMutex
	pdDelay time.Duration

	insertionTimes sync.Map // map[DiffStoreKey]time.Time — tracks when each diff was cached

	// pins records the Pin calls per key; a pinned entry is skipped by
	// disk-pressure eviction, and one pinned by a holder does not expire
	// either. Used to protect a diff whose
	// Close would tear down state another live entry depends on — e.g. the
	// memfile diff whose DedupedMemfdCache is also serving an in-flight
	// provisional resume, or a build an external page server reads through
	// descriptors it holds.
	pinsMu sync.Mutex
	pins   map[DiffStoreKey]*pin
	// ttl is the entries' TTL, which touchPinned refreshes for the keys a
	// holder pins.
	ttl time.Duration
	// holderTimeout bounds one holder's answer to ReleaseBuild, and
	// releaseBudget the holders' answers of one eviction round together:
	// the round runs on the store's only eviction goroutine, and what a
	// holder waits on is another process.
	holderTimeout time.Duration
	releaseBudget time.Duration
}

// The bounds on asking holders to release pinned builds, see DiffStore.
const (
	defaultHolderTimeout = 15 * time.Second
	defaultReleaseBudget = 30 * time.Second
)

func NewDiffStore(
	config cfg.Config,
	flags *featureflags.Client,
	cachePath string,
	ttl, delay time.Duration,
) (*DiffStore, error) {
	err := os.MkdirAll(cachePath, 0o755)
	if err != nil {
		return nil, fmt.Errorf("failed to create cache directory: %w", err)
	}

	cache := ttlcache.New(
		ttlcache.WithTTL[DiffStoreKey, Diff](ttl),
	)

	ds := &DiffStore{
		cachePath: cachePath,
		cache:     cache,
		cancel:    func() {},
		config:    config,
		flags:     flags,
		pdSizes:   make(map[DiffStoreKey]*deleteDiff),
		pdDelay:   delay,
		pins:      make(map[DiffStoreKey]*pin),
		ttl:       ttl,

		holderTimeout: defaultHolderTimeout,
		releaseBudget: defaultReleaseBudget,
	}

	cache.OnEviction(func(ctx context.Context, _ ttlcache.EvictionReason, item *ttlcache.Item[DiffStoreKey, Diff]) {
		if insertedAt, ok := ds.insertionTimes.LoadAndDelete(item.Key()); ok {
			duration := time.Since(insertedAt.(time.Time))
			residenceDurationMetric.Record(ctx, int64(duration.Seconds()))
		}

		buildData := item.Value()

		// buildData will be deleted by calling buildData.Close()
		defer ds.resetDelete(item.Key())

		// A deferred diff whose background seal hasn't resolved would block Close()
		// on the reflink; close it off the eviction goroutine so this callback
		// isn't stalled. Bounded (the seal always resolves) and only reachable if
		// the TTL is shortened below the seal time — the disk-pressure eviction
		// path already skips unsealed diffs (see deferredDiff.sealed()).
		if dd, ok := buildData.(*deferredDiff); ok && !dd.sealed() {
			logCtx := context.WithoutCancel(ctx)
			go func() {
				if closeErr := dd.Close(); closeErr != nil {
					logger.L().Warn(logCtx, "failed to close unsealed deferred diff", zap.Any("item_key", item.Key()), zap.Error(closeErr))
				}
			}()

			return
		}

		if closeErr := buildData.Close(); closeErr != nil {
			logger.L().Warn(ctx, "failed to cleanup build data cache for item", zap.Any("item_key", item.Key()), zap.Error(closeErr))
		}
	})

	return ds, nil
}

type DiffStoreKey string

func GetDiffStoreKey(buildID string, diffType DiffType) DiffStoreKey {
	return DiffStoreKey(buildID + "/" + string(diffType))
}

func (s *DiffStore) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	go s.cache.Start()
	go s.startDiskSpaceEviction(ctx, s.config, s.flags)
	go s.touchPinned(ctx)
}

// touchPinned keeps the entries a holder pins from expiring: a Get on
// ttlcache extends the entry's TTL atomically, where re-setting its TTL
// would race the expiry (an entry evicted and closed between a read and a
// re-insert would come back closed). Four touches per TTL leave margin for
// a late tick.
//
// Only pins with a holder: a page server reads the file through descriptors
// for as long as it lives, and can be asked to let go. A pin without a
// holder still expires, as it always has. Its expiry is what ends a
// provisional dedup that never settles: the entry closes, the close cancels
// the compare, and the wait that lifts the pin returns. Nothing else would,
// since such a pin has nobody to ask. While a holder pins the same entry it
// does not expire either: a page server is reading its file, and closing
// the entry under it is the worse outcome. The expiry is back when the last
// holder lets go.
func (s *DiffStore) touchPinned(ctx context.Context) {
	ticker := time.NewTicker(max(s.ttl/4, time.Second))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s.touchHeld(ctx)
	}
}

// touchHeld refreshes the TTL of every entry a holder pins, least recently
// used first. A Get also moves the entry to the front of the cache's order,
// which is the order the store picks a pinned build to release in; touching them
// oldest first leaves them in the order they were in, so a refresh does not
// make a build that is asked for all the time look like the oldest.
func (s *DiffStore) touchHeld(ctx context.Context) {
	// The same guard deleteOldestFromCache has around this walk.
	defer func() {
		if r := recover(); r != nil {
			logger.L().Error(ctx, "recovered from panic while refreshing pinned builds", zap.Any("panic", r))
		}
	}()
	s.pinsMu.Lock()
	held := make(map[DiffStoreKey]struct{}, len(s.pins))
	for key, p := range s.pins {
		if len(p.holders) > 0 {
			held[key] = struct{}{}
		}
	}
	s.pinsMu.Unlock()
	if len(held) == 0 {
		return
	}
	keys := make([]DiffStoreKey, 0, len(held))
	s.cache.RangeBackwards(func(item *ttlcache.Item[DiffStoreKey, Diff]) bool {
		if _, ok := held[item.Key()]; ok {
			keys = append(keys, item.Key())
		}

		return true
	})
	for _, key := range keys {
		s.cache.Get(key)
	}
}

func (s *DiffStore) Close() {
	s.cancel()
	s.cache.Stop()
}

// Get returns the cached Diff for key, refreshing TTL and cancelling any
// pending eviction. Returns (nil, false) if the key isn't present.
func (s *DiffStore) Get(key DiffStoreKey) (Diff, bool) {
	s.resetDelete(key)
	item := s.cache.Get(key)
	if item == nil {
		return nil, false
	}

	return item.Value(), true
}

// GetOrCreate returns the cached Diff for key, or calls create inside a
// singleflight to construct + cache a new one. The create closure is invoked
// at most once per key across concurrent callers; on success the returned Diff
// is cached and its insertion time recorded.
func (s *DiffStore) GetOrCreate(ctx context.Context, key DiffStoreKey, create func(context.Context) (Diff, error)) (Diff, error) {
	s.resetDelete(key)

	if item := s.cache.Get(key); item != nil {
		return item.Value(), nil
	}

	v, err, _ := s.initGroup.Do(string(key), func() (any, error) {
		// Double-check: another goroutine may have cached it while we waited.
		if item := s.cache.Get(key); item != nil {
			return item.Value(), nil
		}

		insertTime := time.Now()

		diff, err := create(ctx)
		if err != nil {
			return nil, err
		}

		s.cache.Set(key, diff, ttlcache.DefaultTTL)
		s.insertionTimes.Store(diff.CacheKey(), insertTime)

		return diff, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create diff: %w", err)
	}

	return v.(Diff), nil
}

func (s *DiffStore) Add(d Diff) {
	s.resetDelete(d.CacheKey())
	s.cache.Set(d.CacheKey(), d, ttlcache.DefaultTTL)
	s.insertionTimes.LoadOrStore(d.CacheKey(), time.Now())
}

func (s *DiffStore) Has(d Diff) bool {
	return s.cache.Has(d.CacheKey())
}

// Lookup returns the cached Diff for the given key without initialising a new one.
// Returns (nil, false) if the key is not present in the cache.
func (s *DiffStore) Lookup(key DiffStoreKey) (Diff, bool) {
	item := s.cache.Get(key)
	if item == nil {
		return nil, false
	}

	return item.Value(), true
}

func (s *DiffStore) startDiskSpaceEviction(
	ctx context.Context,
	config cfg.Config,
	flags *featureflags.Client,
) {
	services := cfg.GetServices(config)

	getDelay := func(fast bool) time.Duration {
		if fast {
			return time.Microsecond
		}

		return time.Second
	}

	timer := time.NewTimer(getDelay(false))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			dUsed, dTotal, err := diskUsage(s.cachePath)
			if err != nil {
				logger.L().Error(ctx, "failed to get disk usage", zap.Error(err))
				timer.Reset(getDelay(false))

				continue
			}

			pUsed := s.getPendingDeletesSize()
			used := int64(dUsed) - pUsed
			percentage := float64(used) / float64(dTotal) * 100

			threshold := evictionThreshold(ctx, flags, services)

			if percentage <= float64(threshold) {
				timer.Reset(getDelay(false))

				continue
			}

			succ, err := s.deleteOldestFromCache(ctx)
			if err != nil {
				logger.L().Error(ctx, "failed to delete oldest item from cache", zap.Error(err))
				timer.Reset(getDelay(false))

				continue
			}

			// Item evicted, reset timer to fast check
			timer.Reset(getDelay(succ))
		}
	}
}

// evictionThreshold returns the maximum allowed disk usage percentage for the
// build cache. When multiple services (template manager, orchestrator) are
// defined, the lowest of their configured thresholds wins to ensure none of
// the set limits is exceeded. Flag evaluation already falls back per service
// inside IntFlag, so the flag fallback is only used directly when no services
// are configured; a flag value above the fallback is honored.
func evictionThreshold(ctx context.Context, flags *featureflags.Client, services cfg.Services) int {
	if len(services) == 0 {
		return featureflags.BuildCacheMaxUsagePercentage.Fallback()
	}

	threshold := math.MaxInt
	for _, svc := range services {
		st := flags.IntFlag(ctx, featureflags.BuildCacheMaxUsagePercentage, featureflags.ServiceContext(string(svc)))
		if st < threshold {
			threshold = st
		}
	}

	return threshold
}

func (s *DiffStore) getPendingDeletesSize() int64 {
	s.pdMu.RLock()
	defer s.pdMu.RUnlock()

	var pendingSize int64
	for _, value := range s.pdSizes {
		pendingSize += value.size
	}

	return pendingSize
}

// deleteOldestFromCache deletes the oldest item (smallest TTL) from the cache.
// ttlcache has items in order by TTL
func (s *DiffStore) deleteOldestFromCache(ctx context.Context) (suc bool, e error) {
	defer func() {
		// Because of bug in ttlcache RangeBackwards method, we need to handle potential panic until it gets fixed
		if r := recover(); r != nil {
			e = fmt.Errorf("recovered from panic in deleteOldestFromCache: %v", r)
			suc = false

			logger.L().Error(ctx, "recovered from panic in deleteOldestFromCache", zap.Error(e))
		}
	}()

	success := false
	s.cache.RangeBackwards(func(item *ttlcache.Item[DiffStoreKey, Diff]) bool {
		isDeleted := s.isBeingDeleted(item.Key())
		if isDeleted {
			return true
		}

		// Skip pinned entries (e.g. a memfile diff still backing an in-flight
		// provisional resume); closing them would tear down shared state.
		if s.isPinned(item.Key()) {
			return true
		}

		// Skip a deferred diff whose background rootfs seal hasn't resolved yet:
		// FileSize below would block on the seal (stalling the sole eviction
		// goroutine), and a fresh, still-sealing snapshot is exactly what a
		// just-resumed peer needs. It becomes evictable once the seal resolves.
		if dd, ok := item.Value().(*deferredDiff); ok && !dd.sealed() {
			return true
		}

		sfSize, err := item.Value().FileSize(ctx)
		if err != nil {
			logger.L().Warn(ctx, "failed to get size of deleted item from cache", zap.Error(err))
			sfSize = fallbackDiffSize
		}

		s.scheduleDelete(ctx, item.Key(), sfSize)

		success = true

		return false
	})
	if !success {
		success = s.releasePinned(ctx)
	}

	return success, e
}

// releasePinned is the eviction scan's last resort when every entry is
// pinned: it asks the holders of the pinned build that was asked for least
// recently to let go of it, and evicts it once they all have. What counts
// as use is what reaches the store: a layout, a request for a chunk that
// was missing, a reopen. A page server's reads of chunks it already has go
// through its descriptors and are not seen here. A pin keeps a running sandbox's builds
// on disk, and evicting one under its page server would free nothing
// anyway: the server holds the file's descriptors and an unlinked file
// keeps its blocks until the last one closes. So the holders are asked
// first, outside every lock the store has, since a holder's answer waits on
// its handler. A holder that refuses, or a pin taken without a holder,
// keeps the build this round and the next-oldest is tried; a pin that
// lands while the holders answer (the handler asking for the build again)
// keeps it too. Reports whether an eviction was scheduled.
func (s *DiffStore) releasePinned(ctx context.Context) bool {
	type candidate struct {
		key  DiffStoreKey
		diff Diff
	}
	var candidates []candidate
	s.cache.RangeBackwards(func(item *ttlcache.Item[DiffStoreKey, Diff]) bool {
		if s.isBeingDeleted(item.Key()) || !s.isPinned(item.Key()) {
			return true
		}
		if dd, ok := item.Value().(*deferredDiff); ok && !dd.sealed() {
			return true
		}
		candidates = append(candidates, candidate{key: item.Key(), diff: item.Value()})

		return true
	})
	// One round asks for at most releaseBudget in all, and each holder for
	// at most holderTimeout: holders that sit on their answers must not
	// keep the eviction from its next round, or from the unpinned entries
	// that appear meanwhile.
	roundCtx, cancelRound := context.WithTimeout(ctx, s.releaseBudget)
	defer cancelRound()
	for _, c := range candidates {
		if roundCtx.Err() != nil {
			break
		}
		holders, fixed := s.holdersOf(c.key)
		if fixed > 0 || len(holders) == 0 {
			continue
		}
		// A build goes only when every holder lets go, and a holder that
		// lets go pays for it: its page server closes the file and takes
		// the build back on its next fault. So nobody is asked while one
		// holder already knows it would refuse. What this cannot see is a
		// holder that changes its mind between the check and the ask, or
		// whose page server refuses or does not answer: the holders asked
		// before it have let go by then, and get the build back on demand.
		if slices.ContainsFunc(holders, func(h PinHolder) bool { return !h.CanRelease(c.key) }) {
			pressureReleaseMetric.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "not_asked")))

			continue
		}
		refused := false
		for _, h := range holders {
			holderCtx, cancelHolder := context.WithTimeout(roundCtx, s.holderTimeout)
			err := h.ReleaseBuild(holderCtx, c.key)
			cancelHolder()
			if err != nil {
				logger.L().Warn(ctx, "a holder kept a pinned build under disk pressure", zap.String("key", string(c.key)), zap.Error(err))
				refused = true

				break
			}
		}
		if refused || s.isPinned(c.key) {
			pressureReleaseMetric.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "kept")))

			continue
		}
		size, err := c.diff.FileSize(ctx)
		if err != nil {
			logger.L().Warn(ctx, "failed to get size of released item from cache", zap.Error(err))
			size = fallbackDiffSize
		}
		logger.L().Info(ctx, "pinned build released by its holders under disk pressure", zap.String("key", string(c.key)), zap.Int64("size", size))
		pressureReleaseMetric.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", "released")))
		s.scheduleDelete(ctx, c.key, size)

		return true
	}

	return false
}

// holdersOf is a key's holders and its count of pins without one.
func (s *DiffStore) holdersOf(key DiffStoreKey) ([]PinHolder, int) {
	s.pinsMu.Lock()
	defer s.pinsMu.Unlock()
	p := s.pins[key]
	if p == nil {
		return nil, 0
	}

	return slices.Clone(p.holders), p.fixed
}

func (s *DiffStore) resetDelete(key DiffStoreKey) {
	s.pdMu.Lock()
	defer s.pdMu.Unlock()

	dDiff, f := s.pdSizes[key]
	if !f {
		return
	}

	dDiff.closeOnce.Do(func() {
		close(dDiff.cancel)
	})
	delete(s.pdSizes, key)
}

func (s *DiffStore) isBeingDeleted(key DiffStoreKey) bool {
	s.pdMu.RLock()
	defer s.pdMu.RUnlock()

	_, f := s.pdSizes[key]

	return f
}

// PinHolder is who holds a pin on a build and can be asked to let go of it:
// an external page server's plane, which drops the descriptors it handed
// the handler and lifts its pins. Holders are compared by identity to pair
// an Unpin with its Pin, so a holder is a pointer.
type PinHolder interface {
	// ReleaseBuild asks the holder to stop using the build and to Unpin it;
	// a nil return promises both. An error keeps the build pinned. The
	// context carries the store's bound on the answer; a holder returns
	// when it ends.
	ReleaseBuild(ctx context.Context, key DiffStoreKey) error
	// CanRelease says, without asking its page server anything, whether a
	// ReleaseBuild of the build could succeed now: false when the holder
	// already knows it would refuse (it is exporting or stopping, its
	// handler cannot release, an earlier request is unanswered). The store
	// asks every holder of a build this first and leaves the build alone
	// if one says no, so that a holder that would have agreed does not let
	// go of a build that stays anyway.
	CanRelease(key DiffStoreKey) bool
}

// pin is a key's pins: the holders that can be asked to release it, and the
// count of pins taken without a holder, which nothing can lift but their
// own Unpin.
type pin struct {
	holders []PinHolder
	fixed   int
}

func (p *pin) count() int { return len(p.holders) + p.fixed }

// Pin protects a cached entry from disk-pressure eviction and, when it is
// taken for a holder, from expiry too (touchPinned keeps its TTL fresh).
// Pins count, so two holders of one build release it only when both have;
// pair every Pin with an Unpin of the same holder. A key pinned before it
// is cached is covered from its insertion. A nil holder is a pin nothing
// can ask to release, and one the TTL still applies to.
func (s *DiffStore) Pin(key DiffStoreKey, holder PinHolder) {
	s.pinsMu.Lock()
	p := s.pins[key]
	if p == nil {
		p = &pin{}
		s.pins[key] = p
	}
	if holder == nil {
		p.fixed++
		s.pinsMu.Unlock()

		return
	}
	p.holders = append(p.holders, holder)
	s.pinsMu.Unlock()
	// Outside the lock: the cache has its own, and its walks call back
	// into isPinned.
	s.cache.Get(key)
}

// Unpin lifts one Pin of the holder; with no holder left the entry expires
// as any other, and at zero it evicts as any other. A Pin the holder never
// took is ignored.
func (s *DiffStore) Unpin(key DiffStoreKey, holder PinHolder) {
	s.pinsMu.Lock()
	defer s.pinsMu.Unlock()
	p := s.pins[key]
	if p == nil {
		return
	}
	if holder == nil {
		if p.fixed == 0 {
			return
		}
		p.fixed--
	} else {
		i := slices.Index(p.holders, holder)
		if i < 0 {
			return
		}
		p.holders = slices.Delete(p.holders, i, i+1)
	}
	if p.count() == 0 {
		delete(s.pins, key)
	}
}

func (s *DiffStore) isPinned(key DiffStoreKey) bool {
	s.pinsMu.Lock()
	defer s.pinsMu.Unlock()

	return s.pins[key] != nil
}

func (s *DiffStore) scheduleDelete(ctx context.Context, key DiffStoreKey, dSize int64) {
	s.pdMu.Lock()
	defer s.pdMu.Unlock()

	cancelCh := make(chan struct{})
	s.pdSizes[key] = &deleteDiff{
		size:   dSize,
		cancel: cancelCh,
	}

	// Delay cache (file close/removal) deletion,
	// this is to prevent race conditions with exposed slices,
	// pending data fetching, or data upload
	go (func() {
		select {
		case <-ctx.Done():
		case <-cancelCh:
		case <-time.After(s.pdDelay):
			// The entry may have been pinned after this delete was scheduled: a
			// Pin can race the eviction scan (its isPinned check in
			// deleteOldestFromCache runs just before scheduleDelete). Re-check at
			// fire time — the last point before eviction — since deleting a
			// pinned diff would tear down state an in-flight provisional resume
			// still needs. Clear the pending-delete record so the entry becomes
			// eligible for eviction again once it is unpinned.
			if s.isPinned(key) {
				s.resetDelete(key)

				return
			}
			// An entry that has left the cache has no eviction left to clear
			// the record. Has is also false for an entry that expired and is
			// not swept yet: the delete below is what closes that one.
			if !s.cache.Has(key) {
				s.resetDelete(key)
			}
			s.cache.Delete(key)
		}
	})()
}

func diskUsage(path string) (uint64, uint64, error) {
	var stat unix.Statfs_t
	err := unix.Statfs(path, &stat)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get disk stats for path %s: %w", path, err)
	}

	// Available blocks * size per block = available space in bytes
	free := stat.Bavail * uint64(stat.Bsize)
	total := stat.Blocks * uint64(stat.Bsize)
	used := total - free

	return used, total, nil
}

func (s *DiffStore) RemoveCache() {
	s.cache.DeleteAll()
}

// Forget removes the build's data files from the store and reports whether
// it did: it removes none if one of them is pinned when it looks. The
// eviction callback closes them straight away, without the delay
// scheduleDelete gives an entry that disk pressure picked, so a reader that
// has not pinned yet loses them.
func (s *DiffStore) Forget(buildID uuid.UUID) bool {
	keys := []DiffStoreKey{
		GetDiffStoreKey(buildID.String(), Memfile),
		GetDiffStoreKey(buildID.String(), Rootfs),
	}
	// One hold for both files: between two, a pin can move from one to the
	// other.
	s.pinsMu.Lock()
	pinned := slices.ContainsFunc(keys, func(key DiffStoreKey) bool { return s.pins[key] != nil })
	s.pinsMu.Unlock()
	if pinned {
		return false
	}

	for _, key := range keys {
		s.cache.Delete(key)
	}

	return true
}
