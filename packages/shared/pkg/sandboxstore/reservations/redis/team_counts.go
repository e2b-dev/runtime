package redis

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/jellydator/ttlcache/v3"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	storage_redis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
)

const (
	teamMarkerRefreshInterval  = time.Second
	teamCountCacheTTL          = 50 * time.Millisecond
	teamCountFetchTimeout      = 2 * time.Second
	reconcileWaitTimeout       = 250 * time.Millisecond
	shardedTransitionWindow    = StaleTTL + resultTTL
	teamCountCacheCapacity     = 100_000
	teamCountEntryIdleTTL      = 5 * time.Minute
	defaultMinShardedTeamLimit = 1000
	minUnixMilliTimestamp      = 1_000_000_000_000
)

// Cache hits extend the idle TTL. They must not postpone the next Redis
// check, or a lost marker can hide a busy team's buckets indefinitely.
type teamShardedMarker struct {
	since     time.Time
	checkedAt time.Time
}

type teamCountEntry struct {
	mu              sync.Mutex
	epoch           uint64
	localReserves   uint64
	releaseSeq      uint64
	counts          teamCountsSnapshot
	fetchedAt       time.Time
	inFlight        int64
	overlapping     int64
	shardedInFlight int64
	dirty           bool

	// drainDone is non-nil while a contended refresh pauses new local admissions
	// to let inFlight reserveScript calls complete before taking one quiet count.
	drainDone       chan struct{}
	inFlightZero    chan struct{}
	inFlightChanged chan struct{}
}

type teamCountsSnapshot struct {
	total         int64
	sharded       int64
	running       int64
	legacyPending bool
}

func (s *ReservationStorage) getTeamCountEntry(teamID string) *teamCountEntry {
	item, _ := s.teamCounts.GetOrSetFunc(teamID, func() *teamCountEntry {
		return &teamCountEntry{}
	})

	return item.Value()
}

func parseShardedSince(raw string) time.Time {
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < minUnixMilliTimestamp {
		return time.Time{}
	}

	return time.UnixMilli(ms)
}

func (s *ReservationStorage) isLocallyMarkedSharded(teamID string) bool {
	return s.teamShardedMarked.Get(teamID) != nil
}

func (s *ReservationStorage) ensureTeamShardedUsed(ctx context.Context, teamID string) (time.Time, error) {
	now := time.Now()
	if item := s.teamShardedMarked.Get(teamID); item != nil {
		marker := item.Value()
		if now.Sub(marker.checkedAt) < teamMarkerRefreshInterval {
			return marker.since, nil
		}
	}

	nowMs := strconv.FormatInt(now.UnixMilli(), 10)
	raw, err := storage_redis.RunScript(ctx, s.redisClient, "ensure_sharded_used", ensureShardedUsedScript,
		[]string{teamindex.ShardedUsedKey(teamID)},
		nowMs,
	).Text()
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to mark team sharded_used: %w", err)
	}

	since := parseShardedSince(raw)
	s.teamShardedMarked.Set(teamID, teamShardedMarker{since: since, checkedAt: now}, ttlcache.DefaultTTL)

	return since, nil
}

func (s *ReservationStorage) hasLegacyPending(ctx context.Context, teamID string, limit int) (bool, error) {
	entry, err := s.ensureTeamCountsFresh(ctx, teamID, limit, false)
	if err != nil {
		return false, err
	}

	entry.mu.Lock()
	hasLegacy := entry.counts.legacyPending
	entry.mu.Unlock()

	return hasLegacy, nil
}

func (s *ReservationStorage) markTeamCountsDirty(teamID string) {
	item := s.teamCounts.Get(teamID)
	if item == nil {
		return
	}

	entry := item.Value()
	entry.mu.Lock()
	entry.dirty = true
	entry.releaseSeq++
	entry.mu.Unlock()
}

func (s *ReservationStorage) ensureTeamCountsFresh(ctx context.Context, teamID string, limit int, force bool) (*teamCountEntry, error) {
	entry := s.getTeamCountEntry(teamID)

	if !force {
		entry.mu.Lock()
		fresh := !entry.fetchedAt.IsZero() && time.Since(entry.fetchedAt) < s.teamCountCacheTTL
		entry.mu.Unlock()
		if fresh {
			return entry, nil
		}
	}

	ch := s.teamCountGroup.DoChan(teamID, func() (any, error) {
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), teamCountFetchTimeout)
		defer cancel()

		entry.mu.Lock()
		startReserves := entry.localReserves
		startReleaseSeq := entry.releaseSeq
		entry.mu.Unlock()

		fetched, fetchErr := s.fetchTeamCounts(fetchCtx, teamID)
		if fetchErr != nil {
			return nil, fetchErr
		}

		entry.mu.Lock()
		if entry.localReserves != startReserves {
			// A local reserve committed mid-fetch: pause new local admissions for
			// this team briefly, let already-admitted reserveScript calls drain,
			// then take one quiet shared count so busy teams always make progress.
			drainDone := make(chan struct{})
			entry.drainDone = drainDone
			var waitZero chan struct{}
			if entry.inFlight > 0 {
				waitZero = make(chan struct{})
				entry.inFlightZero = waitZero
			}
			entry.mu.Unlock()

			defer func() {
				entry.mu.Lock()
				entry.drainDone = nil
				entry.inFlightZero = nil
				close(drainDone)
				entry.mu.Unlock()
			}()

			if waitZero != nil {
				select {
				case <-waitZero:
				case <-fetchCtx.Done():
					return nil, fetchCtx.Err()
				}
			}

			entry.mu.Lock()
			startReleaseSeq = entry.releaseSeq
			entry.mu.Unlock()

			fetched, fetchErr = s.fetchTeamCounts(fetchCtx, teamID)
			if fetchErr != nil {
				return nil, fetchErr
			}

			entry.mu.Lock()
		}
		entry.epoch++
		entry.counts = fetched
		entry.localReserves = 0
		entry.overlapping = entry.inFlight
		entry.fetchedAt = time.Now()
		entry.dirty = entry.releaseSeq != startReleaseSeq
		entry.mu.Unlock()

		// A start can be in both the index and pending set until FinishStart.
		if limit >= 0 && fetched.total > int64(limit) {
			s.quotaExcess.Record(fetchCtx, fetched.total-int64(limit), metric.WithAttributes(attribute.String("basis", "charged")))
			if fetched.running > int64(limit) {
				s.quotaExcess.Record(fetchCtx, fetched.running-int64(limit), metric.WithAttributes(attribute.String("basis", "running")))
			}
		}

		return nil, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}

		return entry, nil
	}
}

func (e *teamCountEntry) totals() teamCountsSnapshot {
	counts := e.counts
	counts.total += e.inFlight
	counts.sharded += e.shardedInFlight

	return counts
}

func (s *ReservationStorage) fetchTeamCounts(ctx context.Context, teamID string) (teamCountsSnapshot, error) {
	staleCutoffStr := fmt.Sprintf("(%d", time.Now().Add(-StaleTTL).Unix())
	pipe := s.redisClient.Pipeline()
	var cmds [teamindex.BucketCount + 1]struct{ running, pending *redis.IntCmd }
	for i := range cmds {
		var prefix teamindex.TeamPrefix
		if i == 0 {
			prefix = teamindex.LegacyPrefix(teamID)
		} else {
			prefix = teamindex.BucketPrefix(teamID, i-1)
		}
		cmds[i].running = pipe.SCard(ctx, prefix.IndexKey())
		cmds[i].pending = pipe.ZCount(ctx, prefix.PendingKey(), staleCutoffStr, "+inf")
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return teamCountsSnapshot{}, fmt.Errorf("failed to fetch team sandbox total: %w", err)
	}

	counts := teamCountsSnapshot{legacyPending: cmds[0].pending.Val() > 0}
	for i, cmd := range cmds {
		counts.running += cmd.running.Val()
		n := cmd.running.Val() + cmd.pending.Val()
		counts.total += n
		if i > 0 {
			counts.sharded += n
		}
	}

	return counts, nil
}

// beginAdmission computes the effective limit to pass into reserveScript and
// charges local in-flight accounting when aggregate counting is active. The
// returned finish func must be called once reserveScript completes (with
// reserved=true only when the script added a new pending reservation).
func (s *ReservationStorage) beginAdmission(
	ctx context.Context,
	teamID string,
	layout teamindex.Layout,
	limit int,
) (effectiveLimit int, finish func(reserved bool), err error) {
	noopFinish := func(bool) {}
	if limit < 0 {
		return limit, noopFinish, nil
	}

	isSharded := layout == teamindex.LayoutSharded

	entry, err := s.ensureTeamCountsFresh(ctx, teamID, limit, false)
	if err != nil {
		return 0, noopFinish, err
	}

	const maxDirtyRetries = 2
	dirtyRetries := 0
	var reconcileDeadline time.Time
	effectiveLimit = limit
	for {
		entry.mu.Lock()
		if drainDone := entry.drainDone; drainDone != nil {
			entry.mu.Unlock()
			select {
			case <-drainDone:
				continue
			case <-ctx.Done():
				return 0, noopFinish, ctx.Err()
			}
		}

		admitEpoch := entry.epoch
		counts := entry.totals()
		// Another replica can release one of our additions without invalidating
		// this cache. Confirm them only when committed counts alone fill the team.
		unconfirmed := entry.localReserves > 0 && entry.counts.total >= int64(limit)
		dirtyAtCap := unconfirmed || (entry.dirty && counts.total >= int64(limit))
		if entry.fetchedAt.IsZero() || (dirtyAtCap && dirtyRetries < maxDirtyRetries) {
			if dirtyAtCap {
				dirtyRetries++
			}
			entry.mu.Unlock()

			entry, err = s.ensureTeamCountsFresh(ctx, teamID, limit, true)
			if err != nil {
				return 0, noopFinish, err
			}

			continue
		}

		if err := ctx.Err(); err != nil {
			entry.mu.Unlock()

			return 0, noopFinish, err
		}

		if counts.total >= int64(limit) {
			if counts.total-entry.overlapping < int64(limit) {
				if reconcileDeadline.IsZero() {
					reconcileDeadline = time.Now().Add(s.reconcileWaitTimeout)
				}
				remaining := time.Until(reconcileDeadline)
				if remaining > 0 {
					waitCh := entry.inFlightChanged
					if waitCh == nil {
						waitCh = make(chan struct{})
						entry.inFlightChanged = waitCh
					}
					entry.mu.Unlock()

					timer := time.NewTimer(remaining)
					select {
					case <-waitCh:
						timer.Stop()

						continue
					case <-ctx.Done():
						timer.Stop()

						return 0, noopFinish, ctx.Err()
					case <-timer.C:
						continue
					}
				}
			}

			// Pass 0 into reserveScript instead of short-circuiting so killed,
			// already-running, and already-pending checks keep precedence.
			entry.mu.Unlock()

			return 0, noopFinish, nil
		}

		entry.inFlight++
		if isSharded {
			entry.shardedInFlight++
		} else if counts.sharded > 0 {
			effectiveLimit = max(0, limit-int(counts.sharded))
		}
		entry.mu.Unlock()

		return effectiveLimit, func(reserved bool) {
			s.completeAdmission(entry, admitEpoch, isSharded, reserved)
		}, nil
	}
}

func (s *ReservationStorage) completeAdmission(entry *teamCountEntry, admitEpoch uint64, isSharded, reserved bool) {
	entry.mu.Lock()
	entry.inFlight--
	if entry.inFlight == 0 && entry.inFlightZero != nil {
		close(entry.inFlightZero)
		entry.inFlightZero = nil
	}
	if admitEpoch != entry.epoch {
		entry.overlapping--
	}
	if isSharded {
		entry.shardedInFlight--
	}
	if reserved {
		entry.localReserves++
		if entry.epoch == admitEpoch {
			entry.counts.total++
			if isSharded {
				entry.counts.sharded++
			}
		} else {
			// A refresh ran while this reserve was in flight and may have
			// sampled Redis before this write committed; force a fresh read.
			entry.fetchedAt = time.Time{}
		}
	}
	if entry.inFlightChanged != nil {
		close(entry.inFlightChanged)
		entry.inFlightChanged = nil
	}
	entry.mu.Unlock()
}
