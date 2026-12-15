//go:build linux

package network

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// MaxSlotsPoolSize limits live increases without truncating a larger configured pool.
const MaxSlotsPoolSize = 1024

// Populate owns the refresh schedule. Returns and Close read the limits
// under the same lock that publishes a refresh.
type PoolSizes struct {
	Flags              *featureflags.Client
	newFlag, reuseFlag featureflags.IntFlag
	newSlots           int
	Reused             int
	taken              chan struct{}
	next               time.Time
	refreshDue         <-chan time.Time
}

func NewPoolSizes(newSlots, reusedSlots int) PoolSizes {
	newFlag, reuseFlag := featureflags.NetworkSlotPoolFlags(newSlots, reusedSlots)

	return PoolSizes{
		newFlag: newFlag, reuseFlag: reuseFlag,
		newSlots: max(1, newSlots), Reused: reusedSlots,
		taken: make(chan struct{}, 1),
	}
}

func (s *PoolSizes) refresh(ctx context.Context, mu *sync.RWMutex) {
	read := func(flag featureflags.IntFlag, minimum int) int {
		value, served, err := s.Flags.IntFlagWithSource(ctx, flag)
		if err != nil {
			logger.L().Warn(ctx, "Invalid network pool size, using configured size", zap.String("flag", flag.Key()), zap.Error(err))
		}
		if !served {
			return max(minimum, flag.Fallback())
		}

		return min(max(value, minimum), MaxSlotsPoolSize)
	}
	fresh, reused := read(s.newFlag, 1), read(s.reuseFlag, 0)
	if fresh == s.newSlots && reused == s.Reused {
		return
	}
	mu.Lock()
	s.newSlots, s.Reused = fresh, reused
	mu.Unlock()
	logger.L().Info(ctx, "Network pool sizes changed", zap.Int("new", fresh), zap.Int("reused", reused))
}

// NewSlotTaken coalesces wake-ups: Populate always checks the queue length.
func (s *PoolSizes) NewSlotTaken() {
	select {
	case s.taken <- struct{}{}:
	default:
	}
}

// WaitForNewSlotRoom refreshes both limits even during a continuous fill.
// Lower limits stop admissions; existing slots drain through Get.
func (s *PoolSizes) WaitForNewSlotRoom(ctx context.Context, done <-chan struct{}, queue <-chan *Slot, mu *sync.RWMutex) bool {
	for {
		if s.Flags.Live() && !time.Now().Before(s.next) {
			s.refresh(ctx, mu)
			s.next = time.Now().Add(30 * time.Second)
			s.refreshDue = time.After(time.Until(s.next))
		}
		if len(queue) < s.newSlots {
			return true
		}
		select {
		case <-done:
			return false
		case <-ctx.Done():
			return false
		case <-s.taken:
		case <-s.refreshDue:
		}
	}
}

type raisedPoolDeadlineKey struct{}

// WithRaisedPoolDeadline offers a deadline only when startup reclaims leftovers.
func WithRaisedPoolDeadline(ctx context.Context, deadline time.Time) context.Context {
	return context.WithValue(ctx, raisedPoolDeadlineKey{}, deadline)
}

// CloseContext runs under the pool lock. After a limit drops, extra slots
// still need bounded teardown until the queue drains to its default size.
func (s *PoolSizes) CloseContext(ctx context.Context, newCount, reusedCount int) context.Context {
	large := max(s.newSlots, newCount) > NewSlotsPoolSize || max(s.Reused, reusedCount) > ReusedSlotsPoolSize
	if deadline, ok := ctx.Value(raisedPoolDeadlineKey{}).(time.Time); ok && large {
		return WithTeardownDeadline(ctx, deadline)
	}

	return ctx
}
