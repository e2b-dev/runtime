package limit

import (
	"container/list"
	"context"
	"fmt"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// ByteRate is a bytes-per-second budget that classes of waiters share. While
// several classes wait, class i is granted weights[i] quanta in each round,
// in class order: a lower class goes first, and no class starves. A class
// that waits alone gets the whole budget.
type ByteRate struct {
	limiter *rate.Limiter
	quantum int
	weights []int

	// mu guards the queues, the round and the reserve. changed wakes waiters
	// when another class arrives, a grant finishes or the limits change.
	mu      sync.Mutex
	changed chan struct{}
	reserve int // saved bytes a lower class leaves for an arriving first-class waiter
	// waiting holds each class's waiters, first come first.
	waiting []list.List
	// served is the bytes each class was granted in the current round.
	served []int
}

// NewByteRate returns a budget of bytesPerSecond with one class per weight.
// A quantum is the maximum grant, the unit of a weight, and the initial bucket capacity.
func NewByteRate(bytesPerSecond, quantum int, weights ...int) *ByteRate {
	return &ByteRate{
		limiter: rate.NewLimiter(rate.Limit(bytesPerSecond), quantum),
		quantum: quantum,
		weights: weights,
		changed: make(chan struct{}),
		waiting: make([]list.List, len(weights)),
		served:  make([]int, len(weights)),
	}
}

// SetBytesPerSecond changes the budget for the grants that follow,
// including those already waiting.
func (r *ByteRate) SetBytesPerSecond(bytesPerSecond int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.setLimits(bytesPerSecond, r.limiter.Burst(), r.reserve)
}

// SetLimits changes the rate, bucket capacity and saved credit for class zero.
// Lower classes can use at least half the bucket and always fit a full grant.
func (r *ByteRate) SetLimits(bytesPerSecond, burstBytes, reserveBytes int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	burstBytes = max(r.quantum, burstBytes)
	reserveBytes = max(0, min(reserveBytes, burstBytes/2, burstBytes-r.quantum))
	r.setLimits(bytesPerSecond, burstBytes, reserveBytes)
}

func (r *ByteRate) setLimits(bytesPerSecond, burstBytes, reserveBytes int) {
	limit := rate.Limit(bytesPerSecond)
	if r.limiter.Limit() == limit && r.limiter.Burst() == burstBytes && r.reserve == reserveBytes {
		return
	}
	now := time.Now()
	r.limiter.SetLimitAt(now, limit)
	r.limiter.SetBurstAt(now, burstBytes)
	r.reserve = reserveBytes
	r.notify()
}

// Wait returns once the budget grants n bytes to class, or with ctx's error.
// It sleeps without booking future tokens, so a waiter of a class whose turn
// comes first takes the next grant, whenever it arrived. n is at most the
// quantum.
func (r *ByteRate) Wait(ctx context.Context, class, n int) error {
	if n > r.quantum {
		return fmt.Errorf("%d bytes exceed the grant quantum of %d", n, r.quantum)
	}
	r.mu.Lock()
	ticket := r.waiting[class].PushBack(nil)
	r.notify()
	defer func() {
		r.waiting[class].Remove(ticket)
		r.notify()
		r.mu.Unlock()
	}()

	for ctx.Err() == nil {
		changed := r.changed
		var timer <-chan time.Time
		if r.waiting[class].Front() == ticket && r.turn() == class {
			now := time.Now()
			// When class zero is waiting, let each class take its weighted
			// turn immediately. Rebuilding a reserve then would stall both.
			reserve := 0
			if class > 0 && r.waiting[0].Len() == 0 {
				reserve = r.reserve
			}
			if (reserve == 0 || r.limiter.TokensAt(now) >= float64(n+reserve)) && r.limiter.AllowN(now, n) {
				r.served[class] += n

				return nil
			}
			missing := float64(n+reserve) - r.limiter.TokensAt(now)
			timer = time.After(max(time.Microsecond, time.Duration(missing/float64(r.limiter.Limit())*float64(time.Second))))
		}
		r.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		case <-timer:
		}
		r.mu.Lock()
	}

	return ctx.Err()
}

// turn is the class the next grant goes to: the first one with a waiter and
// part of its share of the round left. When every waiting class has used its
// share, a new round starts. It is -1 when no class waits.
func (r *ByteRate) turn() int {
	for range 2 {
		for class := range r.waiting {
			if r.waiting[class].Len() > 0 && r.served[class] < r.weights[class]*r.quantum {
				return class
			}
		}
		clear(r.served)
	}

	return -1
}

func (r *ByteRate) notify() {
	close(r.changed)
	r.changed = make(chan struct{})
}
