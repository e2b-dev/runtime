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
// several classes wait, class i is granted weights[i] bursts in each round,
// in class order: a lower class goes first, and no class starves. A class
// that waits alone gets the whole budget.
type ByteRate struct {
	limiter *rate.Limiter
	burst   int
	weights []int

	// mu guards the queues and the round. changed is closed and replaced
	// whenever either changes, which wakes every waiter to look again.
	mu      sync.Mutex
	changed chan struct{}
	// waiting holds each class's waiters, first come first.
	waiting []list.List
	// served is the bytes each class was granted in the current round.
	served []int
}

// NewByteRate returns a budget of bytesPerSecond with one class per weight.
// burst is the most bytes one Wait may ask for, and the unit of a weight.
func NewByteRate(bytesPerSecond, burst int, weights ...int) *ByteRate {
	return &ByteRate{
		limiter: rate.NewLimiter(rate.Limit(bytesPerSecond), burst),
		burst:   burst,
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
	if limit := rate.Limit(bytesPerSecond); r.limiter.Limit() != limit {
		r.limiter.SetLimit(limit)
		// A waiter sleeps for as long as the old rate needed.
		r.notify()
	}
}

// Wait returns once the budget grants n bytes to class, or with ctx's error.
// It sleeps without booking future tokens, so a waiter of a class whose turn
// comes first takes the next grant, whenever it arrived. n is at most the
// burst.
func (r *ByteRate) Wait(ctx context.Context, class, n int) error {
	if n > r.burst {
		return fmt.Errorf("%d bytes exceed the burst of %d", n, r.burst)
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
			if r.limiter.AllowN(now, n) {
				r.served[class] += n

				return nil
			}
			missing := float64(n) - r.limiter.TokensAt(now)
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
			if r.waiting[class].Len() > 0 && r.served[class] < r.weights[class]*r.burst {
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
