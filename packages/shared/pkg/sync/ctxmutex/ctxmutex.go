// Package ctxmutex provides a mutual exclusion lock whose acquisition a caller
// can abandon when its context is canceled.
package ctxmutex

import "context"

// Mutex hands the lock to one holder at a time through a single buffered token.
// The zero value is unusable: NewMutex allocates the token channel.
type Mutex struct {
	c chan struct{}
}

// NewMutex returns an unlocked Mutex.
func NewMutex() *Mutex {
	return &Mutex{c: make(chan struct{}, 1)}
}

// LockWithContext returns nil once the caller holds the lock, and ctx.Err()
// when ctx is done before that. Cancellation only stops waiting: it cannot
// interrupt the work the current holder is doing, and a caller that gets nil
// holds the lock and has to Unlock it. When cancellation and acquisition happen
// together, either outcome can be reported.
func (m *Mutex) LockWithContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case <-ctx.Done():

		return ctx.Err()
	case m.c <- struct{}{}:

		return nil
	}
}

// Lock waits for the lock with no way to give up.
func (m *Mutex) Lock() {
	m.c <- struct{}{}
}

// Unlock releases the lock and panics if it is unlocked. Like sync.Mutex,
// it does not track goroutine ownership: only a holder may call Unlock.
func (m *Mutex) Unlock() {
	select {
	case <-m.c:
	default:
		panic("ctxmutex: unlock of unlocked mutex")
	}
}
