// Package ctxmutex provides a mutual exclusion lock whose acquisition a caller
// can abandon when its context is canceled.
package ctxmutex

import (
	"context"
	"sync"
)

// Mutex hands the lock to one holder at a time through a single buffered token.
// The zero value is unusable: NewMutex allocates the token channel. LazyMutex
// is for a field that nobody initializes.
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

// TryLock takes the lock if it is free, and reports whether it did.
func (m *Mutex) TryLock() bool {
	select {
	case m.c <- struct{}{}:

		return true
	default:

		return false
	}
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

// LazyMutex is a Mutex whose zero value is unlocked, so that it can be a field of
// a struct that is built without a constructor. It must not be copied after first use.
type LazyMutex struct {
	once sync.Once
	mu   *Mutex
}

func (l *LazyMutex) get() *Mutex {
	l.once.Do(func() { l.mu = NewMutex() })

	return l.mu
}

// LockWithContext is Mutex.LockWithContext.
func (l *LazyMutex) LockWithContext(ctx context.Context) error {
	return l.get().LockWithContext(ctx)
}

// Lock is Mutex.Lock.
func (l *LazyMutex) Lock() { l.get().Lock() }

// TryLock is Mutex.TryLock.
func (l *LazyMutex) TryLock() bool { return l.get().TryLock() }

// Unlock is Mutex.Unlock.
func (l *LazyMutex) Unlock() { l.get().Unlock() }
