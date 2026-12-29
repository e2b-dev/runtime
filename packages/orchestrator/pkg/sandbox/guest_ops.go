//go:build linux

package sandbox

import (
	"context"
	"errors"
	"sync"
)

// guestOps are the calls into the guest that may outlast the update they belong
// to. Teardown cancels and joins them before the network slot goes to another
// sandbox, so none of them can start, or still be sending, at an address that
// is no longer this sandbox's.
//
// The zero value is ready to use.
type guestOps struct {
	mu      sync.Mutex
	stopped bool
	nextID  uint64
	cancels map[uint64]context.CancelCauseFunc
	running sync.WaitGroup
}

// run calls op with a context that ends when the guest operations are stopped,
// and refuses once they were. op must be host code that returns promptly when
// its context ends, as an HTTP call does whatever the guest answers: the stop
// waits for it.
func (g *guestOps) run(ctx context.Context, op func(ctx context.Context) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()

		return ErrSandboxUpdateClosed
	}
	id := g.nextID
	g.nextID++
	if g.cancels == nil {
		g.cancels = map[uint64]context.CancelCauseFunc{}
	}
	g.cancels[id] = cancel
	// Under mu, so join never misses an operation it did not refuse.
	g.running.Add(1)
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.cancels, id)
		g.mu.Unlock()
		g.running.Done()
	}()

	err := op(ctx)
	if err != nil && errors.Is(context.Cause(ctx), ErrSandboxUpdateClosed) {
		return errors.Join(ErrSandboxUpdateClosed, err)
	}

	return err
}

// stop refuses new operations and cancels the running ones. It does not wait.
func (g *guestOps) stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stopped = true
	for _, cancel := range g.cancels {
		cancel(ErrSandboxUpdateClosed)
	}
}

// reopen admits operations again on a sandbox that goes on running after a stop.
// The operations that the stop canceled stay canceled.
func (g *guestOps) reopen() {
	g.mu.Lock()
	g.stopped = false
	g.mu.Unlock()
}

// stopAndJoin is stop, and returns once no operation runs.
func (g *guestOps) stopAndJoin() {
	g.stop()
	g.running.Wait()
}
