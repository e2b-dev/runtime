//go:build linux

package sandbox

import (
	"context"
	"sync/atomic"
	"time"
)

// callWithin runs op, which makes calls nothing can interrupt, and waits for it
// until ctx ends and grace has passed. returned false means op still runs. late
// is then called with its result once it ends, and err says why ctx ended.
func callWithin(ctx context.Context, grace time.Duration, op func() error, late func(err error)) (returned bool, err error) {
	const (
		running = iota
		finished
		abandoned
	)
	var state atomic.Int32
	done := make(chan error, 1)
	go func() {
		err := op()
		if state.CompareAndSwap(running, finished) {
			done <- err

			return
		}
		late(err)
	}()

	select {
	case err := <-done:
		return true, err
	case <-ctx.Done():
	}
	select {
	case err := <-done:
		return true, err
	case <-time.After(grace):
	}
	if !state.CompareAndSwap(running, abandoned) {
		return true, <-done
	}

	return false, context.Cause(ctx)
}
