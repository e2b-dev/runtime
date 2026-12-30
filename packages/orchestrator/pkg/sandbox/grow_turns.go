//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"go.opentelemetry.io/otel/metric"

	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// ErrNoGrowTurn refuses to grow a disk before a start because tools of earlier
// grows that may still run hold every turn of the node. It does not pass by
// itself: drain the node and reboot the host.
var ErrNoGrowTurn = errors.New("tools of earlier grows that may still run hold every turn")

var (
	retainedGrowTurns atomic.Int64
	_                 = utils.Must(meter.Int64ObservableGauge(
		"orchestrator.disk_grow.turns.retained",
		metric.WithDescription("Turns for a disk grow before a boot that a tool which may still run holds until the process ends."),
		metric.WithUnit("{turn}"),
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(retainedGrowTurns.Load())

			return nil
		}),
	))
)

type growTurns struct {
	free chan struct{}
	// left counts the turns that are not retained, and noneLeft is closed when
	// it reaches zero, for those who wait for a turn then.
	left     atomic.Int64
	noneLeft chan struct{}
}

func newGrowTurns(n int) *growTurns {
	t := &growTurns{free: make(chan struct{}, n), noneLeft: make(chan struct{})}
	t.left.Store(int64(n))
	for range n {
		t.free <- struct{}{}
	}

	return t
}

func (t *growTurns) check() error {
	if t.left.Load() == 0 {
		return ErrNoGrowTurn
	}

	return nil
}

// take waits for a turn as long as one can still come back. Each turn ends with
// one call of release or retain.
func (t *growTurns) take(ctx context.Context) error {
	select {
	case <-t.free:
		return nil
	case <-t.noneLeft:
		return ErrNoGrowTurn
	case <-ctx.Done():
		return fmt.Errorf("wait for other offline grows: %w", ctx.Err())
	}
}

func (t *growTurns) release() { t.free <- struct{}{} }

// retain keeps the turn for the life of this process.
func (t *growTurns) retain() {
	retainedGrowTurns.Add(1)
	if t.left.Add(-1) == 0 {
		close(t.noneLeft)
	}
}
