package batcher

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

// blockFirstFlush returns a BatcherFunc that, on its first call only, signals
// entered and then blocks until release is closed; every later flush returns
// immediately. This lets a test pin the processor on a full queue without the
// Func re-blocking on subsequent batches.
func blockFirstFlush[T any](entered chan<- struct{}, release <-chan struct{}) func(context.Context, []T) error {
	var once sync.Once

	return func(context.Context, []T) error {
		once.Do(func() {
			close(entered)
			<-release
		})

		return nil
	}
}

// PushWithContext blocks while the queue is full and succeeds once the
// processor drains a slot, instead of dropping like the non-blocking Push.
func TestBatcherPushWithContextBlocksThenSucceeds(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	entered := make(chan struct{})
	b, err := NewBatcher(blockFirstFlush[int](entered, release),
		BatcherOptions{MaxDelay: time.Hour, MaxBatchSize: 1, QueueSize: 1})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	defer b.Stop()

	// First item is picked up by the processor and blocks it in Func.
	require.NoError(t, b.Push(1))
	<-entered
	// Queue (cap 1) now fills.
	require.NoError(t, b.Push(2))
	require.ErrorIs(t, b.Push(3), ErrBatcherQueueFull, "non-blocking Push drops on a full queue")

	// A bounded-blocking push on the full queue succeeds once Func returns and
	// the processor pulls the queued item, freeing a slot.
	done := make(chan error, 1)
	go func() { done <- b.PushWithContext(t.Context(), 4) }()
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("PushWithContext returned early (%v); it should have blocked on the full queue", err)
	default:
	}
	close(release)
	require.NoError(t, <-done, "PushWithContext should succeed after a slot frees up")
}

// PushWithContext drops (and does not block forever) when its context expires
// while the queue stays full.
func TestBatcherPushWithContextTimesOut(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	entered := make(chan struct{})
	b, err := NewBatcher(blockFirstFlush[int](entered, release),
		BatcherOptions{MaxDelay: time.Hour, MaxBatchSize: 1, QueueSize: 1})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	defer func() { close(release); b.Stop() }()

	require.NoError(t, b.Push(1))
	<-entered
	require.NoError(t, b.Push(2)) // queue full

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, b.PushWithContext(ctx, 3), ErrBatcherQueueFull,
		"a terminal push whose deadline elapses on a stuck queue is dropped, not blocked forever")
}

func TestBatcherPushWithContextNotStarted(t *testing.T) {
	t.Parallel()
	b, err := NewBatcher[int](func(context.Context, []int) error { return nil }, BatcherOptions{})
	require.NoError(t, err)
	require.ErrorIs(t, b.PushWithContext(t.Context(), 1), ErrBatcherNotStarted)
}

// StopWithContext bounds the final drain: when the drain ctx is already done, a
// persistently failing flush is not retried forever — Stop returns promptly and
// the goroutine is not leaked.
func TestBatcherStopWithContextBoundsDrainRetry(t *testing.T) {
	t.Parallel()
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.ClickhouseBatcherMaxBatchSize.Key()).ValueForAll(ldvalue.Int(1)))
	ff, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	defer ff.Close(context.WithoutCancel(t.Context()))

	var calls atomic.Int32
	b, err := NewBatcher(func(_ context.Context, _ []int) error {
		calls.Add(1)

		return errors.New("clickhouse down")
	}, BatcherOptions{Name: "drain-test", FeatureFlags: ff, MaxDelay: time.Hour, MaxBatchSize: 1, QueueSize: 4})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))

	require.NoError(t, b.Push(1))
	time.Sleep(20 * time.Millisecond) // let the processor pick it up and start failing

	ctx, cancel := context.WithCancel(t.Context())
	cancel() // drain budget already exhausted

	done := make(chan error, 1)
	go func() { done <- b.StopWithContext(ctx) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("StopWithContext did not return; drain retried past its cancelled ctx")
	}
}
