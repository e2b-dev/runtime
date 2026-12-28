package ctxmutex

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUncontendedLockIsHandedOverAndReused(t *testing.T) {
	t.Parallel()

	mutex := NewMutex()
	require.NoError(t, mutex.LockWithContext(t.Context()))
	mutex.Unlock()
	mutex.Lock()
	mutex.Unlock() //nolint:staticcheck // the handover itself is under test
	require.NoError(t, mutex.LockWithContext(t.Context()))
	mutex.Unlock()
}

func TestUnlockWithoutLockPanics(t *testing.T) {
	t.Parallel()
	mutex := NewMutex()
	require.Panics(t, mutex.Unlock)
	mutex.Lock()
	mutex.Unlock() //nolint:staticcheck // the second Unlock below is under test
	require.Panics(t, mutex.Unlock)
}

// A caller that gives up has to learn why, because a deadline and a canceled
// parent are different failures for the operation it was about to run.
func TestLockReportsTheContextErrorItWaitedOn(t *testing.T) {
	t.Parallel()

	mutex := NewMutex()
	mutex.Lock()

	canceled, cancel := context.WithCancel(t.Context())
	blocked := make(chan error, 1)
	go func() { blocked <- mutex.LockWithContext(canceled) }()
	cancel()
	require.ErrorIs(t, <-blocked, context.Canceled)

	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Minute))
	defer stop()
	require.ErrorIs(t, mutex.LockWithContext(expired), context.DeadlineExceeded)

	mutex.Unlock()
}

// A waiter that timed out must not carry the lock away with it, or every later
// context-aware operation would block on a holder that no longer exists.
func TestAbandonedWaiterLeavesTheLockForTheNextCaller(t *testing.T) {
	t.Parallel()

	mutex := NewMutex()
	mutex.Lock()

	canceled, cancel := context.WithCancel(t.Context())
	abandoned := make(chan error, 1)
	go func() { abandoned <- mutex.LockWithContext(canceled) }()
	cancel()
	require.ErrorIs(t, <-abandoned, context.Canceled)

	acquired := make(chan error, 1)
	go func() { acquired <- mutex.LockWithContext(t.Context()) }()
	mutex.Unlock()
	require.NoError(t, <-acquired)
	mutex.Unlock()
}

func TestTryLockTakesOnlyAFreeLock(t *testing.T) {
	t.Parallel()

	mutex := NewMutex()
	require.True(t, mutex.TryLock())
	require.False(t, mutex.TryLock())
	mutex.Unlock()
	require.True(t, mutex.TryLock(), "a failed try leaves nothing behind")
	mutex.Unlock()
	require.Panics(t, mutex.Unlock)
}

func TestLazyMutexIsReadyAsAZeroValue(t *testing.T) {
	t.Parallel()

	require.Panics(t, new(LazyMutex).Unlock)

	var mutex LazyMutex
	require.NoError(t, mutex.LockWithContext(t.Context()))
	require.False(t, mutex.TryLock())
	expired, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, mutex.LockWithContext(expired), context.DeadlineExceeded)
	mutex.Unlock()
	require.ErrorIs(t, mutex.LockWithContext(expired), context.DeadlineExceeded, "an ended context gets no lock, not even a free one")
	require.True(t, mutex.TryLock())
	mutex.Unlock()
	mutex.Lock()
	mutex.Unlock() //nolint:staticcheck // the second Unlock below is under test
	require.Panics(t, mutex.Unlock)
}

// The first callers can come at the same time, and have to meet at one lock.
func TestLazyMutexExcludesItsFirstCallers(t *testing.T) {
	t.Parallel()

	var mutex LazyMutex
	var callers sync.WaitGroup
	held := 0
	for range 8 {
		callers.Go(func() {
			mutex.Lock()
			defer mutex.Unlock()
			held++
		})
	}
	callers.Wait()
	require.Equal(t, 8, held)
}
