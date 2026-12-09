package ctxmutex

import (
	"context"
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
