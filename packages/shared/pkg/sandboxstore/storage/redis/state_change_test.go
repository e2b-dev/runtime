package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

// setupTestStorage adds hooks to the client before the storage uses it, since
// AddHook is not safe on a client in use.
func setupTestStorage(t *testing.T, hooks ...redis.Hook) (*Storage, redis.UniversalClient) {
	t.Helper()

	client := redis_utils.SetupInstance(t)
	for _, hook := range hooks {
		client.AddHook(hook)
	}
	storage := newTestStorage(t, client)
	go storage.Start(t.Context())
	t.Cleanup(func() { storage.Close(context.WithoutCancel(t.Context())) })
	waitForSubscription(t, storage.subManager)

	return storage, client
}

// StartRemoving and WaitForStateChange are the calls the API's store makes.
func (s *Storage) StartRemoving(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandboxtypes.RemoveOpts) (sandboxtypes.StateTransition, bool, error) {
	return sandboxtypes.StartRemoving(ctx, s, teamID, sandboxID, opts)
}

func (s *Storage) WaitForStateChange(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	_, err := s.WaitForTransition(ctx, teamID, sandboxID, "")

	return err
}

// startRemovingWithFinish is StartRemoving with the transition's end as a
// callback, built as the API's store builds it. A failed finish panics, so no
// test passes over one, except the restore of a record a test removed.
func (s *Storage) startRemovingWithFinish(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandboxtypes.RemoveOpts) (sandboxtypes.StateTransition, bool, func(context.Context, error), error) {
	transition, alreadyDone, err := s.StartRemoving(ctx, teamID, sandboxID, opts)
	if err != nil {
		return transition, false, nil, err
	}
	if transition.ID == "" {
		return transition, alreadyDone, func(context.Context, error) {}, nil
	}

	return transition, alreadyDone, func(ctx context.Context, workErr error) {
		err := s.FinishTransition(ctx, teamID, sandboxID, transition.ID, opts.Action, sandboxtypes.TransitionOutcomeOf(workErr))
		if err != nil && !errors.Is(err, sandboxtypes.ErrNotFound) {
			panic(fmt.Sprintf("finish transition %s of sandbox %s: %v", transition.ID, sandboxID, err))
		}
	}, nil
}

func createTestSandbox(sandboxID string) sandboxtypes.Sandbox {
	return sandboxtypes.Sandbox{
		SandboxID:         sandboxID,
		TemplateID:        "test-template",
		ClientID:          "test-client",
		TeamID:            uuid.New(),
		ExecutionID:       uuid.New().String(), // Add ExecutionID for transition tracking
		StartTime:         time.Now(),
		EndTime:           time.Now().Add(time.Hour),
		MaxInstanceLength: time.Hour,
		State:             sandboxtypes.StateRunning,
	}
}

// Test basic state transitions
func TestStartRemoving_BasicTransitions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		fromState   sandboxtypes.State
		stateAction sandboxtypes.StateAction
		expState    sandboxtypes.State
		shouldError bool
	}{
		{"Running to Pausing", sandboxtypes.StateRunning, sandboxtypes.StateActionPause, sandboxtypes.StatePausing, false},
		{"Running to Killing", sandboxtypes.StateRunning, sandboxtypes.StateActionKill, sandboxtypes.StateKilling, false},
		{"Running to Snapshotting", sandboxtypes.StateRunning, sandboxtypes.StateActionSnapshot, sandboxtypes.StateSnapshotting, false},
		{"Pausing to Killing", sandboxtypes.StatePausing, sandboxtypes.StateActionKill, sandboxtypes.StateKilling, false},
		{"Killing to Pausing (invalid)", sandboxtypes.StateKilling, sandboxtypes.StateActionPause, sandboxtypes.StatePausing, true},
		{"Killing to Killing (same)", sandboxtypes.StateKilling, sandboxtypes.StateActionKill, sandboxtypes.StateKilling, false},
		{"Pausing to Pausing (same)", sandboxtypes.StatePausing, sandboxtypes.StateActionPause, sandboxtypes.StatePausing, false},
		{"Snapshotting to Killed", sandboxtypes.StateSnapshotting, sandboxtypes.StateActionKill, sandboxtypes.StateKilling, false},
		{"Snapshotting to Paused", sandboxtypes.StateSnapshotting, sandboxtypes.StateActionPause, sandboxtypes.StatePausing, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			storage, _ := setupTestStorage(t)
			ctx := t.Context()

			sbx := createTestSandbox("test-" + tt.name)
			sbx.State = tt.fromState

			err := storage.Add(ctx, sbx)
			require.NoError(t, err)

			_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: tt.stateAction})

			switch {
			case tt.shouldError:
				require.Error(t, err)
				assert.False(t, alreadyDone)
				assert.Nil(t, callback)
				// State should be unchanged
				updated, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
				require.NoError(t, getErr)
				assert.Equal(t, tt.fromState, updated.State)
			case tt.fromState == tt.expState:
				require.NoError(t, err)
				assert.True(t, alreadyDone)
				assert.NotNil(t, callback)
				// State unchanged (already in target state)
				updated, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
				require.NoError(t, getErr)
				assert.Equal(t, tt.fromState, updated.State)
			default:
				require.NoError(t, err)
				assert.False(t, alreadyDone)
				assert.NotNil(t, callback)
				// State changed immediately
				updated, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
				require.NoError(t, getErr)
				assert.Equal(t, tt.expState, updated.State)
				// Complete the transition
				callback(ctx, nil)
			}
		})
	}
}

func TestStartRemoving_PauseThenKill(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("pause-then-kill")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start pause operation
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// State should be changed immediately
	updated, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandboxtypes.StatePausing, updated.State)

	// Simulate the actual pause operation taking time
	started := make(chan struct{})
	done := make(chan struct{})

	go func() {
		close(started)
		time.Sleep(50 * time.Millisecond)
		callback(ctx, nil)
		close(done)
	}()

	// Wait for pause operation to start
	<-started

	// Meanwhile, another request tries to kill the sandbox
	start := time.Now()
	_, alreadyDone2, callback2, err2 := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
	elapsed := time.Since(start)

	// Should have waited for the pause to complete
	assert.Greater(t, elapsed, 30*time.Millisecond)
	require.NoError(t, err2)
	assert.False(t, alreadyDone2)
	assert.NotNil(t, callback2)

	// State should now be Killing
	updated, err = storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandboxtypes.StateKilling, updated.State)

	// Complete the kill operation
	callback2(ctx, nil)

	// Wait for original pause goroutine
	<-done
}

// Test concurrent requests to transition to the same state (idempotency)
func TestStartRemoving_ConcurrentSameState(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("concurrent-same")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	results := make(chan struct {
		alreadyDone bool
		worked      bool
		err         error
	}, 3)

	// Three concurrent requests to pause the sandbox
	for range 3 {
		go func() {
			_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
			if err != nil {
				results <- struct {
					alreadyDone bool
					worked      bool
					err         error
				}{false, false, err}

				return
			}
			if alreadyDone {
				// Already done (waited for another transition)
				results <- struct {
					alreadyDone bool
					worked      bool
					err         error
				}{true, false, nil}
			} else {
				// We got to perform the transition
				time.Sleep(20 * time.Millisecond)
				callback(ctx, nil)
				results <- struct {
					alreadyDone bool
					worked      bool
					err         error
				}{false, true, nil}
			}
		}()
	}

	// Collect results
	performedCount := 0
	alreadyDoneCount := 0
	errCount := 0
	for range 3 {
		result := <-results
		if result.err != nil {
			errCount++
		}
		if result.worked {
			performedCount++
		}
		if result.alreadyDone {
			alreadyDoneCount++
		}
	}

	// Only one should have actually performed the transition
	assert.Equal(t, 1, performedCount, "Only one request should actually perform the transition")
	assert.Equal(t, 2, alreadyDoneCount, "Two concurrent requests should see it's already done")
	assert.Equal(t, 0, errCount, "No errors should occur")

	// Final state should be Pausing
	updated, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandboxtypes.StatePausing, updated.State)
}

func TestStartRemoving_NotFound(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	teamID := uuid.New()
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, teamID, "non-existent", sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
	require.Error(t, err)
	assert.False(t, alreadyDone)
	assert.Nil(t, callback)

	assert.ErrorIs(t, err, sandboxtypes.ErrNotFound)
}

func TestStartRemoving_ContextCancellation(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)

	sbx := createTestSandbox("context-cancel")
	err := storage.Add(t.Context(), sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone1, callback1, err := storage.startRemovingWithFinish(t.Context(), sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone1)
	require.NotNil(t, callback1)

	// Another request with a short timeout
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, alreadyDone2, _, err2 := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
	elapsed := time.Since(start)

	// Should timeout
	require.Error(t, err2)
	require.ErrorIs(t, err2, context.DeadlineExceeded)
	assert.False(t, alreadyDone2)
	assert.Greater(t, elapsed, 20*time.Millisecond)
	assert.Less(t, elapsed, 200*time.Millisecond)

	// Clean up
	callback1(t.Context(), nil)
}

func TestWaitForStateChange_NoTransition(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("no-transition")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// No transition in progress, should return immediately
	err = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
}

func TestWaitForStateChange_WaitForCompletion(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("wait-completion")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Wait for state change in a goroutine
	var waitErr error
	done := make(chan bool)

	go func() {
		waitErr = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
		close(done)
	}()

	waitForTransitionWaiters(t, storage, client, sbx, 1)

	// Complete the transition
	callback(ctx, nil)

	// Wait should complete
	select {
	case <-done:
		require.NoError(t, waitErr)
	case <-time.After(time.Second):
		require.Fail(t, "WaitForStateChange did not complete in time")
	}
}

func TestWaitForStateChange_ContextCancellation(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)

	sbx := createTestSandbox("wait-cancel")
	err := storage.Add(t.Context(), sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(t.Context(), sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Wait with timeout
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()

	var waitErr error
	done := make(chan bool)

	go func() {
		waitErr = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
		close(done)
	}()

	// Wait should timeout
	select {
	case <-done:
		require.Error(t, waitErr)
		require.ErrorIs(t, waitErr, context.DeadlineExceeded)
	case <-time.After(time.Second):
		require.Fail(t, "WaitForStateChange did not timeout as expected")
	}

	// Clean up
	callback(t.Context(), nil)
}

func TestWaitForStateChange_MultipleWaiters(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("multi-waiters")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Start multiple waiters
	numWaiters := 5
	errs := make([]error, numWaiters)
	var wg sync.WaitGroup

	for i := range numWaiters {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
		}(i)
	}

	waitForTransitionWaiters(t, storage, client, sbx, numWaiters)

	// Complete the transition
	callback(ctx, nil)

	// Wait for all waiters to complete
	wg.Wait()

	// All waiters should complete successfully
	for i := range numWaiters {
		require.NoError(t, errs[i])
	}
}

func TestStartRemoving_TransitionKeyTTL(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("ttl-test")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition but don't complete it
	_, alreadyDone, _, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)

	// Check transition key exists
	transitionKey := transitionKeyFor(sbx.SandboxID)
	exists, err := client.Exists(ctx, transitionKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), exists)

	ttl, err := client.TTL(ctx, transitionKey).Result()
	require.NoError(t, err)
	// The floor is the drain's tracked-work bound (pause plus terminal write);
	// TestDrainBudgetsNest in the orchestrator package pins the constants'
	// ordering, this checks Redis actually applied the TTL.
	assert.Greater(t, ttl, 90*time.Second)
	assert.LessOrEqual(t, ttl, transitionKeyTTL)
}

func TestStartRemoving_CallbackMarksTransitionCompleted(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("callback-complete")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Check transition key exists and get the transition ID
	transitionKey := transitionKeyFor(sbx.SandboxID)
	transitionID, err := client.Get(ctx, transitionKey).Result()
	require.NoError(t, err)
	assert.NotEmpty(t, transitionID, "Transition ID should be stored in transition key")

	// Complete the transition successfully
	callback(ctx, nil)

	// Transition key should be deleted
	exists, err := client.Exists(ctx, transitionKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), exists)

	// Result key should have empty value (success) with TTL
	resultKey := transitionResultKeyFor(sbx.SandboxID, transitionID)
	value, err := client.Get(ctx, resultKey).Result()
	require.NoError(t, err)
	assert.Empty(t, value, "Result should be empty string for success")

	ttl, err := client.TTL(ctx, resultKey).Result()
	require.NoError(t, err)
	assert.Greater(t, ttl, time.Duration(0))
	assert.LessOrEqual(t, ttl, transitionResultKeyTTL)
}

func TestStartRemoving_CallbackSetsErrorOnFailure(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("callback-error")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Check transition key exists and get the transition ID
	transitionKey := transitionKeyFor(sbx.SandboxID)
	transitionID, err := client.Get(ctx, transitionKey).Result()
	require.NoError(t, err)
	assert.NotEmpty(t, transitionID, "Transition ID should be stored in transition key")

	// Complete the transition with error
	callback(ctx, errors.New("test error"))

	// Transition key should be deleted
	exists, err := client.Exists(ctx, transitionKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), exists, "Transition key should be deleted after callback")

	// Result key should contain error message with TTL
	resultKey := transitionResultKeyFor(sbx.SandboxID, transitionID)
	value, err := client.Get(ctx, resultKey).Result()
	require.NoError(t, err)
	assert.Equal(t, "test error", value, "Result should contain error message")

	ttl, err := client.TTL(ctx, resultKey).Result()
	require.NoError(t, err)
	assert.Greater(t, ttl, time.Duration(0))
	assert.LessOrEqual(t, ttl, transitionResultKeyTTL)
}

func TestStartRemoving_SetsEndTimeWhenNotExpired(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("end-time-test")
	sbx.EndTime = time.Now().Add(time.Hour) // Not expired
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	beforeTransition := time.Now()

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	afterTransition := time.Now()

	// Check that EndTime was set to approximately now
	updated, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.True(t, updated.EndTime.After(beforeTransition.Add(-time.Second)))
	assert.True(t, updated.EndTime.Before(afterTransition.Add(time.Second)))

	callback(ctx, nil)
}

func TestStartRemoving_WaiterCompletesOnCallbackSuccess(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("waiter-complete-success")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Start a waiter
	var waitErr error
	done := make(chan bool)
	go func() {
		waitErr = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
		close(done)
	}()

	waitForTransitionWaiters(t, storage, client, sbx, 1)

	// Complete the transition successfully
	callback(ctx, nil)

	// Waiter should complete without error
	select {
	case <-done:
		require.NoError(t, waitErr)
	case <-time.After(time.Second):
		require.Fail(t, "WaitForStateChange did not complete in time")
	}

	// Retry should work now - sandbox is already in pausing state
	_, alreadyDone2, callback2, err2 := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err2)
	// Already in pausing state from first transition
	assert.True(t, alreadyDone2)
	assert.NotNil(t, callback2)
}

func TestStartRemoving_WaiterReceivesErrorOnCallbackFailure(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("waiter-complete-error")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Start a waiter
	var waitErr error
	done := make(chan bool)
	go func() {
		waitErr = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
		close(done)
	}()

	waitForTransitionWaiters(t, storage, client, sbx, 1)

	// Complete the transition with error
	callback(ctx, errors.New("connection refused"))

	// Waiter should receive the error
	select {
	case <-done:
		require.Error(t, waitErr)
		assert.Contains(t, waitErr.Error(), "connection refused")
	case <-time.After(time.Second):
		require.Fail(t, "WaitForStateChange did not complete in time")
	}
}

// TestStartRemoving_DifferentExecutionID tests that a new execution (after resume)
// can start a new transition after the old one completed.
func TestStartRemoving_DifferentExecutionID(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("exec-id-test")
	sbx.State = sandboxtypes.StateRunning
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Complete it
	callback(ctx, nil)

	// Verify transition key is deleted on success
	transitionKey := transitionKeyFor(sbx.SandboxID)
	exists, err := client.Exists(ctx, transitionKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), exists)

	// Simulate resume: update sandbox with new ExecutionID and Running state
	_, err = sandboxtypes.UpdateRecord(ctx, storage, sbx.TeamID, sbx.SandboxID, func(s sandboxtypes.Sandbox) (sandboxtypes.Sandbox, error) {
		s.State = sandboxtypes.StateRunning

		return s, nil
	})
	require.NoError(t, err)

	// Now start a new pause transition - should work since previous transition completed
	_, alreadyDone2, callback2, err2 := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err2)
	assert.False(t, alreadyDone2, "Should not be alreadyDone since we have a new execution")
	require.NotNil(t, callback2)

	// Verify the new transition key exists
	exists, err = client.Exists(ctx, transitionKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), exists)

	callback2(ctx, nil)
}

// transientAction is used for all transient-transition tests.
// Snapshot is currently the only transient action; if more are added
// these tests automatically cover the shared behaviour.
var transientAction = sandboxtypes.StateActionSnapshot

func TestStartRemoving_TransientTransition(t *testing.T) {
	t.Parallel()

	t.Run("success restores state to Running", func(t *testing.T) {
		t.Parallel()

		storage, _ := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("transient-restore")
		require.NoError(t, storage.Add(ctx, sbx))

		_, _, finish, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: transientAction})
		require.NoError(t, err)

		finish(ctx, nil)

		got, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
		require.NoError(t, err)
		assert.Equal(t, sandboxtypes.StateRunning, got.State)
	})

	t.Run("failure signals success to waiters", func(t *testing.T) {
		t.Parallel()

		storage, client := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("transient-fail-result")
		require.NoError(t, storage.Add(ctx, sbx))

		_, _, finish, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: transientAction})
		require.NoError(t, err)

		transitionKey := transitionKeyFor(sbx.SandboxID)
		transitionID, err := client.Get(ctx, transitionKey).Result()
		require.NoError(t, err)

		finish(ctx, errors.New("operation failed"))

		// Transient transitions signal success even on failure so
		// concurrent callers (e.g. kill) can proceed.
		resultKey := transitionResultKeyFor(sbx.SandboxID, transitionID)
		value, err := client.Get(ctx, resultKey).Result()
		require.NoError(t, err)
		assert.Empty(t, value, "failed transient transition should still write empty result for waiters")
	})

	t.Run("restore failure propagates to result key", func(t *testing.T) {
		t.Parallel()

		storage, client := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("transient-restore-fail")
		require.NoError(t, storage.Add(ctx, sbx))

		_, _, finish, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: transientAction})
		require.NoError(t, err)

		// Remove the sandbox key to force restoreToRunning to fail
		client.Del(ctx, recordKey(sbx.SandboxID))

		transitionKey := transitionKeyFor(sbx.SandboxID)
		transitionID, err := client.Get(ctx, transitionKey).Result()
		require.NoError(t, err)

		finish(ctx, nil)

		resultKey := transitionResultKeyFor(sbx.SandboxID, transitionID)
		value, err := client.Get(ctx, resultKey).Result()
		require.NoError(t, err)
		assert.Contains(t, value, "failed to restore sandbox to running")
	})
}

// Eviction-specific tests: verify the Eviction flag in RemoveOpts
// re-checks expiry and transition state under the distributed lock.
func TestStartRemoving_Eviction(t *testing.T) {
	t.Parallel()

	t.Run("expired sandbox with no transition is evicted", func(t *testing.T) {
		t.Parallel()

		storage, _ := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("evict-ok")
		sbx.StartTime = time.Now().Add(-2 * time.Hour)
		sbx.EndTime = time.Now().Add(-time.Second) // already expired

		err := storage.Add(ctx, sbx)
		require.NoError(t, err)

		_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill, Eviction: true})
		require.NoError(t, err)
		assert.False(t, alreadyDone)
		require.NotNil(t, callback)

		got, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
		require.NoError(t, getErr)
		assert.Equal(t, sandboxtypes.StateKilling, got.State)

		callback(ctx, nil)
	})

	t.Run("non-expired sandbox returns eviction not needed", func(t *testing.T) {
		t.Parallel()

		storage, _ := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("evict-not-expired")
		// EndTime defaults to 1 hour from now (not expired)

		err := storage.Add(ctx, sbx)
		require.NoError(t, err)

		_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill, Eviction: true})
		require.ErrorIs(t, err, sandboxtypes.ErrEvictionNotNeeded)
		assert.False(t, alreadyDone)
		assert.Nil(t, callback)

		// State must remain Running — sandbox was not touched.
		got, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
		require.NoError(t, getErr)
		assert.Equal(t, sandboxtypes.StateRunning, got.State)
	})

	t.Run("non-expired sandbox is evicted before its end time when asked", func(t *testing.T) {
		t.Parallel()

		storage, _ := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("evict-before-end")
		require.NoError(t, storage.Add(ctx, sbx))

		_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill, Eviction: true, BeforeEndTime: true})
		require.NoError(t, err)
		assert.False(t, alreadyDone)
		require.NotNil(t, callback)

		got, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
		require.NoError(t, getErr)
		assert.Equal(t, sandboxtypes.StateKilling, got.State)

		callback(ctx, nil)
	})

	t.Run("expired sandbox with active transition returns eviction in progress", func(t *testing.T) {
		t.Parallel()

		storage, _ := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("evict-in-transition")
		sbx.StartTime = time.Now().Add(-2 * time.Hour)
		sbx.EndTime = time.Now().Add(-time.Second) // expired

		err := storage.Add(ctx, sbx)
		require.NoError(t, err)

		// Start a non-eviction pause transition to occupy the transition slot.
		_, _, pauseCallback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
		require.NoError(t, err)
		require.NotNil(t, pauseCallback)

		// Eviction should be rejected immediately (not block waiting for the transition).
		start := time.Now()
		_, alreadyDone, callback, evictErr := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill, Eviction: true})
		elapsed := time.Since(start)

		require.ErrorIs(t, evictErr, sandboxtypes.ErrEvictionInProgress)
		assert.False(t, alreadyDone)
		assert.Nil(t, callback)
		assert.Less(t, elapsed, 500*time.Millisecond, "eviction should return immediately, not wait for the transition")

		// Clean up
		pauseCallback(ctx, nil)
	})

	t.Run("expired sandbox evicted with auto-pause action", func(t *testing.T) {
		t.Parallel()

		storage, _ := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("evict-autopause")
		sbx.StartTime = time.Now().Add(-2 * time.Hour)
		sbx.EndTime = time.Now().Add(-time.Second) // expired
		sbx.AutoPause = true

		err := storage.Add(ctx, sbx)
		require.NoError(t, err)

		_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause, Eviction: true})
		require.NoError(t, err)
		assert.False(t, alreadyDone)
		require.NotNil(t, callback)

		got, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
		require.NoError(t, getErr)
		assert.Equal(t, sandboxtypes.StatePausing, got.State)

		callback(ctx, nil)
	})

	t.Run("eviction flag is not propagated on retry after waiting", func(t *testing.T) {
		t.Parallel()

		// A non-eviction kill waits for an active pause, then retries.
		// If EndTime is extended mid-flight (simulating KeepAliveFor),
		// the retry must still proceed because it is not an eviction.
		storage, _ := setupTestStorage(t)
		ctx := t.Context()

		sbx := createTestSandbox("evict-retry-no-flag")
		sbx.StartTime = time.Now().Add(-2 * time.Hour)
		sbx.EndTime = time.Now().Add(-time.Second) // expired

		err := storage.Add(ctx, sbx)
		require.NoError(t, err)

		// Start a non-eviction pause.
		_, _, pauseCallback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
		require.NoError(t, err)
		require.NotNil(t, pauseCallback)

		// A non-eviction kill will wait for the pause, then retry.
		killDone := make(chan struct{})
		var killErr error
		var killAlreadyDone bool
		var killCallback func(context.Context, error)

		go func() {
			defer close(killDone)
			_, killAlreadyDone, killCallback, killErr = storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
		}()

		time.Sleep(50 * time.Millisecond)

		// Extend the sandbox timeout while the pause is in progress
		// (simulating KeepAliveFor extending EndTime).
		_, updateErr := sandboxtypes.UpdateRecord(ctx, storage, sbx.TeamID, sbx.SandboxID, func(s sandboxtypes.Sandbox) (sandboxtypes.Sandbox, error) {
			s.EndTime = time.Now().Add(time.Hour)

			return s, nil
		})
		require.NoError(t, updateErr)

		// Complete the pause.
		pauseCallback(ctx, nil)

		<-killDone

		// The kill should succeed because it's NOT an eviction — the
		// non-expired EndTime doesn't block a regular kill.
		require.NoError(t, killErr)
		assert.False(t, killAlreadyDone)
		require.NotNil(t, killCallback)

		got, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
		require.NoError(t, getErr)
		assert.Equal(t, sandboxtypes.StateKilling, got.State)

		killCallback(ctx, nil)
	})
}

// TestWaitForStateChange_PubSubWakesWaiterFast verifies that the PubSub notification
// path (rather than the fallback 1-second ticker) wakes up the waiter promptly.
func TestWaitForStateChange_PubSubWakesWaiterFast(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("pubsub-fast-wake")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Start a waiter
	var waitErr error
	waitDone := make(chan struct{})
	waitStarted := make(chan struct{})
	go func() {
		close(waitStarted)
		waitErr = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
		close(waitDone)
	}()

	// Ensure the waiter is subscribed before completing the transition
	<-waitStarted
	time.Sleep(50 * time.Millisecond)

	// Complete the transition — this publishes a PubSub notification
	start := time.Now()
	callback(ctx, nil)

	// The waiter should complete well before the 1-second poll interval
	select {
	case <-waitDone:
		elapsed := time.Since(start)
		require.NoError(t, waitErr)
		assert.Less(t, elapsed, 500*time.Millisecond,
			"waiter should be woken by PubSub much faster than the 1s poll interval")
	case <-time.After(2 * time.Second):
		require.Fail(t, "WaitForStateChange did not complete in time")
	}
}

// TestWaitForStateChange_MultipleWaitersPubSub verifies that multiple concurrent
// waiters are all woken promptly via the PubSub notification path.
func TestWaitForStateChange_MultipleWaitersPubSub(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("pubsub-multi-waiters")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start a transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	require.NotNil(t, callback)

	// Start multiple waiters
	numWaiters := 5
	errs := make([]error, numWaiters)
	completionTimes := make([]time.Duration, numWaiters)
	var wg sync.WaitGroup

	for i := range numWaiters {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID)
		}(i)
	}

	// Let all waiters subscribe
	time.Sleep(100 * time.Millisecond)

	// Complete the transition
	callbackTime := time.Now()
	callback(ctx, nil)

	// Wait for all
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		elapsed := time.Since(callbackTime)
		for i := range numWaiters {
			require.NoError(t, errs[i], "waiter %d should complete without error", i)
		}
		_ = completionTimes // used for timing assertion via elapsed
		assert.Less(t, elapsed, 500*time.Millisecond,
			"all waiters should be woken by PubSub much faster than the 1s poll interval")
	case <-time.After(3 * time.Second):
		require.Fail(t, "not all waiters completed in time")
	}
}

// TestCallback_PublishesNotification verifies that the transition callback publishes
// a notification to the global storage PubSub channel with the correct routing key.
func TestCallback_PublishesNotification(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("callback-publishes")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Subscribe to the global notification channel directly
	pubsub := client.Subscribe(ctx, globalStorageNotifyChannel)
	defer pubsub.Close()

	// Wait for the subscription to be ready
	time.Sleep(100 * time.Millisecond)

	// Start a transition
	_, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	require.NotNil(t, callback)

	// Read the transitionID so we can build the expected routing key
	transitionKey := transitionKeyFor(sbx.SandboxID)
	transitionID, err := client.Get(ctx, transitionKey).Result()
	require.NoError(t, err)

	resultKey := transitionResultKeyFor(sbx.SandboxID, transitionID)
	expectedRoutingKey := transitionRoutingKey(resultKey)
	require.NoError(t, client.Set(ctx, transitionWaiterKey(resultKey), "1", transitionKeyTTL).Err())

	// Complete the transition
	callback(ctx, nil)

	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	for {
		msg, err := pubsub.ReceiveMessage(readCtx)
		require.NoError(t, err)

		if msg.Payload == expectedRoutingKey {
			return
		}
	}
}

func TestCallback_SkipsNotificationWithoutWaiter(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	storage := newTestStorage(t, redis_utils.SetupInstance(t))

	sbx := createTestSandbox("callback-skips-unmarked")
	require.NoError(t, storage.Add(ctx, sbx))

	transition, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	require.False(t, alreadyDone)
	require.NotEmpty(t, transition.ID)
	require.NotNil(t, callback)

	callback(ctx, nil)

	assert.Empty(t, storage.publisher.queue)
}

// TestStartRemoving_PauseThenKill_PubSubFastWake verifies that the PubSub path
// makes the waiting kill complete faster than it would with only polling.
func TestStartRemoving_PauseThenKill_PubSubFastWake(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("pubsub-pause-kill")
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start pause
	_, _, pauseCallback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)

	// Concurrently start a kill (will wait for pause to finish)
	killDone := make(chan struct{})
	var killErr error
	var killCallback func(context.Context, error)
	go func() {
		_, _, killCallback, killErr = storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
		close(killDone)
	}()

	// Let the kill request start waiting
	time.Sleep(50 * time.Millisecond)

	// Complete the pause — PubSub should wake the kill waiter immediately
	start := time.Now()
	pauseCallback(ctx, nil)

	select {
	case <-killDone:
		elapsed := time.Since(start)
		require.NoError(t, killErr)
		require.NotNil(t, killCallback)
		assert.Less(t, elapsed, 500*time.Millisecond,
			"kill should be woken by PubSub notification, not 1s poll")
		killCallback(ctx, nil)
	case <-time.After(3 * time.Second):
		require.Fail(t, "kill did not complete in time")
	}
}

// TestWaitForTransition_StalePubSubNotification verifies that a PubSub notification
// from a previous transition does not wake a waiter for the current transition.
func TestWaitForTransition_StalePubSubNotification(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)

	sbx := createTestSandbox("stale-pubsub")
	require.NoError(t, storage.Add(t.Context(), sbx))

	// --- Transition A: pause ---
	_, _, callbackA, err := storage.startRemovingWithFinish(t.Context(), sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	require.NotNil(t, callbackA)

	// Get transition A's ID so we can craft its routing key later.
	transitionKey := transitionKeyFor(sbx.SandboxID)
	transitionIDA, err := client.Get(t.Context(), transitionKey).Result()
	require.NoError(t, err)

	// Complete transition A.
	callbackA(t.Context(), nil)

	// Restore to Running so we can start a new transition.
	_, err = sandboxtypes.UpdateRecord(t.Context(), storage, sbx.TeamID, sbx.SandboxID, func(s sandboxtypes.Sandbox) (sandboxtypes.Sandbox, error) {
		s.State = sandboxtypes.StateRunning

		return s, nil
	})
	require.NoError(t, err)

	// --- Transition B: pause again ---
	_, _, callbackB, err := storage.startRemovingWithFinish(t.Context(), sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	require.NotNil(t, callbackB)

	// Start a waiter for transition B.
	waiterDone := make(chan error, 1)
	go func() {
		waiterDone <- storage.WaitForStateChange(t.Context(), sbx.TeamID, sbx.SandboxID)
	}()

	// Let the waiter subscribe.
	time.Sleep(100 * time.Millisecond)

	// Publish a notification using transition A's routing key (stale).
	staleRoutingKey := transitionRoutingKey(transitionResultKeyFor(sbx.SandboxID, transitionIDA))
	require.NoError(t, client.Publish(t.Context(), globalStorageNotifyChannel, staleRoutingKey).Err())

	// Give time for the stale notification to be (not) delivered.
	time.Sleep(200 * time.Millisecond)

	// The waiter should still be blocking — stale key doesn't match.
	select {
	case err := <-waiterDone:
		require.Fail(t, "waiter returned prematurely on stale PubSub notification", "err: %v", err)
	default:
		// OK — still waiting
	}

	// Now complete transition B.
	callbackB(t.Context(), nil)

	select {
	case err := <-waiterDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		require.Fail(t, "waiter did not complete after transition B finished")
	}
}

// TestStartRemoving_CompletedTransitionAllowsNewTransition tests that a completed
// transition doesn't block a new transition to a different state.
func TestStartRemoving_CompletedTransitionAllowsNewTransition(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("completed-allows-new")
	sbx.State = sandboxtypes.StateRunning
	err := storage.Add(ctx, sbx)
	require.NoError(t, err)

	// Start and complete a pause transition
	_, alreadyDone, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	assert.False(t, alreadyDone)
	callback(ctx, nil)

	// Immediately try to kill - should work since pause is completed
	_, alreadyDone2, callback2, err2 := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
	require.NoError(t, err2)
	assert.False(t, alreadyDone2)
	require.NotNil(t, callback2)

	// Verify state is now Killing
	updated, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandboxtypes.StateKilling, updated.State)

	callback2(ctx, nil)
}

func TestRestoreRunning_ReinstatesClampedExpiry(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("restore-running")
	require.NoError(t, storage.Add(ctx, sbx))

	transition, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	require.True(t, transition.Sandbox.EndTime.Before(sbx.EndTime), "a pause clamps a live sandbox's expiry to now")

	restored, err := storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second})
	require.NoError(t, err)
	assert.Equal(t, sandboxtypes.StateRunning, restored.State)
	assert.WithinDuration(t, sbx.EndTime, restored.EndTime, time.Millisecond)
	assert.WithinDuration(t, time.Now().Add(10*time.Second), restored.RefusedUntil, time.Second, "the retry window is stamped on the record")
	assert.WithinDuration(t, time.Now(), restored.RefusedSince, time.Second, "the first refusal is stamped on the record")

	stored, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandboxtypes.StateRunning, stored.State)
	assert.WithinDuration(t, sbx.EndTime, stored.EndTime, time.Millisecond)

	score, err := storage.redisClient.ZScore(ctx, globalExpirationSet, sandboxExpirationMember(stored)).Result()
	require.NoError(t, err)
	assert.WithinDuration(t, sbx.EndTime, time.UnixMilli(int64(score)), time.Millisecond, "a live sandbox keeps its real expiry as its index score, never the nearer retry window")

	callback(ctx, errors.New("refused"))

	// A second refusal keeps the first refusal's stamp.
	transition, _, callback, err = storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	again, err := storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second})
	require.NoError(t, err)
	assert.WithinDuration(t, restored.RefusedSince, again.RefusedSince, time.Millisecond, "a second refusal keeps the first stamp")
	callback(ctx, errors.New("refused"))

	// A refusal long after the previous window ended starts a new episode.
	_, err = sandboxtypes.UpdateRecord(ctx, storage, sbx.TeamID, sbx.SandboxID, func(s sandboxtypes.Sandbox) (sandboxtypes.Sandbox, error) {
		s.RefusedSince = time.Now().Add(-3 * time.Hour)
		s.RefusedUntil = s.RefusedSince.Add(10 * time.Second)

		return s, nil
	})
	require.NoError(t, err)
	transition, _, callback, err = storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	fresh, err := storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second})
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), fresh.RefusedSince, time.Second, "a stale stamp is replaced, not counted against the new episode")
	callback(ctx, errors.New("refused"))
}

// A checkpoint's restore writes the placement it reports with Running, an
// absent one included, keeps the expiry, and refuses a record another
// execution took over.
func TestRestoreCheckpointed(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("restore-checkpointed")
	sbx.NetworkPlacement = &orchestrator.SandboxNetworkPlacement{ExecutionId: sbx.ExecutionID, NetworkMode: "egress-router"}
	require.NoError(t, storage.Add(ctx, sbx))
	checkpoint := func() (sandboxtypes.StateTransition, func(context.Context, error)) {
		t.Helper()
		transition, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionSnapshot})
		require.NoError(t, err)

		return transition, callback
	}

	transition, callback := checkpoint()
	restored, err := storage.RestoreCheckpointed(ctx, transition, nil)
	require.NoError(t, err)
	callback(ctx, errors.New("restored"))
	stored, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, restored, stored)
	assert.Equal(t, sandboxtypes.StateRunning, stored.State)
	assert.Nil(t, stored.NetworkPlacement, "an absent placement clears the recorded one")
	assert.WithinDuration(t, sbx.EndTime, stored.EndTime, time.Millisecond)

	transition, callback = checkpoint()
	resumed := sbx
	resumed.ExecutionID = uuid.NewString()
	require.NoError(t, storage.Add(ctx, resumed))
	_, err = storage.RestoreCheckpointed(ctx, transition, nil)
	require.ErrorIs(t, err, sandboxtypes.ErrExecutionMismatch)
	callback(ctx, errors.New("superseded"))
	stored, err = storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, resumed.ExecutionID, stored.ExecutionID)
	assert.Equal(t, resumed.NetworkPlacement.GetExecutionId(), stored.NetworkPlacement.GetExecutionId(), "the successor is untouched")
}

// A call that puts a record back can outlast its caller. Run after the transition was
// renamed, or in a later transition of the same run, it changes nothing.
func TestRestoreRunning_OnlyInTheTransitionItNames(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	pause := func(t *testing.T, sbx sandboxtypes.Sandbox) sandboxtypes.StateTransition {
		t.Helper()
		transition, _, finish, err := storage.startRemovingWithFinish(t.Context(), sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
		require.NoError(t, err)
		t.Cleanup(func() { finish(context.WithoutCancel(t.Context()), errors.New("given up")) })

		return transition
	}

	t.Run("renamed while it waited for the record", func(t *testing.T) {
		t.Parallel()

		sbx := createTestSandbox("restore-renamed")
		require.NoError(t, storage.Add(t.Context(), sbx))
		transition := pause(t, sbx)
		record, token, err := storage.BeginUpdate(t.Context(), sbx.TeamID, sbx.SandboxID)
		require.NoError(t, err)
		late := make(chan error, 1)
		go func() {
			_, err := storage.RestoreRunning(t.Context(), transition, sandboxtypes.RestoreOpts{})
			late <- err
		}()
		record.TransitionID = transition.ID + "/renamed"
		renamed, err := storage.CommitUpdate(t.Context(), sbx.TeamID, sbx.SandboxID, token, record)
		require.NoError(t, err)

		require.ErrorIs(t, <-late, sandboxtypes.ErrRestoreConflict)
		stored, err := storage.Get(t.Context(), sbx.TeamID, sbx.SandboxID)
		require.NoError(t, err)
		assert.Equal(t, sandboxtypes.StatePausing, stored.State)
		assert.Equal(t, renamed.TransitionID, stored.TransitionID)

		transition.Sandbox = renamed
		restored, err := storage.RestoreRunning(t.Context(), transition, sandboxtypes.RestoreOpts{})
		require.NoError(t, err, "the owner of the new name puts it back")
		assert.Empty(t, restored.TransitionID)
	})

	t.Run("in a later transition of an overdue run", func(t *testing.T) {
		t.Parallel()

		// Its expiry is not moved, so nothing else tells the two transitions apart.
		sbx := createTestSandbox("restore-later")
		sbx.EndTime = time.Now().Add(-time.Minute)
		require.NoError(t, storage.Add(t.Context(), sbx))
		first, _, finish, err := storage.startRemovingWithFinish(t.Context(), sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
		require.NoError(t, err)
		_, err = storage.RestoreRunning(t.Context(), first, sandboxtypes.RestoreOpts{})
		require.NoError(t, err)
		finish(t.Context(), sandboxtypes.ErrTransitionRestored)
		pause(t, sbx)

		_, err = storage.RestoreRunning(t.Context(), first, sandboxtypes.RestoreOpts{})
		require.ErrorIs(t, err, sandboxtypes.ErrRestoreConflict)
	})

	t.Run("sent by a replica without the field", func(t *testing.T) {
		t.Parallel()

		sbx := createTestSandbox("restore-old-client")
		require.NoError(t, storage.Add(t.Context(), sbx))
		transition := pause(t, sbx)
		transition.Sandbox.TransitionID = ""
		_, err := storage.RestoreRunning(t.Context(), transition, sandboxtypes.RestoreOpts{})
		require.NoError(t, err)
	})

	t.Run("in a record that such a replica wrote", func(t *testing.T) {
		t.Parallel()

		sbx := createTestSandbox("restore-old-record")
		require.NoError(t, storage.Add(t.Context(), sbx))
		transition := pause(t, sbx)
		_, err := sandboxtypes.UpdateRecord(t.Context(), storage, sbx.TeamID, sbx.SandboxID, func(s sandboxtypes.Sandbox) (sandboxtypes.Sandbox, error) {
			s.TransitionID = ""

			return s, nil
		})
		require.NoError(t, err)
		_, err = storage.RestoreRunning(t.Context(), transition, sandboxtypes.RestoreOpts{})
		require.NoError(t, err)
	})
}

func TestRestoreRunning_RefusesOtherStates(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("restore-running-killing")
	require.NoError(t, storage.Add(ctx, sbx))

	transition, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	defer callback(ctx, nil)
	_, err = sandboxtypes.UpdateRecord(ctx, storage, sbx.TeamID, sbx.SandboxID, func(s sandboxtypes.Sandbox) (sandboxtypes.Sandbox, error) {
		s.State = sandboxtypes.StateKilling

		return s, nil
	})
	require.NoError(t, err)

	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second})
	require.Error(t, err)

	stored, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandboxtypes.StateKilling, stored.State, "a mismatched state leaves the record untouched")
}

// A pause whose record was removed and the ID reclaimed by a resume must not
// have its rollback land on the new incarnation.
func TestRestoreRunning_RefusesAnotherExecution(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("restore-running-replaced")
	require.NoError(t, storage.Add(ctx, sbx))

	transition, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	callback(ctx, nil)

	// What a resume does: same ID, new execution, an Add under both form locks.
	resumed := sbx
	resumed.ExecutionID = uuid.NewString()
	resumed.State = sandboxtypes.StatePausing
	resumed.EndTime = time.Now().Add(time.Hour)
	require.NoError(t, storage.Add(ctx, resumed))

	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second})
	require.ErrorIs(t, err, sandboxtypes.ErrExecutionMismatch)

	stored, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, resumed.ExecutionID, stored.ExecutionID)
	assert.Equal(t, sandboxtypes.StatePausing, stored.State, "the incarnation that reclaimed the ID is untouched")
	assert.WithinDuration(t, resumed.EndTime, stored.EndTime, time.Millisecond)

	transition.Sandbox.ExecutionID = ""
	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{})
	require.ErrorIs(t, err, sandboxtypes.ErrExecutionMismatch, "an empty pin does not match a record that carries an execution")
}

func TestStorage_RecordWithoutNetworkPlacement(t *testing.T) {
	t.Parallel()

	storage, client := setupTestStorage(t)
	ctx := t.Context()

	teamID := uuid.New()
	old := `{"sandboxID":"sbx-old","teamID":"` + teamID.String() + `","executionID":"exec-1","nodeID":"node-1","state":"running"}`
	require.NoError(t, client.Set(ctx, recordKey("sbx-old"), old, time.Minute).Err())

	got, err := storage.Get(ctx, teamID, "sbx-old")
	require.NoError(t, err)
	assert.Equal(t, "exec-1", got.ExecutionID)
	assert.Nil(t, got.NetworkPlacement)
}

// A write that bypasses the storage lock, as a replica whose lock expired
// makes, can replace the record before the CAS: the restore reads again and
// finds the successor, which it leaves alone. Add waits for the lock, so the
// successor is written directly.
func TestRestoreRunning_RefusesWhenTheRecordChangesUnderIt(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	sbx := createTestSandbox("restore-cas-live")
	resumed := sbx
	resumed.ExecutionID = uuid.NewString()
	resumed.State = sandboxtypes.StateRunning
	successorData, err := json.Marshal(resumed)
	require.NoError(t, err)

	// AddHook is not safe once the client is in use, so the hook goes in
	// before the storage starts; its body only runs from RestoreRunning below.
	var storage *Storage
	client := redis_utils.SetupInstance(t)
	var replaced atomic.Bool
	client.AddHook(cmdHook{process: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
		if cmd.Name() == "evalsha" && cmd.Args()[1] == restoreSandboxScript.Hash() && replaced.CompareAndSwap(false, true) {
			if err := client.Set(ctx, recordKey(sbx.SandboxID), successorData, 0).Err(); err != nil {
				return err
			}
		}

		return next(ctx, cmd)
	}})
	storage = newTestStorage(t, client)
	go storage.Start(ctx)
	t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })

	require.NoError(t, storage.Add(ctx, sbx))
	transition, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	callback(ctx, nil)

	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second})
	require.ErrorIs(t, err, sandboxtypes.ErrExecutionMismatch)

	stored, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, resumed.ExecutionID, stored.ExecutionID)
	assert.Equal(t, sandboxtypes.StateRunning, stored.State)
	assert.True(t, stored.RefusedUntil.IsZero(), "the refusal window belongs to the old incarnation")
	after, err := client.Get(ctx, recordKey(sbx.SandboxID)).Bytes()
	require.NoError(t, err)
	assert.Equal(t, successorData, after)
}

// A rewrite of the same execution's record under the CAS, which no writer
// does today, is not a successor: the restore reads again and restores what
// was written. One that keeps changing is reported as a conflict.
func TestRestoreRunning_RetriesOnceWhenTheSameExecutionIsRewritten(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		rewrites int
		err      error
	}{
		{name: "rewritten once", rewrites: 1},
		{name: "rewritten under every compare", rewrites: 2, err: sandboxtypes.ErrRestoreConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			sbx := createTestSandbox("restore-cas-rewrite")
			key := recordKey(sbx.SandboxID)
			client := redis_utils.SetupInstance(t)
			var rewrites atomic.Int32
			client.AddHook(cmdHook{process: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
				if cmd.Name() == "evalsha" && cmd.Args()[1] == restoreSandboxScript.Hash() && int(rewrites.Add(1)) <= tc.rewrites {
					data, err := client.Get(ctx, key).Bytes()
					if err != nil {
						return err
					}
					var current sandboxtypes.Sandbox
					if err := json.Unmarshal(data, &current); err != nil {
						return err
					}
					current.Metadata = map[string]string{"rewrite": strconv.Itoa(int(rewrites.Load()))}
					rewritten, err := json.Marshal(current)
					if err != nil {
						return err
					}
					if err := client.Set(ctx, key, rewritten, redis.KeepTTL).Err(); err != nil {
						return err
					}
				}

				return next(ctx, cmd)
			}})
			storage := newTestStorage(t, client)
			go storage.Start(ctx)
			t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })

			require.NoError(t, storage.Add(ctx, sbx))
			transition, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionSnapshot})
			require.NoError(t, err)
			defer callback(ctx, sandboxtypes.ErrSkipRestore)

			restored, err := storage.RestoreCheckpointed(ctx, transition, nil)
			stored, getErr := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
			require.NoError(t, getErr)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
				assert.Equal(t, sandboxtypes.StateSnapshotting, stored.State)

				return
			}
			require.NoError(t, err)
			assert.Equal(t, restored, stored)
			assert.Equal(t, sandboxtypes.StateRunning, stored.State)
			assert.Equal(t, map[string]string{"rewrite": "1"}, stored.Metadata, "the restore kept the rewrite it read again")
		})
	}
}

type transitionReadKey struct{}

type transitionRead struct {
	key    string
	signal func()
}

// readsTransition tags ctx so transitionReadHook closes the returned channel once a call under it has read sbx's in-flight transition:
// from then on it waits for that transition's result.
func readsTransition(ctx context.Context, sbx sandboxtypes.Sandbox) (context.Context, <-chan struct{}) {
	read := make(chan struct{})
	var once sync.Once

	return context.WithValue(ctx, transitionReadKey{}, transitionRead{
		key:    transitionKeyFor(sbx.SandboxID),
		signal: func() { once.Do(func() { close(read) }) },
	}), read
}

// transitionReadHook signals the read readsTransition tagged a context with.
var transitionReadHook = cmdHook{process: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
	err := next(ctx, cmd)
	// The test client namespaces every key with a prefix.
	if read, ok := ctx.Value(transitionReadKey{}).(transitionRead); ok && err == nil && cmd.Name() == "get" && strings.HasSuffix(fmt.Sprint(cmd.Args()[1]), read.key) {
		read.signal()
	}

	return err
}}

func awaitTransitionRead(t *testing.T, read <-chan struct{}, who string) {
	t.Helper()

	select {
	case <-read:
	case <-time.After(5 * time.Second):
		require.Fail(t, who+" never read the in-flight transition")
	}
}

// A pause transition restored over the unsupported refusal reaches its
// waiters as a restored transition, and a joining pause gets the permanent
// refusal rather than the retryable one.
func TestRestoredUnsupportedTransition_JoinerGetsThePermanentRefusal(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t, transitionReadHook)
	ctx := t.Context()

	sbx := createTestSandbox("restored-unsupported")
	require.NoError(t, storage.Add(ctx, sbx))

	transition, _, finish, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause, FilesystemOnly: true})
	require.NoError(t, err)

	waiterCtx, waiterRead := readsTransition(ctx, sbx)
	waiter := make(chan error, 1)
	go func() { waiter <- storage.WaitForStateChange(waiterCtx, sbx.TeamID, sbx.SandboxID) }()
	joinerCtx, joinerRead := readsTransition(ctx, sbx)
	joiner := make(chan error, 1)
	go func() {
		_, _, _, jerr := storage.startRemovingWithFinish(joinerCtx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause, FilesystemOnly: true})
		joiner <- jerr
	}()
	awaitTransitionRead(t, waiterRead, "the waiter")
	awaitTransitionRead(t, joinerRead, "the joiner")

	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{})
	require.NoError(t, err)
	finish(ctx, &sandboxtypes.RestoredTransitionError{Refusal: sandboxtypes.PauseUnsupportedError{}})

	select {
	case werr := <-waiter:
		require.ErrorIs(t, werr, sandboxtypes.ErrTransitionRestored)
	case <-time.After(5 * time.Second):
		require.Fail(t, "waiter did not wake")
	}
	select {
	case jerr := <-joiner:
		require.ErrorIs(t, jerr, sandboxtypes.PauseUnsupportedError{}, "a joining pause must see the permanent refusal, never the retryable one")
		require.NotErrorIs(t, jerr, sandboxtypes.PauseQueueExhaustedError{})
	case <-time.After(5 * time.Second):
		require.Fail(t, "joiner did not wake")
	}

	restored, err := storage.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)
	require.Equal(t, sandboxtypes.StateRunning, restored.State)
}

// A memory pause that joins a filesystem-only pause refused as unsupported is
// not told it is unsupported: its own kind is one the guest takes, so it gets the
// retryable refusal and succeeds on its retry against the restored record.
func TestRestoredUnsupportedTransition_MemoryJoinerMayRetry(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t, transitionReadHook)
	ctx := t.Context()

	sbx := createTestSandbox("restored-unsupported-memory-joiner")
	require.NoError(t, storage.Add(ctx, sbx))

	transition, _, finish, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause, FilesystemOnly: true})
	require.NoError(t, err)

	joinerCtx, joinerRead := readsTransition(ctx, sbx)
	joiner := make(chan error, 1)
	go func() {
		_, _, _, jerr := storage.startRemovingWithFinish(joinerCtx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
		joiner <- jerr
	}()
	awaitTransitionRead(t, joinerRead, "the joiner")

	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{})
	require.NoError(t, err)
	finish(ctx, &sandboxtypes.RestoredTransitionError{Refusal: sandboxtypes.PauseUnsupportedError{}})

	select {
	case jerr := <-joiner:
		require.ErrorIs(t, jerr, sandboxtypes.PauseQueueExhaustedError{}, "a memory pause may retry")
		require.NotErrorIs(t, jerr, sandboxtypes.PauseUnsupportedError{})
	case <-time.After(5 * time.Second):
		require.Fail(t, "joiner did not wake")
	}

	_, _, retryFinish, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err, "the retry pauses the restored record")
	retryFinish(ctx, nil)
}

// A pause transition finished with ErrTransitionRestored reaches its waiters
// typed: a plain waiter learns the state changed back, a joining pause gets
// the retryable refusal instead of a success, and a joining kill proceeds.
func TestRestoredTransition_WaitersJoinersAndKillers(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("restored-waiters")
	require.NoError(t, storage.Add(ctx, sbx))

	transition, _, finish, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)

	waiter := make(chan error, 1)
	go func() { waiter <- storage.WaitForStateChange(ctx, sbx.TeamID, sbx.SandboxID) }()
	joiner := make(chan error, 1)
	go func() {
		_, _, _, jerr := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
		joiner <- jerr
	}()
	killer := make(chan error, 1)
	go func() {
		_, _, kfinish, kerr := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
		if kerr == nil {
			kfinish(ctx, nil)
		}
		killer <- kerr
	}()
	time.Sleep(200 * time.Millisecond)

	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{})
	require.NoError(t, err)
	finish(ctx, sandboxtypes.ErrTransitionRestored)

	select {
	case werr := <-waiter:
		require.ErrorIs(t, werr, sandboxtypes.ErrTransitionRestored)
	case <-time.After(5 * time.Second):
		require.Fail(t, "waiter did not wake")
	}
	select {
	case jerr := <-joiner:
		require.ErrorIs(t, jerr, sandboxtypes.PauseQueueExhaustedError{}, "a joining pause must see the refusal, never a success")
	case <-time.After(5 * time.Second):
		require.Fail(t, "joiner did not wake")
	}
	select {
	case kerr := <-killer:
		require.NoError(t, kerr, "a joining kill retries against the restored Running record")
	case <-time.After(5 * time.Second):
		require.Fail(t, "killer did not wake")
	}
}

// A held sandbox must not occupy the expired scan window: the restore moves
// its index score to the retry time, and it comes back once that passes.
func TestRestoreRunning_HeldSandboxLeavesTheExpiredWindow(t *testing.T) {
	t.Parallel()

	storage, _ := setupTestStorage(t)
	ctx := t.Context()

	sbx := createTestSandbox("restore-held")
	sbx.EndTime = time.Now().Add(-time.Minute) // already expired, as an evicted sandbox is
	require.NoError(t, storage.Add(ctx, sbx))

	transition, _, callback, err := storage.startRemovingWithFinish(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)

	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 400 * time.Millisecond})
	require.NoError(t, err)
	callback(ctx, errors.New("refused"))

	items, err := storage.ExpiredItems(ctx)
	require.NoError(t, err)
	for _, it := range items {
		assert.NotEqual(t, sbx.SandboxID, it.SandboxID, "inside its retry window the sandbox is out of the expired set")
	}

	require.Eventually(t, func() bool {
		items, err := storage.ExpiredItems(ctx)
		if err != nil {
			return false
		}
		for _, it := range items {
			if it.SandboxID == sbx.SandboxID {
				return true
			}
		}

		return false
	}, 3*time.Second, 50*time.Millisecond, "once the window passes the sandbox is expired again")
}

// waitForTransitionWaiters blocks until n waiters subscribed to the sandbox's
// pending transition: finished first, it leaves them nothing to wait for.
func waitForTransitionWaiters(t *testing.T, storage *Storage, client redis.UniversalClient, sbx sandboxtypes.Sandbox, n int) {
	t.Helper()

	id := pendingTransitionID(t, client, sbx.SandboxID)
	waitForRegisteredWaiters(t, storage.subManager, transitionRoutingKey(transitionResultKeyFor(sbx.SandboxID, id)), n)
}

// pendingTransitionID reads the ID the sandbox's transition marker holds.
func pendingTransitionID(t *testing.T, client redis.UniversalClient, sandboxID string) string {
	t.Helper()

	id, err := client.Get(t.Context(), transitionKeyFor(sandboxID)).Result()
	require.NoError(t, err)
	require.NotEmpty(t, id)

	return id
}

// Without a record, as on the kill path, where the record goes before the
// transition finishes, the wait still finds the marker.
func TestWaitFindsMarkerWithoutRecord(t *testing.T) {
	t.Parallel()

	client := redis_utils.SetupInstance(t)
	storage := newTestStorage(t, client)
	startNotifications(t, storage)
	teamID := uuid.New()
	sbx := newRecord(teamID, "sbx-no-record")
	key := addRecord(t, storage, sbx)
	_, _, finish, err := storage.startRemovingWithFinish(t.Context(), teamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionKill})
	require.NoError(t, err)
	id := pendingTransitionID(t, client, sbx.SandboxID)
	require.NoError(t, client.Del(t.Context(), key).Err())

	waiter := make(chan error, 1)
	go func() { waiter <- storage.WaitForStateChange(t.Context(), teamID, sbx.SandboxID) }()
	waitForRegisteredWaiters(t, storage.subManager, transitionRoutingKey(transitionResultKeyFor(sbx.SandboxID, id)), 1)

	finish(t.Context(), nil)
	requireNoErrorFromChannel(t, waiter)
}

// A wait holds the ID of the transition it joined. The first transition
// fails after a waiter joined it, and a successor's transition for the same
// sandbox ID replaces the marker before the waiter looks again. The waiter
// returns the first transition's failure, not the successor's empty result.
func TestWaitCarriesTransitionID(t *testing.T) {
	t.Parallel()

	client := redis_utils.SetupInstance(t)
	// No notifications: the fallback poll is the waiter's only wake-up, so the
	// successor is in place before the waiter looks again.
	storage := newTestStorage(t, client)
	teamID := uuid.New()
	sbx := newRecord(teamID, "sbx-carried")
	addRecord(t, storage, sbx)
	_, _, finish, err := storage.startRemovingWithFinish(t.Context(), teamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	first := pendingTransitionID(t, client, sbx.SandboxID)

	waiter := make(chan error, 1)
	go func() { waiter <- storage.WaitForStateChange(t.Context(), teamID, sbx.SandboxID) }()
	waitForRegisteredWaiters(t, storage.subManager, transitionRoutingKey(transitionResultKeyFor(sbx.SandboxID, first)), 1)
	// Past the waiter's first look at the marker, well before its first poll.
	time.Sleep(50 * time.Millisecond)

	finish(t.Context(), errors.New("boom"))
	addRecord(t, storage, newRecord(teamID, sbx.SandboxID))
	_, _, finishSuccessor, err := storage.startRemovingWithFinish(t.Context(), teamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)
	second := pendingTransitionID(t, client, sbx.SandboxID)

	select {
	case err := <-waiter:
		require.ErrorContains(t, err, "boom")
	case <-time.After(5 * time.Second):
		require.Fail(t, "the waiter never returned")
	}
	require.Equal(t, second, pendingTransitionID(t, client, sbx.SandboxID), "the successor's transition is still pending")
	finishSuccessor(t.Context(), nil)
}
