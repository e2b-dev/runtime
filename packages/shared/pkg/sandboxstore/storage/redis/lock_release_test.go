package redis

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

// A restore answers by its caller's deadline, also when the store hangs on the
// release of the lock: the pauses that joined are told a success soon after it.
func TestRestoreRunning_LockReleaseKeepsTheDeadline(t *testing.T) {
	t.Parallel()

	var hangs atomic.Bool
	storage, _ := setupTestStorage(t, cmdHook{process: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
		if !hangs.Load() || cmd.Name() != "evalsha" || cmd.Args()[1] != releaseLockScript.Hash() {
			return next(ctx, cmd)
		}
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Second):
		}
		err := errors.New("store stalled")
		cmd.SetErr(err)

		return err
	}})
	sbx := createTestSandbox("release-deadline")
	require.NoError(t, storage.Add(t.Context(), sbx))
	transition, _, err := storage.BeginRemoving(t.Context(), sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause})
	require.NoError(t, err)

	hangs.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	started := time.Now()
	_, err = storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: time.Second})
	require.NoError(t, err)
	assert.Less(t, time.Since(started), 4*time.Second)
}

func TestLockReleaseContext(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		left, completion, want time.Duration
	}{
		"time left":                           {left: time.Minute, want: time.Minute},
		"almost none left":                    {left: time.Millisecond, want: lockReleaseMinTime},
		"over":                                {left: -time.Minute, want: lockReleaseMinTime},
		"a caller without a limit":            {},
		"time left, but a completion timeout": {left: time.Minute, completion: 3 * time.Second, want: 3 * time.Second},
		"over, with a completion timeout":     {left: -time.Minute, completion: 3 * time.Second, want: 3 * time.Second},
		"only a completion timeout":           {completion: 3 * time.Second, want: 3 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			if tc.left != 0 {
				ctx, cancel = context.WithTimeout(t.Context(), tc.left)
			}
			cancel()
			if tc.completion != 0 {
				ctx = sandboxtypes.WithCompletionTimeout(ctx, tc.completion)
			}
			releaseCtx, done := lockReleaseContext(ctx)
			defer done()
			require.NoError(t, releaseCtx.Err(), "a caller that went away does not leave the lock behind")
			deadline, ok := releaseCtx.Deadline()
			require.Equal(t, tc.want != 0, ok)
			if ok {
				assert.WithinDuration(t, time.Now().Add(tc.want), deadline, 500*time.Millisecond)
			}
		})
	}
}
