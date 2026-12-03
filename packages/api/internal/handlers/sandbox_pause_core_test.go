package handlers

import (
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func TestPauseSandbox(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	redisClient := redis_utils.SetupInstance(t)
	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)

	notRunning := func(t *testing.T) *APIStore {
		t.Helper()

		return &APIStore{
			snapshotCache:        snapshotcache.NewSnapshotCache(db.SqlcClient, redisClient),
			pauseBackendOverride: pauseBackendStub{err: orchestrator.ErrSandboxNotFound},
		}
	}

	t.Run("pauses a running sandbox with the requested options", func(t *testing.T) {
		t.Parallel()

		var opts sandbox.RemoveOpts
		store := &APIStore{pauseBackendOverride: pauseBackendStub{opts: &opts}}

		apiErr := store.pauseSandbox(t.Context(), teamID, "i"+id.Generate(), pauseOptions{filesystemOnly: true})

		require.Nil(t, apiErr)
		assert.Equal(t, sandbox.StateActionPause, opts.Action)
		assert.True(t, opts.WaitForLifecycleHold)
		assert.True(t, opts.FilesystemOnly)
		assert.False(t, opts.RequireEnvdHealthy)
	})

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		store := &APIStore{pauseBackendOverride: pauseBackendStub{}}

		apiErr := store.pauseSandbox(t.Context(), teamID, "a-b-c", pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Code)
		assert.Error(t, apiErr.Err)
	})

	t.Run("a sandbox with no snapshot is not found", func(t *testing.T) {
		t.Parallel()

		sandboxID := "i" + id.Generate()

		apiErr := notRunning(t).pauseSandbox(t.Context(), teamID, sandboxID, pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
		assert.ErrorIs(t, apiErr.Err, orchestrator.ErrSandboxNotFound)
	})

	t.Run("another team's snapshot is not found", func(t *testing.T) {
		t.Parallel()

		sandboxID := "i" + id.Generate()
		testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), sandboxID, teamID, baseTemplateID)

		apiErr := notRunning(t).pauseSandbox(t.Context(), uuid.New(), sandboxID, pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
	})

	t.Run("an already paused sandbox is a conflict", func(t *testing.T) {
		t.Parallel()

		sandboxID := "i" + id.Generate()
		testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), sandboxID, teamID, baseTemplateID)

		apiErr := notRunning(t).pauseSandbox(t.Context(), teamID, sandboxID, pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
		assert.Contains(t, apiErr.ClientMsg, "is already paused")
	})

	t.Run("a held sandbox is unavailable", func(t *testing.T) {
		t.Parallel()

		store := &APIStore{pauseBackendOverride: pauseBackendStub{err: orchestrator.ErrSandboxLifecycleHeld}}

		apiErr := store.pauseSandbox(t.Context(), teamID, "i"+id.Generate(), pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
		assert.ErrorIs(t, apiErr.Err, orchestrator.ErrSandboxLifecycleHeld)
	})

	t.Run("a resumed execution is a conflict", func(t *testing.T) {
		t.Parallel()

		store := &APIStore{pauseBackendOverride: pauseBackendStub{err: orchestrator.ErrExecutionChanged}}

		apiErr := store.pauseSandbox(t.Context(), teamID, "i"+id.Generate(), pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
	})

	t.Run("an unknown failure is an internal error", func(t *testing.T) {
		t.Parallel()

		store := &APIStore{pauseBackendOverride: pauseBackendStub{err: errors.New("node unreachable")}}

		apiErr := store.pauseSandbox(t.Context(), teamID, "i"+id.Generate(), pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
		assert.Equal(t, "Error pausing sandbox", apiErr.ClientMsg)
	})

	t.Run("a pause over the rate limit is refused before the sandbox is touched", func(t *testing.T) {
		t.Parallel()

		limiter := newPauseLimiter(t, redisClient, map[string]int{"limit": 1, "period_s": 60})
		sandboxID := "i" + id.Generate()

		first := runningExecution("first")
		require.Nil(t, (&APIStore{pauseLimiter: limiter, pauseBackendOverride: first}).pauseSandbox(t.Context(), teamID, sandboxID, pauseOptions{}))
		assert.Equal(t, 1, first.pausedCount())

		second := runningExecution("second")
		apiErr := (&APIStore{pauseLimiter: limiter, pauseBackendOverride: second}).pauseSandbox(t.Context(), teamID, sandboxID, pauseOptions{})

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusTooManyRequests, apiErr.Code)
		assert.Zero(t, second.pausedCount())
		var limitErr pauseRateLimitedError
		require.ErrorAs(t, apiErr.Err, &limitErr)
		assert.Positive(t, limitErr.retryAfterSeconds())
	})
}
