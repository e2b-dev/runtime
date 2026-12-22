package handlers

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func TestSandboxesConnect(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox is extended and not resumed", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		starts := f.resumable(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		before := time.Now()
		sbx, resumed, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{Timeout: new(30 * time.Minute)})

		require.NoError(t, err)
		assert.False(t, resumed)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		assert.False(t, sbx.EndTime.Before(before.Add(30*time.Minute)))
		assert.True(t, sbx.EndTime.Equal(f.endTime(t, sandboxID)))
		assert.Zero(t, starts.calls)
	})

	t.Run("a running sandbox's later end time stays", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		f.resumable(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))
		_, err := NewSandboxesService(f.api).SetTimeout(t.Context(), f.teamID, sandboxID, time.Hour)
		require.NoError(t, err)
		later := f.endTime(t, sandboxID)

		sbx, _, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{Timeout: new(time.Minute)})

		require.NoError(t, err)
		assert.True(t, sbx.EndTime.Equal(later), "%s != %s", sbx.EndTime, later)
		assert.True(t, f.endTime(t, sandboxID).Equal(later))
	})

	t.Run("a client ID suffix is dropped", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		f.resumable(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		sbx, _, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID+"-6532622b", sandboxes.ConnectRequest{})

		require.NoError(t, err)
		assert.Equal(t, sandboxID, sbx.SandboxID)
	})

	t.Run("a paused sandbox is resumed for the timeout", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		sbx, resumed, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{Timeout: new(10 * time.Minute)})

		require.NoError(t, err)
		assert.True(t, resumed)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		require.Equal(t, 1, starts.calls)
		assert.True(t, starts.isResume)
		assert.Equal(t, 10*time.Minute, starts.timeout)
	})

	t.Run("an unset timeout takes the default of the v2 route", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		_, _, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{})

		require.NoError(t, err)
		assert.Equal(t, sandbox.SandboxTimeoutDefaultV2, starts.timeout)
	})

	t.Run("a timeout the REST route refuses is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)
		service := NewSandboxesService(f.api)

		_, _, err := service.Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{Timeout: new(time.Duration(0))})
		requireAPIError(t, err, http.StatusBadRequest, "Timeout must be greater than 0")

		_, _, err = service.Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{Timeout: new(f.teamMaxLifetime(t) + time.Hour)})
		requireAPIError(t, err, http.StatusBadRequest, fmt.Sprintf("Timeout cannot be greater than %d hours", f.team.Limits.MaxLengthHours))

		assert.Zero(t, starts.calls)
	})

	t.Run("a timeout counts in whole seconds, rounded up", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		_, resumed, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{Timeout: new(1500 * time.Millisecond)})

		require.NoError(t, err)
		assert.True(t, resumed)
		assert.Equal(t, 2*time.Second, starts.timeout)
	})

	t.Run("a negative timeout is refused as zero", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)
		service := NewSandboxesService(f.api)

		for _, timeout := range []time.Duration{-time.Second, -(1<<32 - 5) * time.Second, math.MinInt64} {
			_, _, err := service.Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{Timeout: new(timeout)})
			requireAPIError(t, err, http.StatusBadRequest, "Timeout must be greater than 0")
		}
		assert.Zero(t, starts.calls)
	})

	t.Run("another team's running sandbox is not found and keeps its end time", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		starts := f.resumable(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))
		endTime := f.endTime(t, sandboxID)

		_, _, err := NewSandboxesService(f.api).Connect(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID, sandboxes.ConnectRequest{Timeout: new(time.Hour)})

		apiErr, ok := errors.AsType[*api.APIError](err)
		require.True(t, ok, "%T: %v", err, err)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.True(t, endTime.Equal(f.endTime(t, sandboxID)))
		assert.Zero(t, starts.calls)
	})

	t.Run("another team's paused sandbox is not found and not resumed", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		_, _, err := NewSandboxesService(f.api).Connect(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID, sandboxes.ConnectRequest{})

		apiErr, ok := errors.AsType[*api.APIError](err)
		require.True(t, ok, "%T: %v", err, err)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Zero(t, starts.calls)
	})

	t.Run("resume parameters for a running sandbox are ignored", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		starts := f.resumable(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		sbx, resumed, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{
			Memory: new(false), MemoryMB: new(int32(4096)), CPUCount: new(int32(4)),
		})

		require.NoError(t, err)
		assert.False(t, resumed)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		assert.Zero(t, starts.calls)
	})

	t.Run("a pausing sandbox is waited for, then resumed", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)
		stub := &transitionStub{paused: true}
		f.api.connectBackendOverride = stub

		_, resumed, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{})

		require.NoError(t, err)
		assert.True(t, resumed)
		assert.Equal(t, 2, stub.keepAlive)
		assert.Equal(t, 1, starts.calls)
	})

	t.Run("a pause that is restored is waited for and the sandbox is not resumed", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := "i" + id.Generate()
		stub := &transitionStub{
			running: sandbox.Sandbox{SandboxID: sandboxID, TeamID: f.teamID, State: sandbox.StateRunning},
			waitErr: sandbox.ErrTransitionRestored,
		}
		f.api.connectBackendOverride = stub

		sbx, resumed, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{})

		require.NoError(t, err)
		assert.False(t, resumed)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, 1, stub.extended)
		assert.Zero(t, starts.calls)
	})

	t.Run("a sandbox being killed is a conflict", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		starts := f.resumable(t)
		sandboxID := f.started(t, sandbox.StateKilling, time.Now(), f.teamMaxLifetime(t))

		_, _, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{})

		requireAPIError(t, err, http.StatusConflict, utils.SandboxChangingStateMsg(sandboxID, sandbox.StateKilling))
		apiErr, _ := errors.AsType[*api.APIError](err)
		require.ErrorIs(t, apiErr.Err, sandbox.ErrSandboxKilled)
		assert.Zero(t, starts.calls)
	})

	t.Run("an unknown sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		starts := f.resumable(t)
		sandboxID := "i" + id.Generate()

		_, _, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, sandboxID, sandboxes.ConnectRequest{})

		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
		assert.Zero(t, starts.calls)
	})

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.resumable(t)

		_, _, err := NewSandboxesService(f.api).Connect(t.Context(), f.teamID, "a-b-c", sandboxes.ConnectRequest{})

		requireAPIError(t, err, http.StatusBadRequest, "Invalid sandbox ID")
	})
}
