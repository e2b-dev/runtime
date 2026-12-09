package handlers

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func newTimeoutFixture(t *testing.T) killFixture {
	t.Helper()

	f := newKillFixture(t)
	node := nodemanager.NewTestNode("test-node", "ready", 0, 4)
	node.ClusterID = consts.LocalClusterID
	f.api.orchestrator = orchestrator.NewTestOrchestratorWithStore(f.store, node)

	return f
}

func (f killFixture) teamMaxLifetime(t *testing.T) time.Duration {
	t.Helper()

	require.Positive(t, f.team.Limits.MaxLengthHours)

	return time.Duration(f.team.Limits.MaxLengthHours) * time.Hour
}

func (f killFixture) started(t *testing.T, state sandbox.State, startTime time.Time, maxLifetime time.Duration) string {
	t.Helper()

	sandboxID := "i" + id.Generate()
	require.NoError(t, f.store.Add(t.Context(), sandbox.Sandbox{
		SandboxID:         sandboxID,
		TemplateID:        f.base,
		ExecutionID:       uuid.NewString(),
		TeamID:            f.teamID,
		BaseTemplateID:    f.base,
		MaxInstanceLength: maxLifetime,
		StartTime:         startTime,
		EndTime:           startTime.Add(time.Minute),
		VCpu:              2,
		RamMB:             512,
		NodeID:            "test-node",
		State:             state,
	}, nil))

	return sandboxID
}

func (f killFixture) endTime(t *testing.T, sandboxID string) time.Time {
	t.Helper()

	sbx, err := f.store.Get(t.Context(), f.teamID, sandboxID)
	require.NoError(t, err)

	return sbx.EndTime
}

func TestSetSandboxTimeout(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox ends the timeout from now", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		before := time.Now()
		endTime, apiErr := f.api.setSandboxTimeout(t.Context(), f.teamID, sandboxID, 10*time.Minute)
		after := time.Now()

		require.Nil(t, apiErr)
		assert.False(t, endTime.Before(before.Add(10*time.Minute)))
		assert.False(t, endTime.After(after.Add(10*time.Minute)))
		assert.True(t, endTime.Equal(f.endTime(t, sandboxID)))
	})

	t.Run("a timeout past the team's max lifetime is capped", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		maxLifetime := f.teamMaxLifetime(t)
		startTime := time.Now().Add(-maxLifetime / 2).Truncate(time.Second)
		sandboxID := f.started(t, sandbox.StateRunning, startTime, maxLifetime)

		endTime, apiErr := f.api.setSandboxTimeout(t.Context(), f.teamID, sandboxID, 2*maxLifetime)

		require.Nil(t, apiErr)
		assert.True(t, endTime.Equal(startTime.Add(maxLifetime)), "%s != %s", endTime, startTime.Add(maxLifetime))
		assert.True(t, endTime.Equal(f.endTime(t, sandboxID)))
	})

	t.Run("a sandbox past its max lifetime is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now().Add(-2*time.Hour), time.Hour)

		_, apiErr := f.api.setSandboxTimeout(t.Context(), f.teamID, sandboxID, time.Minute)

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Code)
		assert.Equal(t, "Max instance length exceeded", apiErr.ClientMsg)
		require.ErrorIs(t, apiErr.Err, sandboxes.ErrMaxLifetimeExceeded)
	})

	t.Run("an unknown sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := "i" + id.Generate()

		_, apiErr := f.api.setSandboxTimeout(t.Context(), f.teamID, sandboxID, time.Minute)

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
	})

	t.Run("another team's sandbox is not found and keeps its end time", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))
		endTime := f.endTime(t, sandboxID)

		_, apiErr := f.api.setSandboxTimeout(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID, time.Hour)

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.True(t, endTime.Equal(f.endTime(t, sandboxID)))
	})

	t.Run("a paused sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		_, apiErr := f.api.setSandboxTimeout(t.Context(), f.teamID, sandboxID, time.Minute)

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
	})

	t.Run("a pausing sandbox is a conflict", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StatePausing, time.Now(), f.teamMaxLifetime(t))

		_, apiErr := f.api.setSandboxTimeout(t.Context(), f.teamID, sandboxID, time.Minute)

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
		assert.Equal(t, utils.SandboxChangingStateMsg(sandboxID, sandbox.StatePausing), apiErr.ClientMsg)
	})

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)

		_, apiErr := f.api.setSandboxTimeout(t.Context(), f.teamID, "a-b-c", time.Minute)

		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Code)
		assert.Equal(t, "Invalid sandbox ID", apiErr.ClientMsg)
	})
}

func TestSandboxesSetTimeout(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox's end time is returned", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		maxLifetime := f.teamMaxLifetime(t)
		startTime := time.Now().Add(-maxLifetime / 2).Truncate(time.Second)
		sandboxID := f.started(t, sandbox.StateRunning, startTime, maxLifetime)

		endTime, err := NewSandboxesService(f.api).SetTimeout(t.Context(), f.teamID, sandboxID, 2*maxLifetime)

		require.NoError(t, err)
		assert.True(t, endTime.Equal(startTime.Add(maxLifetime)))
		assert.True(t, endTime.Equal(f.endTime(t, sandboxID)))
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		_, err := NewSandboxesService(f.api).SetTimeout(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID, time.Minute)

		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})

	t.Run("an unknown team is not found", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		_, err := NewSandboxesService(f.api).SetTimeout(t.Context(), uuid.New(), sandboxID, time.Minute)

		requireAPIError(t, err, http.StatusNotFound, "Team not found")
	})
}

func TestPostSandboxesSandboxIDTimeout(t *testing.T) {
	t.Parallel()

	postBody := func(t *testing.T, f killFixture, sandboxID string, body []byte) *httptest.ResponseRecorder {
		t.Helper()

		recorder := httptest.NewRecorder()
		ginCtx, _ := gin.CreateTestContext(recorder)
		ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+sandboxID+"/timeout", bytes.NewReader(body))
		ginCtx.Request.Header.Set("Content-Type", "application/json")
		auth.SetTeamInfoForTest(t, ginCtx, f.team)

		f.api.PostSandboxesSandboxIDTimeout(ginCtx, sandboxID)
		ginCtx.Writer.WriteHeaderNow()

		return recorder
	}
	post := func(t *testing.T, f killFixture, sandboxID string, timeout int32) *httptest.ResponseRecorder {
		t.Helper()

		body, err := json.Marshal(api.SandboxTimeoutRequest{Timeout: timeout})
		require.NoError(t, err)

		return postBody(t, f, sandboxID, body)
	}
	message := func(t *testing.T, recorder *httptest.ResponseRecorder) string {
		t.Helper()

		var apiErr api.Error
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))

		return apiErr.Message
	}

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)

		recorder := post(t, f, "a-b-c", 60)

		require.Equal(t, http.StatusBadRequest, recorder.Code)
		assert.Equal(t, "Invalid sandbox ID", message(t, recorder))
	})

	t.Run("a bad body is reported before an invalid sandbox ID", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)

		recorder := postBody(t, f, "a-b-c", []byte("{"))

		require.Equal(t, http.StatusBadRequest, recorder.Code)
		assert.True(t, strings.HasPrefix(message(t, recorder), "Error when parsing request: "), message(t, recorder))
	})

	t.Run("a negative timeout ends the sandbox now", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now(), f.teamMaxLifetime(t))

		before := time.Now()
		recorder := post(t, f, sandboxID, -1)
		after := time.Now()

		assert.Equal(t, http.StatusNoContent, recorder.Code)
		assert.Empty(t, recorder.Body.String())
		endTime := f.endTime(t, sandboxID)
		assert.False(t, endTime.Before(before.Truncate(time.Millisecond)))
		assert.False(t, endTime.After(after))
	})

	t.Run("a sandbox past its max lifetime is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := f.started(t, sandbox.StateRunning, time.Now().Add(-2*time.Hour), time.Hour)

		recorder := post(t, f, sandboxID, 60)

		require.Equal(t, http.StatusBadRequest, recorder.Code)
		assert.JSONEq(t, `{"code":400,"message":"Max instance length exceeded"}`, recorder.Body.String())
	})

	t.Run("an unknown sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newTimeoutFixture(t)
		sandboxID := "i" + id.Generate()

		recorder := post(t, f, sandboxID, 60)

		require.Equal(t, http.StatusNotFound, recorder.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), message(t, recorder))
	})
}
