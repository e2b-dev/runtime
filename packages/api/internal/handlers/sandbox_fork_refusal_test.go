package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// forkBackendStub is a Running sandbox whose checkpoint answers a fixed error.
type forkBackendStub struct {
	checkpointErr error
}

func (s forkBackendStub) GetSandbox(context.Context, uuid.UUID, string) (sandbox.Sandbox, error) {
	return sandbox.Sandbox{State: sandbox.StateRunning, EnvdVersion: sharedutils.MinEnvdVersionForSnapshot}, nil
}

func (s forkBackendStub) CreateForkCheckpoint(context.Context, uuid.UUID, string) (orchestrator.ForkCheckpoint, error) {
	return orchestrator.ForkCheckpoint{}, s.checkpointErr
}

func (s forkBackendStub) CreateSandbox(context.Context, string, string, *authtypes.Team, orchestrator.SandboxDataFetcher, time.Time, time.Time, time.Duration, bool, bool, sandbox.CreationMetadata, ...orchestrator.CreateOption) (sandbox.Sandbox, *api.APIError) {
	return sandbox.Sandbox{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "unexpected fork"}
}

func postFork(t *testing.T, checkpointErr error, cache *snapshotcache.SnapshotCache) *httptest.ResponseRecorder {
	t.Helper()

	sandboxID := "i" + id.Generate()
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+sandboxID+"/fork", bytes.NewBufferString(`{"count": 1}`))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team:   &dbtypes.Team{ID: uuid.New(), Slug: "test-team"},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24, SandboxConcurrency: 10},
	})

	backend := forkBackendStub{checkpointErr: checkpointErr}
	store := &APIStore{forkBackendOverride: backend, createBackendOverride: backend, snapshotCache: cache}
	store.PostSandboxesSandboxIDFork(ginCtx, sandboxID, api.PostSandboxesSandboxIDForkParams{})

	return recorder
}

func forkErrorMessage(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()

	var apiErr api.Error
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &apiErr))

	return apiErr.Message
}

// A fork refused because another checkpoint of the sandbox is in flight is a
// 503 asking for a plain retry; the sandbox is still running.
func TestFork_CheckpointInProgressMapsTo503(t *testing.T) {
	t.Parallel()

	recorder := postFork(t, orchestrator.PauseRefusedCheckpointInProgressError{}, nil)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	assert.Contains(t, forkErrorMessage(t, recorder), "being snapshotted, please retry")
	assert.Empty(t, recorder.Header().Values(apierrors.ShouldRetryHeader), "the refusal can clear, so retry stays undefined")
}

// A fork refused because the sandbox's guest agent did not answer the node's
// health probe is a 503 naming the guest agent; the sandbox is still running.
func TestFork_EnvdUnresponsiveMapsTo503(t *testing.T) {
	t.Parallel()

	recorder := postFork(t, orchestrator.PauseRefusedEnvdUnresponsiveError{}, nil)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	assert.Contains(t, forkErrorMessage(t, recorder), "guest agent is not responding, please retry")
	assert.Empty(t, recorder.Header().Values(apierrors.ShouldRetryHeader), "the refusal can clear, so retry stays undefined")
}

// A fork refused because the sandbox's disk could not store every write is a
// 503 that says so, not the busy-node text.
func TestFork_DiskWritesLostMapsTo503(t *testing.T) {
	t.Parallel()

	recorder := postFork(t, orchestrator.PauseRefusedDiskWritesLostError{}, nil)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	assert.Contains(t, forkErrorMessage(t, recorder), "cannot be forked: its node could not store every write of its disk; the sandbox keeps running")
	assert.Empty(t, recorder.Header().Values(apierrors.ShouldRetryHeader), "the refusal can clear, so retry stays undefined")
}

// A busy-node refusal keeps its own 503 text.
func TestFork_RetryableRefusalMapsTo503(t *testing.T) {
	t.Parallel()

	recorder := postFork(t, orchestrator.PauseQueueExhaustedError{}, nil)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	assert.Contains(t, forkErrorMessage(t, recorder), "node is busy, please retry")
	assert.Empty(t, recorder.Header().Values(apierrors.ShouldRetryHeader), "the refusal can clear, so retry stays undefined")
}

// A fork refused because the sandbox or its project is deleted is a final 404
// with its own message. The refusal is sandbox.ErrNotFound too, so the store
// has a snapshot cache: the not-found case reads it, and would answer that the
// sandbox was not found.
func TestFork_DeletedMapsTo404WithoutRetry(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	cache := snapshotcache.NewSnapshotCache(db.SqlcClient, redis_utils.SetupInstance(t))

	recorder := postFork(t, orchestrator.ErrSandboxDeleted, cache)

	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	assert.Equal(t, []string{"false"}, recorder.Header().Values(apierrors.ShouldRetryHeader))
	assert.Contains(t, forkErrorMessage(t, recorder), "or its project was deleted")
}

// Anything else is still the generic failure.
func TestFork_GenericFailureStays500(t *testing.T) {
	t.Parallel()

	recorder := postFork(t, errors.New("node exploded"), nil)

	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
}

func TestFork_ParkedAtZeroReturnsNonRetryable429(t *testing.T) {
	t.Parallel()

	sandboxID := "i" + id.Generate()
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+sandboxID+"/fork", bytes.NewBufferString(`{"count": 1}`))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team: &dbtypes.Team{ID: uuid.New(), Slug: "test-team"},
		Limits: &authtypes.TeamLimits{
			MaxLengthHours:     24,
			SandboxConcurrency: 0,
		},
	})

	store := &APIStore{forkBackendOverride: forkBackendStub{}, createBackendOverride: forkBackendStub{}}
	store.PostSandboxesSandboxIDFork(ginCtx, sandboxID, api.PostSandboxesSandboxIDForkParams{})

	require.Equal(t, http.StatusTooManyRequests, recorder.Code, recorder.Body.String())
	assert.Equal(t, []string{"false"}, recorder.Header().Values(apierrors.ShouldRetryHeader))
	assert.Equal(t,
		orchestrator.ParkedProjectConcurrencyMessage,
		forkErrorMessage(t, recorder),
	)
}

func TestFork_LegacyConcurrencyPreCheckStays400(t *testing.T) {
	t.Parallel()

	sandboxID := "i" + id.Generate()
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/"+sandboxID+"/fork", bytes.NewBufferString(`{"count": 1}`))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, &authtypes.Team{
		Team:   &dbtypes.Team{ID: uuid.New(), Slug: "test-team"},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24, SandboxConcurrency: 1},
	})

	store := &APIStore{forkBackendOverride: forkBackendStub{}, createBackendOverride: forkBackendStub{}}
	store.PostSandboxesSandboxIDFork(ginCtx, sandboxID, api.PostSandboxesSandboxIDForkParams{})

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	assert.Equal(t, "Count must be lower than the maximum number of concurrent sandboxes (1)", forkErrorMessage(t, recorder))
}
