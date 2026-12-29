package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func TestStartLimitCountsRunningSandboxesAcrossProjects(t *testing.T) {
	t.Parallel()
	client := redis_utils.SetupInstance(t)
	ctx := t.Context()
	now := time.Now()
	first := newCreateSandboxTestOrchestratorOnRedis(t, client, ldtestdata.DataSource())
	second := newCreateSandboxTestOrchestratorOnRedis(t, client, ldtestdata.DataSource())
	second.admission = &StartLimit{ExpiresAt: now.Add(time.Hour), MaxConcurrent: 1}
	team, other := testTeam(), testTeam()

	// A start still awaiting placement on another replica does not count.
	finish, _, refusal := first.reserveStart(ctx, team, "pending", uuid.NewString(), 10)
	require.Nil(t, refusal)
	require.NotNil(t, finish)
	defer finish(sandbox.Sandbox{}, errors.New("placement failed"))

	running, refusal := second.CreateSandbox(ctx, "running", uuid.NewString(), other, plainSandboxData, now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{})
	require.Nil(t, refusal)

	// Enabling the limit picks up existing sandboxes without blocking joins.
	first.admission = &StartLimit{ExpiresAt: now.Add(time.Hour), MaxConcurrent: 1}
	_, wait, refusal := first.reserveStart(ctx, other, "running", uuid.NewString(), 10)
	require.Nil(t, refusal)
	require.NotNil(t, wait)

	_, refusal = first.CreateSandbox(ctx, "resume", uuid.NewString(), team, plainSandboxData, now, now.Add(time.Hour), time.Hour, true, false, sandbox.CreationMetadata{IsResume: true})
	require.NotNil(t, refusal)
	assert.Equal(t, http.StatusTooManyRequests, refusal.Code)
	assert.Equal(t, "installation_concurrency_limit", refusal.ErrorCode)

	second.sandboxStore.Remove(ctx, other.ID, running.SandboxID, running.ExecutionID)
	_, refusal = first.CreateSandbox(ctx, "resume", uuid.NewString(), team, plainSandboxData, now, now.Add(time.Hour), time.Hour, true, false, sandbox.CreationMetadata{IsResume: true})
	require.Nil(t, refusal)

	first.admission.ExpiresAt = now
	_, refusal = first.CreateSandbox(ctx, "expired", uuid.NewString(), other, plainSandboxData, now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{})
	require.NotNil(t, refusal)
	assert.Equal(t, http.StatusForbidden, refusal.Code)
}

type unavailableCounts struct {
	sandbox.Storage
}

func (unavailableCounts) TeamsWithSandboxCount(context.Context) (map[uuid.UUID]int64, error) {
	return nil, errors.New("count failed")
}

func TestStartLimitRefusesUnavailableCounts(t *testing.T) {
	t.Parallel()
	o := &Orchestrator{
		admission:    &StartLimit{ExpiresAt: time.Now().Add(time.Hour), MaxConcurrent: 1},
		sandboxStore: sandbox.NewStore(unavailableCounts{}, nil, sandbox.Callbacks{}),
	}
	refusal := o.checkStartLimit(t.Context())
	require.NotNil(t, refusal)
	assert.Equal(t, http.StatusServiceUnavailable, refusal.Code)
	assert.Equal(t, apierrors.CanRetry, refusal.Retryable)

	o.admission.ExpiresAt = time.Now().Add(-time.Second)
	refusal = o.checkStartLimit(t.Context())
	require.NotNil(t, refusal)
	assert.Equal(t, http.StatusForbidden, refusal.Code)
	assert.Equal(t, apierrors.NoRetry, refusal.Retryable)
}
