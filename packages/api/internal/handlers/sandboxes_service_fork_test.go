package handlers

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldlog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

// forkable makes the fixture's team able to fork: its checkpoints answer a
// fork checkpoint of the team's base template, and its starts succeed.
func (f killFixture) forkable(t *testing.T) *forkIdempotencyBackend {
	t.Helper()

	sourceID := InstanceIDPrefix + id.Generate()
	forkID, buildID := testutils.CreateTestForkCheckpoint(t, f.db, f.teamID, f.base, sourceID)
	ready, err := f.db.SqlcClient.GetForkBuild(t.Context(), queries.GetForkBuildParams{ForkEnvID: forkID, BuildID: buildID, TeamID: f.teamID, SandboxID: sourceID})
	require.NoError(t, err)

	backend := &forkIdempotencyBackend{forks: map[uuid.UUID]orchestrator.ForkCheckpoint{
		f.teamID: {EnvID: forkID, BuildID: buildID, Build: &ready},
	}}
	f.api.forkBackendOverride = backend
	f.api.createBackendOverride = backend
	f.api.templateSpawnCounter = testSpawnCounter(t)
	flags, err := featureflags.NewClientWithLogLevel("", "", "", ldlog.Error)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
	f.api.featureFlags = flags

	return backend
}

func TestSandboxesFork(t *testing.T) {
	t.Parallel()

	t.Run("each requested fork answers its sandbox or the error that kept it from starting", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)
		backend.failFork = func(call int32) bool { return call == 2 }
		source := InstanceIDPrefix + id.Generate()

		results, err := NewSandboxesService(f.api).Fork(t.Context(), f.teamID, source, sandboxes.ForkRequest{Count: new(int32(3)), TimeoutSeconds: new(int32(300))})
		require.NoError(t, err)
		require.Len(t, results, 3)
		assert.Equal(t, [3]int32{1, 1, 3}, backend.counts())

		failed := 0
		for _, result := range results {
			if result.Error != nil {
				assert.Nil(t, result.Sandbox)
				assert.Equal(t, sandboxes.ForkError{Code: http.StatusTooManyRequests, Message: "concurrent sandbox limit reached"}, *result.Error)
				failed++

				continue
			}
			require.NotNil(t, result.Sandbox)
			assert.NotEqual(t, source, result.Sandbox.SandboxID)
			assert.Equal(t, backend.forks[f.teamID].EnvID, result.Sandbox.TemplateID)
			assert.Equal(t, sandboxes.StateRunning, result.Sandbox.State)
			assert.Equal(t, "token-"+result.Sandbox.SandboxID, result.Sandbox.EnvdAccessToken)
		}
		assert.Equal(t, 1, failed)
	})

	t.Run("no count forks one sandbox", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)

		results, err := NewSandboxesService(f.api).Fork(t.Context(), f.teamID, InstanceIDPrefix+id.Generate(), sandboxes.ForkRequest{})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.NotNil(t, results[0].Sandbox)
		assert.Equal(t, [3]int32{1, 1, 1}, backend.counts())
	})

	t.Run("a sandbox ID with a client ID suffix forks the sandbox", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)

		results, err := NewSandboxesService(f.api).Fork(t.Context(), f.teamID, InstanceIDPrefix+id.Generate()+"-"+consts.ClientID, sandboxes.ForkRequest{})
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, [3]int32{1, 1, 1}, backend.counts())
	})

	for name, tc := range map[string]struct {
		req sandboxes.ForkRequest
		msg string
	}{
		"a count of zero":      {sandboxes.ForkRequest{Count: new(int32(0))}, "Count must be at least 1"},
		"a count above 100":    {sandboxes.ForkRequest{Count: new(int32(101))}, "Count cannot be greater than 100"},
		"a timeout of zero":    {sandboxes.ForkRequest{TimeoutSeconds: new(int32(0))}, "Timeout must be greater than 0"},
		"a timeout past a day": {sandboxes.ForkRequest{TimeoutSeconds: new(int32(25 * 3600))}, "Timeout cannot be greater than"},
	} {
		t.Run(name+" is refused as REST refuses it, before any checkpoint", func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			backend := f.forkable(t)

			_, err := NewSandboxesService(f.api).Fork(t.Context(), f.teamID, InstanceIDPrefix+id.Generate(), tc.req)
			requireBadRequestPrefix(t, err, tc.msg)
			assert.Equal(t, [3]int32{}, backend.counts())
		})
	}

	t.Run("an invalid sandbox ID is refused", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)

		_, err := NewSandboxesService(f.api).Fork(t.Context(), f.teamID, "i-a-b", sandboxes.ForkRequest{})
		requireAPIError(t, err, http.StatusBadRequest, "Invalid sandbox ID")
		assert.Equal(t, [3]int32{}, backend.counts())
	})

	t.Run("a refused checkpoint is the REST route's refusal", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)
		backend.checkpointErr = orchestrator.PauseQueueExhaustedError{}
		source := InstanceIDPrefix + id.Generate()

		_, err := NewSandboxesService(f.api).Fork(t.Context(), f.teamID, source, sandboxes.ForkRequest{})
		requireAPIError(t, err, http.StatusServiceUnavailable, "Sandbox '"+source+"' cannot be forked right now because its node is busy, please retry")
		assert.Equal(t, [3]int32{1, 1, 0}, backend.counts())
	})

	t.Run("a retry with the key and request answers the recorded forks and forks nothing", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)
		backend.failFork = func(call int32) bool { return call == 1 }
		service := NewSandboxesService(f.api)
		source := InstanceIDPrefix + id.Generate()
		req := sandboxes.ForkRequest{Key: "fork-1", Count: new(int32(2))}

		first, err := service.Fork(t.Context(), f.teamID, source, req)
		require.NoError(t, err)
		retry, err := service.Fork(t.Context(), f.teamID, source, req)
		require.NoError(t, err)

		assert.Equal(t, first, retry)
		assert.Equal(t, [3]int32{1, 1, 2}, backend.counts())
	})

	t.Run("the key with another request or sandbox is a conflict", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)
		service := NewSandboxesService(f.api)
		source := InstanceIDPrefix + id.Generate()

		_, err := service.Fork(t.Context(), f.teamID, source, sandboxes.ForkRequest{Key: "fork-1"})
		require.NoError(t, err)
		_, err = service.Fork(t.Context(), f.teamID, source, sandboxes.ForkRequest{Key: "fork-1", Count: new(int32(2))})
		requireIdempotencyMismatch(t, err)
		_, err = service.Fork(t.Context(), f.teamID, InstanceIDPrefix+id.Generate(), sandboxes.ForkRequest{Key: "fork-1"})
		requireIdempotencyMismatch(t, err)
		assert.Equal(t, [3]int32{1, 1, 1}, backend.counts())
	})

	t.Run("an invalid key is refused", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		backend := f.forkable(t)

		_, err := NewSandboxesService(f.api).Fork(t.Context(), f.teamID, InstanceIDPrefix+id.Generate(), sandboxes.ForkRequest{Key: "Not A Key"})
		requireBadRequestPrefix(t, err, "Invalid idempotency key")
		assert.Equal(t, [3]int32{}, backend.counts())
	})
}

func requireIdempotencyMismatch(t *testing.T, err error) {
	t.Helper()

	apiErr, ok := errors.AsType[*api.APIError](err)
	require.True(t, ok, "%T: %v", err, err)
	assert.Equal(t, http.StatusConflict, apiErr.Code)
	assert.Equal(t, "idempotency_request_mismatch", apiErr.ErrorCode)
}

func requireBadRequestPrefix(t *testing.T, err error, prefix string) {
	t.Helper()

	apiErr, ok := errors.AsType[*api.APIError](err)
	require.True(t, ok, "%T: %v", err, err)
	assert.Equal(t, http.StatusBadRequest, apiErr.Code)
	assert.True(t, strings.HasPrefix(apiErr.ClientMsg, prefix), "%q does not start with %q", apiErr.ClientMsg, prefix)
}
