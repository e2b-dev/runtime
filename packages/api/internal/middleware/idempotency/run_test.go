package idempotency

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

type runValue struct {
	ID string `json:"id"`
}

func runContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)

	return ctx
}

func TestRunReplaysTheRecordedValue(t *testing.T) {
	t.Parallel()
	client := redisutils.SetupInstance(t)
	flags, _ := testFlags(t, true, 86400)
	team := uuid.NewString()
	calls := 0
	operation := func() (runValue, *apierrors.APIError) {
		calls++

		return runValue{ID: uuid.NewString()}, nil
	}

	first, apiErr := Run(runContext(t), client, flags, team, "key", "request", operation)
	require.Nil(t, apiErr)
	retry, apiErr := Run(runContext(t), client, flags, team, "key", "request", operation)
	require.Nil(t, apiErr)
	assert.Equal(t, first, retry)
	assert.Equal(t, 1, calls)

	_, apiErr = Run(runContext(t), client, flags, team, "key", "other request", operation)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusConflict, apiErr.Code)
	assert.Equal(t, "idempotency_request_mismatch", apiErr.ErrorCode)
	assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)

	other, apiErr := Run(runContext(t), client, flags, uuid.NewString(), "key", "request", operation)
	require.Nil(t, apiErr)
	assert.NotEqual(t, first, other)
	assert.Equal(t, 2, calls)
}

func TestRunErrors(t *testing.T) {
	t.Parallel()
	client := redisutils.SetupInstance(t)
	flags, _ := testFlags(t, true, 86400)

	t.Run("a retryable error runs again", func(t *testing.T) {
		t.Parallel()
		team := uuid.NewString()
		calls := 0
		operation := func() (runValue, *apierrors.APIError) {
			calls++
			if calls == 1 {
				return runValue{}, &apierrors.APIError{Code: http.StatusServiceUnavailable, ClientMsg: "busy", Retryable: apierrors.CanRetry}
			}

			return runValue{ID: "second"}, nil
		}

		_, apiErr := Run(runContext(t), client, flags, team, "key", "request", operation)
		require.NotNil(t, apiErr)
		assert.Equal(t, "busy", apiErr.ClientMsg)
		value, apiErr := Run(runContext(t), client, flags, team, "key", "request", operation)
		require.Nil(t, apiErr)
		assert.Equal(t, runValue{ID: "second"}, value)
		assert.Equal(t, 2, calls)
	})

	t.Run("an error that permits no retry is replayed", func(t *testing.T) {
		t.Parallel()
		team := uuid.NewString()
		calls := 0
		operation := func() (runValue, *apierrors.APIError) {
			calls++

			return runValue{}, &apierrors.APIError{Code: http.StatusNotFound, ClientMsg: "not found", ErrorCode: "missing", Retryable: apierrors.NoRetry}
		}

		_, first := Run(runContext(t), client, flags, team, "key", "request", operation)
		require.NotNil(t, first)
		_, retry := Run(runContext(t), client, flags, team, "key", "request", operation)
		require.NotNil(t, retry)
		assert.Equal(t, &apierrors.APIError{Code: http.StatusNotFound, ClientMsg: "not found", ErrorCode: "missing", Retryable: apierrors.NoRetry}, retry)
		assert.Equal(t, 1, calls)
	})

	t.Run("a replayed error wraps the markers the recorded error wrapped", func(t *testing.T) {
		t.Parallel()
		team := uuid.NewString()
		wrapped, other := errors.New("wrapped"), errors.New("other")
		operation := func() (runValue, *apierrors.APIError) {
			return runValue{}, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: "refused", Err: fmt.Errorf("refused: %w", wrapped), Retryable: apierrors.NoRetry}
		}

		_, first := Run(runContext(t), client, flags, team, "key", "request", operation, wrapped, other)
		require.NotNil(t, first)
		_, retry := Run(runContext(t), client, flags, team, "key", "request", operation, wrapped, other)
		require.NotNil(t, retry)
		require.ErrorIs(t, retry.Err, wrapped)
		require.NotErrorIs(t, retry.Err, other)
		assert.Equal(t, http.StatusBadRequest, retry.Code)
		assert.Equal(t, "refused", retry.ClientMsg)
	})

	t.Run("an invalid retention runs nothing and permits no retry", func(t *testing.T) {
		t.Parallel()
		flags, _ := testFlags(t, true, 0)

		_, apiErr := Run(runContext(t), client, flags, uuid.NewString(), "key", "request", func() (runValue, *apierrors.APIError) {
			assert.Fail(t, "ran with an invalid retention")

			return runValue{}, nil
		})
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
		assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)
	})

	t.Run("a call without a deadline runs nothing", func(t *testing.T) {
		t.Parallel()

		_, apiErr := Run(t.Context(), client, flags, uuid.NewString(), "key", "request", func() (runValue, *apierrors.APIError) {
			assert.Fail(t, "ran without a deadline")

			return runValue{}, nil
		})
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
	})
}

func TestRunValidatesKeysAsTheRESTHeader(t *testing.T) {
	t.Parallel()
	client := redisutils.SetupInstance(t)
	flags, _ := testFlags(t, true, 86400)
	r := testRouter(t, flags, faultStore{reserveErr: assert.AnError}, uuid.New(), time.Minute, func(c *gin.Context) { c.Status(http.StatusCreated) })

	for _, key := range []string{"", "a", "abc-123", uuid.NewString(), strings.Repeat("a", 255), strings.Repeat("a", 256), "ABC", "abc_123", " abc", "start/1", "\u754c", "\xff"} {
		rest := request(t.Context(), r, "/v2/sandboxes", validBody, []string{key})
		_, apiErr := Run(runContext(t), client, flags, uuid.NewString(), key, "request", func() (runValue, *apierrors.APIError) {
			return runValue{}, nil
		})
		if rest.Code == http.StatusBadRequest {
			require.NotNil(t, apiErr, "%q", key)
			assert.Equal(t, http.StatusBadRequest, apiErr.Code, "%q", key)
		} else {
			assert.Nil(t, apiErr, "%q", key)
		}
	}
}

func TestRunAndHTTPRecordsNeverReplayEachOther(t *testing.T) {
	t.Parallel()
	client := redisutils.SetupInstance(t)
	flags, _ := testFlags(t, false, 86400)
	const body = `{"templateID":"base","timeout":60}`
	operation := func() (runValue, *apierrors.APIError) { return runValue{ID: "run"}, nil }

	t.Run("a record of an HTTP request", func(t *testing.T) {
		t.Parallel()
		team := uuid.New()
		r := testRouter(t, flags, &redisStore{client: client}, team, time.Minute, func(c *gin.Context) { c.Status(http.StatusCreated) })
		require.Equal(t, http.StatusCreated, request(t.Context(), r, "/v2/sandboxes", body, []string{"key"}).Code)

		_, apiErr := Run(runContext(t), client, flags, team.String(), "key", validatedRequest(t, flags, body), operation)
		require.NotNil(t, apiErr)
		assert.Equal(t, "idempotency_request_mismatch", apiErr.ErrorCode)
	})

	t.Run("a record of Run", func(t *testing.T) {
		t.Parallel()
		team := uuid.New()
		_, apiErr := Run(runContext(t), client, flags, team.String(), "key", validatedRequest(t, flags, body), operation)
		require.Nil(t, apiErr)

		r := testRouter(t, flags, &redisStore{client: client}, team, time.Minute, func(*gin.Context) {
			assert.Fail(t, "executed under a record of Run")
		})
		w := request(t.Context(), r, "/v2/sandboxes", body, []string{"key"})
		require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "idempotency_request_mismatch")
	})
}
