package idempotency

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const (
	completionTimeout         = 5 * time.Second
	reservationCleanupTimeout = 5 * time.Second
)

type executor struct {
	store            store
	key              string
	retentionSeconds int
}

func newExecutor(ctx context.Context, store store, flags *featureflags.Client, teamID, key string) (*executor, *apierrors.APIError) {
	// Both are configuration faults: a retry cannot clear them.
	retentionSeconds, err := flags.IntFlagWithError(ctx, featureflags.APIIdempotencyTTLSeconds)
	if err != nil {
		return nil, unavailableError(ctx, err, apierrors.NoRetry)
	}
	if retentionSeconds <= 0 {
		return nil, unavailableError(ctx, fmt.Errorf("%s must be greater than zero", featureflags.APIIdempotencyTTLSeconds.Key()), apierrors.NoRetry)
	}

	return &executor{store: store, key: RecordKey(teamID, key), retentionSeconds: retentionSeconds}, nil
}

// Execute runs operation only after admission; requestContent must describe every input that affects it.
// The operation writes success responses and returns errors. CanRetry permits a fresh execution
// with the same key, so it must only describe a failure with no possible committed side effects.
func Execute(c *gin.Context, requestContent any, operation func() *apierrors.APIError) {
	if c.IsAborted() {
		return
	}
	value, ok := c.Get(executorKey{})
	if !ok {
		sendOperationError(c, c.Writer.Written(), operation())

		return
	}

	var buffer *responseCapture
	completed := false
	defer func() {
		if buffer == nil {
			return
		}
		// The buffer shares the live header map; drop the hint of the response a panic discarded.
		if !completed {
			c.Writer.Header().Del(apierrors.ShouldRetryHeader)
		}
		buffer.release()
	}()
	result, replayed, apiErr := value.(*executor).do(c.Request.Context(),
		func() (string, error) { return fingerprint(c.Request, requestContent) },
		func() (cachedResponse, bool, error) {
			original := c.Writer
			buffer = newResponseCapture(original)
			c.Writer = buffer
			defer func() { c.Writer = original }()
			// A panic can follow side effects even if nothing was written; keep the reservation.
			apiErr := operation()
			retryable := sendOperationError(c, buffer.Written(), apiErr) && apiErr.Retryable == apierrors.CanRetry

			return buffer.response(), retryable, nil
		},
	)
	if apiErr != nil {
		abort(c, apiErr)

		return
	}
	if replayed {
		replay(c, result)

		return
	}
	writeResponse(c, result)
	completed = true
}

// sendOperationError sends the error an operation returned and reports whether it was sent.
// Operations must return errors rather than write them; an error after a written response
// breaks that contract, so it is logged and never sent or allowed to permit a fresh execution.
func sendOperationError(c *gin.Context, written bool, apiErr *apierrors.APIError) bool {
	if apiErr == nil {
		return false
	}
	if written {
		logger.L().Error(c.Request.Context(), "Idempotent operation returned an error after writing a response; the error was not sent",
			zap.Int("status", apiErr.Code),
			zap.String("error_code", apiErr.ErrorCode),
			zap.String("client_message", apiErr.ClientMsg),
			zap.Error(apiErr.Err),
		)

		return false
	}
	apierrors.SendAPIError(c, apiErr)

	return true
}

// do reserves the key for the request requestDigest identifies and runs execute only when
// this request owns the key. execute returns the response to record, whether it permits a
// fresh execution, and an error when it has no response to record. do returns the response
// to answer, whether it is a replay of a recorded one, or the error that refuses the request.
func (e *executor) do(
	ctx context.Context,
	requestDigest func() (string, error),
	execute func() (cachedResponse, bool, error),
) (cachedResponse, bool, *apierrors.APIError) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return cachedResponse{}, false, unavailableError(ctx, errors.New("idempotency requires a request deadline"), apierrors.NoRetry)
	}
	digest, err := requestDigest()
	if err != nil {
		return cachedResponse{}, false, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid request for idempotency", Retryable: apierrors.NoRetry}
	}
	owner := uuid.NewString()
	result, err := e.store.reserve(ctx, e.key, digest, owner, e.retentionSeconds, deadline.Add(completionTimeout))
	if err != nil {
		return cachedResponse{}, false, unavailableError(ctx, err, apierrors.CanRetry)
	}
	switch result.state {
	case stateOwner:
		if err := ctx.Err(); err != nil {
			releaseUnusedReservation(ctx, e.store, e.key, owner)

			return cachedResponse{}, false, unavailableError(ctx, err, apierrors.CanRetry)
		}
		response, retryable, err := execute()
		if err != nil {
			logger.L().Warn(ctx, "Failed to record idempotency response; returning original response", zap.Error(err))

			return response, false, nil
		}
		complete(ctx, e.store, e.key, owner, response, retryable)

		return response, false, nil
	case stateComplete:
		return result.response, true, nil
	case stateMismatch:
		return cachedResponse{}, false, &apierrors.APIError{
			Code:      http.StatusConflict,
			ClientMsg: "Idempotency-Key was already used with a different request",
			ErrorCode: "idempotency_request_mismatch",
			Retryable: apierrors.NoRetry,
		}
	case statePending:
		return cachedResponse{}, false, &apierrors.APIError{
			Code:      http.StatusConflict,
			ClientMsg: "The original request has not recorded a response yet. Retry with the same Idempotency-Key.",
			ErrorCode: "idempotency_in_progress",
			Retryable: apierrors.CanRetry,
		}
	case stateOutcomeUnknown:
		return cachedResponse{}, false, &apierrors.APIError{
			Code:      http.StatusUnprocessableEntity,
			ClientMsg: "The original request has no recorded response and its outcome is unknown. This request was not executed again.",
			ErrorCode: "idempotency_outcome_unknown",
			Retryable: apierrors.NoRetry,
		}
	default:
		return cachedResponse{}, false, unavailableError(ctx, errors.New("idempotency result is unavailable"), apierrors.NoRetry)
	}
}

func complete(ctx context.Context, store store, key, owner string, response cachedResponse, retryable bool) {
	// Final persistence survives caller cancellation but stays inside HTTP shutdown's grace.
	completeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), completionTimeout)
	defer cancel()
	if err := store.complete(completeCtx, key, owner, response, retryable); err != nil {
		logger.L().Warn(ctx, "Failed to persist idempotency response; returning original response", zap.Error(err))
	}
}

func releaseUnusedReservation(ctx context.Context, store store, key, owner string) {
	// Keep request tracing values while giving cleanup its own cancellation budget.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reservationCleanupTimeout)
	defer cancel()
	if err := store.release(ctx, key, owner); err != nil {
		logger.L().Warn(ctx, "Failed to release unused idempotency reservation", zap.Error(err))
	}
}

func replay(c *gin.Context, result cachedResponse) {
	maps.Copy(c.Writer.Header(), result.Headers)
	writeResponse(c, result)
}

func writeResponse(c *gin.Context, result cachedResponse) {
	c.Abort()
	c.Status(result.Status)
	if _, err := c.Writer.Write(result.Body); err != nil {
		_ = c.Error(err)
	}
}

func abort(c *gin.Context, apiErr *apierrors.APIError) {
	c.Abort()
	apierrors.SendAPIError(c, apiErr)
}

func unavailableError(ctx context.Context, err error, retryable apierrors.Retryability) *apierrors.APIError {
	logger.L().Warn(ctx, "Idempotency unavailable", zap.Error(err))

	return &apierrors.APIError{
		Code:      http.StatusServiceUnavailable,
		ClientMsg: "Request result is unavailable; retry with the same Idempotency-Key",
		Retryable: retryable,
	}
}
