package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/redis/go-redis/v9"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

type runResult[T any] struct {
	Value T         `json:"value"`
	Error *runError `json:"error,omitempty"`
}

type runError struct {
	Code      int                    `json:"code"`
	ClientMsg string                 `json:"client_msg"`
	ErrorCode string                 `json:"error_code,omitempty"`
	Retryable apierrors.Retryability `json:"retryable,omitempty"`
	Markers   []string               `json:"markers,omitempty"`
}

// Run is Execute for a caller without an HTTP request: it runs operation once for the team's key
// and requestContent, under the record and retention of Execute, and answers a matching retry with
// the recorded value or error. A record of an HTTP request never matches. A recorded error keeps
// its status, client message, error code and retryability, and as its Err the markers its Err
// matched with errors.Is.
func Run[T any](
	ctx context.Context,
	client redis.UniversalClient,
	flags *featureflags.Client,
	teamID, key string,
	requestContent any,
	operation func() (T, *apierrors.APIError),
	markers ...error,
) (T, *apierrors.APIError) {
	return run(ctx, &redisStore{client: client}, flags, teamID, key, requestContent, operation, markers...)
}

func run[T any](
	ctx context.Context,
	store store,
	flags *featureflags.Client,
	teamID, key string,
	requestContent any,
	operation func() (T, *apierrors.APIError),
	markers ...error,
) (T, *apierrors.APIError) {
	var value, zero T
	if err := validateKey(key); err != nil {
		return zero, &apierrors.APIError{Code: http.StatusBadRequest, ClientMsg: fmt.Sprintf("Invalid idempotency key: %s", err), Err: err, Retryable: apierrors.NoRetry}
	}
	e, apiErr := newExecutor(ctx, store, flags, teamID, key)
	if apiErr != nil {
		return zero, apiErr
	}

	var opErr *apierrors.APIError
	response, replayed, apiErr := e.do(ctx,
		func() (string, error) { return runFingerprint(requestContent) },
		func() (cachedResponse, bool, error) {
			value, opErr = operation()
			result, status := runResult[T]{Value: value}, http.StatusOK
			if opErr != nil {
				result = runResult[T]{Error: &runError{Code: opErr.Code, ClientMsg: opErr.ClientMsg, ErrorCode: opErr.ErrorCode, Retryable: opErr.Retryable}}
				for _, marker := range markers {
					if errors.Is(opErr.Err, marker) {
						result.Error.Markers = append(result.Error.Markers, marker.Error())
					}
				}
				status = opErr.Code
			}
			body, err := json.Marshal(result)

			return cachedResponse{Status: status, Body: body}, opErr != nil && opErr.Retryable == apierrors.CanRetry, err
		},
	)
	switch {
	case apiErr != nil:
		return zero, apiErr
	case !replayed:
		return value, opErr
	}

	var recorded runResult[T]
	if err := json.Unmarshal(response.Body, &recorded); err != nil {
		return zero, unavailableError(ctx, fmt.Errorf("decode the recorded result: %w", err), apierrors.NoRetry)
	}
	if r := recorded.Error; r != nil {
		var matched []error
		for _, marker := range markers {
			if slices.Contains(r.Markers, marker.Error()) {
				matched = append(matched, marker)
			}
		}

		return zero, &apierrors.APIError{Code: r.Code, ClientMsg: r.ClientMsg, ErrorCode: r.ErrorCode, Retryable: r.Retryable, Err: errors.Join(matched...)}
	}

	return recorded.Value, nil
}

var keySchema = sync.OnceValues(func() (*openapi3.Schema, error) {
	swagger, err := api.GetSwagger()
	if err != nil {
		return nil, err
	}
	param := swagger.Components.Parameters["idempotencyKey"]
	if param == nil || param.Value == nil || param.Value.Schema == nil || param.Value.Schema.Value == nil {
		return nil, errors.New("the API spec has no idempotencyKey parameter schema")
	}

	return param.Value.Schema.Value, nil
})

// validateKey applies the API spec's Idempotency-Key schema, which the REST request validator
// applies to the header.
func validateKey(key string) error {
	schema, err := keySchema()
	if err != nil {
		return err
	}

	return schema.VisitJSON(key)
}
