package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
)

// StartLimit limits new executions across all projects in one sandbox store.
type StartLimit struct {
	ExpiresAt     time.Time
	MaxConcurrent int32
}

// Pending starts only count toward the project limit. Concurrent starts
// can observe the same running count and exceed this limit.
func (o *Orchestrator) checkStartLimit(ctx context.Context) *api.APIError {
	if refusal := o.admission.checkExpiry(); refusal != nil {
		return refusal
	}
	counts, err := o.TeamRunningSandboxCounts(ctx)
	// The license may have expired while reading the counts.
	if refusal := o.admission.checkExpiry(); refusal != nil {
		return refusal
	}
	if err != nil {
		return &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ErrorCode: "installation_admission_unavailable",
			ClientMsg: "Installation admission is unavailable",
			Err:       fmt.Errorf("check installation concurrency: %w", err),
			Retryable: apierrors.CanRetry,
		}
	}
	var total int64
	for _, count := range counts {
		total += count
	}
	if total >= int64(o.admission.MaxConcurrent) {
		return &api.APIError{
			Code:      http.StatusTooManyRequests,
			ErrorCode: "installation_concurrency_limit",
			ClientMsg: "Installation sandbox concurrency limit reached",
			Err:       errors.New("installation concurrency limit reached"),
			Retryable: apierrors.CanRetry,
		}
	}

	return nil
}

func (limit *StartLimit) checkExpiry() *api.APIError {
	if !time.Now().Before(limit.ExpiresAt) {
		return &api.APIError{
			Code:      http.StatusForbidden,
			ErrorCode: "installation_license_invalid",
			ClientMsg: "Installation license has expired",
			Err:       errors.New("expired installation license"),
			Retryable: apierrors.NoRetry,
		}
	}

	return nil
}
