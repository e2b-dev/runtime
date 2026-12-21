package orchestrator

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
)

func TestCreateSandboxConcurrencyRefusalMessages(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name               string
		sandboxConcurrency int64
		wantRetry          apierrors.Retryability
		wantClientMsg      string
	}{
		{
			name:               "positive limit keeps existing message and retryable 429",
			sandboxConcurrency: 10,
			wantRetry:          apierrors.CanRetry,
			wantClientMsg:      "you have reached the maximum number of concurrent E2B sandboxes (10). If you need more, please visit 'https://e2b.dev/docs/billing'",
		},
		{
			name:               "parked at zero returns non-retryable 429 with allocation guidance",
			sandboxConcurrency: 0,
			wantRetry:          apierrors.NoRetry,
			wantClientMsg:      ParkedProjectConcurrencyMessage,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			o := newCreateSandboxTestOrchestrator(t, func(node *nodemanager.TestNode) {
				node.SetSandboxClient(&createRetryClient{cleanupDone: make(chan struct{})})
			})
			o.sandboxStore = sandbox.NewStore(createRetryStorage{}, createRetryReservations{err: &sandbox.LimitExceededError{}}, sandbox.Callbacks{})

			team := testTeam()
			team.Limits.SandboxConcurrency = tc.sandboxConcurrency

			now := time.Now()
			_, apiErr := o.CreateSandbox(t.Context(), "sbx-limit", uuid.NewString(), team, successFetcher(), now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{})
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusTooManyRequests, apiErr.Code)
			assert.Equal(t, tc.wantRetry, apiErr.Retryable)
			assert.Equal(t, tc.wantClientMsg, apiErr.ClientMsg)
			assert.Equal(t, tc.sandboxConcurrency == 0, StartErrorKeepsRetryHint(apiErr))
		})
	}
}
