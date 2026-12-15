package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

type createRetryReservations struct {
	sandbox.ReservationStorage

	err error
}

func (r createRetryReservations) Reserve(context.Context, uuid.UUID, string, string, int) (bool, error) {
	return true, r.err
}

func (createRetryReservations) FinishStart(context.Context, uuid.UUID, string, string, []byte) error {
	return nil
}

type createRetryStorage struct {
	sandbox.Storage
}

func (createRetryStorage) Add(context.Context, sandbox.Sandbox) error {
	return errors.New("sandbox store unavailable")
}

type createRetryClient struct {
	orchestrator.SandboxServiceClient

	creates     int
	cleanupDone chan struct{}
}

func (c *createRetryClient) Create(context.Context, *orchestrator.SandboxCreateRequest, ...grpc.CallOption) (*orchestrator.SandboxCreateResponse, error) {
	c.creates++

	return &orchestrator.SandboxCreateResponse{}, nil
}

func (c *createRetryClient) Delete(context.Context, *orchestrator.SandboxDeleteRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	defer close(c.cleanupDone)

	return nil, errors.New("node unreachable during cleanup")
}

func TestCreateSandboxRetryBeforeAndAfterCreation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		reservationErr error
		wantCode       int
		wantRetry      apierrors.Retryability
		wantCreates    int
		wantLimit      bool
		wantKilled     bool
	}{
		{name: "concurrency limit", reservationErr: &sandbox.LimitExceededError{}, wantCode: http.StatusTooManyRequests, wantRetry: apierrors.CanRetry, wantLimit: true},
		{name: "kill claimed", reservationErr: sandbox.ErrSandboxKilled, wantCode: http.StatusNotFound, wantRetry: apierrors.UndefinedRetry, wantKilled: true},
		{name: "reservation failure", reservationErr: errors.New("redis unavailable"), wantCode: http.StatusInternalServerError, wantRetry: apierrors.CanRetry},
		{name: "store failure after successful create", wantCode: http.StatusInternalServerError, wantRetry: apierrors.NoRetry, wantCreates: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := &createRetryClient{cleanupDone: make(chan struct{})}
			o := newCreateSandboxTestOrchestrator(t, func(node *nodemanager.TestNode) { node.SetSandboxClient(client) })
			o.sandboxStore = sandbox.NewStore(createRetryStorage{}, createRetryReservations{err: tc.reservationErr}, sandbox.Callbacks{})
			now := time.Now()
			_, apiErr := o.CreateSandbox(t.Context(), "sbx-retry", uuid.NewString(), testTeam(), successFetcher(), now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{})
			require.NotNil(t, apiErr)
			assert.Equal(t, tc.wantCode, apiErr.Code)
			assert.Equal(t, tc.wantRetry, apiErr.Retryable)
			assert.Equal(t, tc.wantCreates, client.creates)
			_, limited := errors.AsType[*sandbox.LimitExceededError](apiErr.Err)
			assert.Equal(t, tc.wantLimit, limited)
			assert.Equal(t, tc.wantKilled, errors.Is(apiErr.Err, sandbox.ErrSandboxKilled))
			if tc.wantCreates > 0 {
				require.ErrorContains(t, apiErr.Err, "sandbox store unavailable")
				select {
				case <-client.cleanupDone:
				case <-time.After(5 * time.Second):
					require.Fail(t, "sandbox cleanup did not start")
				}
			}
		})
	}
}
