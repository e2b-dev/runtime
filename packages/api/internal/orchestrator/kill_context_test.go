package orchestrator

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

type killContextClient struct {
	orchestrator.SandboxServiceClient

	deleteFn func(context.Context, *orchestrator.SandboxDeleteRequest) error
}

func (c *killContextClient) Delete(ctx context.Context, in *orchestrator.SandboxDeleteRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	if err := c.deleteFn(ctx, in); err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func TestRemoveSandbox_KillCompletesDeleteAfterCallerCancellation(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name            string
		beforeDeleteRPC bool
		callerTimeout   time.Duration
	}{
		{name: "before_delete_rpc", beforeDeleteRPC: true, callerTimeout: 5 * time.Second},
		{name: "during_rpc", callerTimeout: 5 * time.Second},
		{name: "long_caller_deadline", callerTimeout: 10 * time.Minute},
		{name: "no_caller_deadline"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var f refusalFixture
			var cancel context.CancelFunc
			hook := &transitionCommitHook{afterCommit: func() {
				stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
				require.NoError(t, err)
				require.Equal(t, sandbox.StateKilling, stored.State)
				if tt.beforeDeleteRPC {
					cancel()
				}
			}}
			f = newRefusalFixture(t, true, consts.LocalClusterID, nil, hook)
			ctx := context.WithValue(t.Context(), pauseContextKey{}, "kill-request-value")
			if tt.callerTimeout > 0 {
				ctx, cancel = context.WithTimeout(ctx, tt.callerTimeout)
			} else {
				ctx, cancel = context.WithCancel(ctx)
			}
			defer cancel()

			var vmKilled atomic.Bool
			node := f.o.GetNode(f.sbx.ClusterID, f.sbx.NodeID)
			require.NotNil(t, node)
			node.SetSandboxClient(&killContextClient{deleteFn: func(deleteCtx context.Context, in *orchestrator.SandboxDeleteRequest) error {
				cancel()
				assert.Equal(t, f.sbx.SandboxID, in.GetSandboxId())
				assert.Equal(t, "kill-request-value", deleteCtx.Value(pauseContextKey{}))
				if err := deleteCtx.Err(); err != nil {
					return err
				}
				deadline, ok := deleteCtx.Deadline()
				require.True(t, ok, "the Delete RPC must run with a bounded kill timeout")
				assert.WithinDuration(t, time.Now().Add(killTimeout), deadline, 2*time.Second)
				vmKilled.Store(true)

				return nil
			}})

			require.NoError(t, f.o.RemoveSandbox(ctx, f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{
				Action: sandbox.StateActionKill,
				Reason: sandbox.KillReasonRequest,
			}))
			require.True(t, hook.fired.Load())
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			require.True(t, vmKilled.Load(), "the node Delete RPC must kill the VM even when the caller cancels")

			_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
			require.ErrorIs(t, err, sandbox.ErrNotFound)
		})
	}
}

func TestRemoveSandbox_CanceledKillDoesNotAcquireTransition(t *testing.T) {
	t.Parallel()

	f := newRefusalFixture(t, true, consts.LocalClusterID, nil)

	err := f.o.RemoveSandbox(cancelledContext(t), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{
		Action: sandbox.StateActionKill,
		Reason: sandbox.KillReasonRequest,
	})
	require.Error(t, err)

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandbox.StateRunning, stored.State)
}
