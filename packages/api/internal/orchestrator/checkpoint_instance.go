package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// restoreCheckpointed ends the transition of a checkpoint the node completed.
// The record goes back to Running together with the network the node
// reported for the execution it left running, an absent placement included,
// in one write that refuses a record another execution replaced or that left
// Snapshotting. A node that predates the report, or reports another
// execution's placement, leaves the recorded placement. A superseded record
// is left as it is. A record whose write fails stays Snapshotting, as a
// failed restore leaves it, instead of serving with a placement its VM no
// longer has, and the error is returned. The healthy VM keeps running.
func (o *Orchestrator) restoreCheckpointed(ctx context.Context, transition sandbox.StateTransition, network *orchestrator.SandboxCheckpointNetwork, finish func(error)) error {
	ctx = context.WithoutCancel(ctx)
	defer finish(sandbox.ErrSkipRestore)
	sbx := transition.Sandbox
	var err error
	if placement := network.GetPlacement(); network != nil && (placement == nil || placement.GetExecutionId() == sbx.ExecutionID) {
		_, err = o.sandboxStore.RestoreCheckpointed(ctx, transition, placement)
	} else {
		if network != nil {
			logger.L().Warn(ctx, "Checkpoint reported another execution's network placement", logger.WithSandboxID(sbx.SandboxID))
		}
		_, err = o.sandboxStore.RestoreRunning(ctx, transition, sandbox.RestoreOpts{})
	}
	var stateChanged *sandbox.InvalidStateTransitionError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, sandbox.ErrExecutionMismatch), errors.As(err, &stateChanged), errors.Is(err, sandbox.ErrNotFound):
		logger.L().Warn(ctx, "Checkpointed sandbox record was superseded", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))

		return nil
	default:
		return fmt.Errorf("restore the checkpointed sandbox: %w", err)
	}
}
