package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gogo/status"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"

	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/storageopts"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

type checkpointSession struct {
	transition sandbox.StateTransition
	node       *nodemanager.Node
	finish     func(error)
}

// withCheckpoint holds the source execution while the caller prepares and
// captures its build. Both fork and snapshot writes start after admission.
func (o *Orchestrator) withCheckpoint(ctx context.Context, teamID uuid.UUID, sandboxID string, run func(checkpointSession) error) error {
	// Tracked from the start, like a pause: a checkpoint's work can outlive
	// the request, and a drain that already stopped waiting must not admit one.
	releaseWork, ok := o.TrackWork()
	if !ok {
		return ErrDraining
	}
	defer releaseWork()

	transition, alreadyDone, finishSnapshotting, err := o.sandboxStore.StartRemoving(ctx, teamID, sandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionSnapshot})
	if err != nil {
		return fmt.Errorf("failed to start snapshotting: %w", err)
	}

	if alreadyDone {
		return &sandbox.InvalidStateTransitionError{
			CurrentState: sandbox.StateSnapshotting,
			TargetState:  sandbox.StateSnapshotting,
		}
	}

	// finish completes the snapshotting transition exactly once.
	// On success (nil) it restores the sandbox to Running.
	// On error it leaves the state as Snapshotting so that
	// RemoveSandbox can transition directly to Killing.
	var once sync.Once
	finish := func(err error) {
		once.Do(func() {
			finishSnapshotting(context.WithoutCancel(ctx), err)
		})
	}
	defer finish(nil)

	sbx := transition.Sandbox
	node := o.getOrConnectNode(ctx, sbx.ClusterID, sbx.NodeID)
	if node == nil {
		return fmt.Errorf("node '%s' not found", sbx.NodeID)
	}

	o.confirmDiskSize(ctx, node, &transition.Sandbox)

	err = run(checkpointSession{transition: transition, node: node, finish: finish})
	// The save was refused before the node was asked, so the sandbox still
	// runs: end it as a failed checkpoint is ended.
	if errors.Is(err, ErrSandboxDeleted) {
		cleanupCtx := context.WithoutCancel(ctx)
		// The cached snapshot may still hold the deleted record, which would
		// answer a later pause or fork as already paused. It is cleared before
		// the transition is released: from then on a pause can find the
		// sandbox being killed or gone, and is answered from the cache.
		// The entry is dropped first: Invalidate can wait for a cache writer
		// until the transition's marker has run out, and a kill that gets
		// past the marker leaves a pause to the cache as well.
		o.snapshotCache.Drop(cleanupCtx, sbx.SandboxID)
		o.snapshotCache.Invalidate(cleanupCtx, sbx.SandboxID)
		finish(err)

		killErr := o.RemoveSandbox(cleanupCtx, sbx.TeamID, sbx.SandboxID, sandbox.RemoveOpts{
			Action:            sandbox.StateActionKill,
			Reason:            sandbox.KillReasonSaveIntoDeleted,
			ExpectExecutionID: sbx.ExecutionID,
		})
		if killErr != nil && !errors.Is(killErr, ErrSandboxNotFound) {
			telemetry.ReportError(cleanupCtx, "error killing sandbox after a save into a deleted record or project was refused", killErr)
		}
	}

	return err
}

// Both operations use the same node checkpoint. The caller publishes either
// a private fork build or a snapshot with the sandbox's resume settings.
type checkpointBuild struct {
	id             uuid.UUID
	envID          string
	filesystemOnly bool
	publish        func(disk capturedDisk) error
}

// capturedDisk is the disk as the node captured it. The build's row may have been
// begun with an older size.
type capturedDisk struct {
	// sizeMB is 0 when the node did not say.
	sizeMB int64
	// resizesMB are the resizes still open at that size.
	resizesMB []int64
}

func (o *Orchestrator) captureCheckpoint(ctx context.Context, cp checkpointSession, build checkpointBuild) error {
	sbx := cp.transition.Sandbox
	// Checkpoint pauses the sandbox, snapshots it, and resumes it on the
	// orchestrator with the same ExecutionID. On error the orchestrator
	// kills the sandbox itself; RemoveSandbox is still needed to clean up
	// API-side state (store, routing, analytics).
	client, childCtx := cp.node.GetSandboxClient(ctx, sbx.TeamID.String())
	checkpointed, err := client.Sandbox.Checkpoint(childCtx, &orchestrator.SandboxCheckpointRequest{
		SandboxId:      sbx.SandboxID,
		BuildId:        build.id.String(),
		Metadata:       map[string]string{storageopts.ObjectMetadataTemplateID: build.envID},
		FilesystemOnly: build.filesystemOnly,
	})
	if err != nil {
		// Cleanup must run even when the checkpoint failed because this
		// request's context was cancelled (e.g. client disconnect) — a
		// cancelled ctx must not leave the build non-failed while the
		// sandbox is restored to Running.
		cleanupCtx := context.WithoutCancel(ctx)

		o.failSnapshotBuild(cleanupCtx, build.id, err)

		// The orchestrator returns these when the sandbox is still running
		// healthy on its node (rejected before pausing the VM, or an
		// in-place checkpoint that only lost its artifact): restore it to
		// Running instead of killing it.
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.FailedPrecondition:
				cp.finish(nil)
				if isFilesystemOnlyDisabled(err) {
					return FilesystemOnlyDisabledError{}
				}
				if isCheckpointInProgress(err) {
					return PauseRefusedCheckpointInProgressError{}
				}
				if refusal := pauseRefusal(err); errors.Is(refusal, PauseUnsupportedError{}) {
					return refusal
				}

				return fmt.Errorf("checkpoint rejected: %w", err)
			case codes.ResourceExhausted:
				cp.finish(nil)
				if refusal := pauseRefusal(err); errors.Is(refusal, PauseRefusedDiskWritesLostError{}) {
					return refusal
				}
				if isEnvdUnresponsive(err) {
					return PauseRefusedEnvdUnresponsiveError{}
				}

				return PauseQueueExhaustedError{}
			case codes.Canceled, codes.DeadlineExceeded:
				// Only when OUR ctx died (client disconnect): the code is then
				// generated by the gRPC client locally and masks the
				// orchestrator's real verdict — the checkpoint may have
				// succeeded, been rejected with the sandbox healthy, or
				// failed either way. Killing on unknown destroys a healthy
				// in-place sandbox (the node keeps it running through a
				// checkpoint); restoring at worst leaves a stale row that
				// expiry eviction cleans up. A Canceled that arrives WITHOUT
				// our ctx being done is the orchestrator's own and falls
				// through to the kill below.
				if ctx.Err() != nil {
					cp.finish(nil)

					return fmt.Errorf("checkpoint abandoned by caller: %w", err)
				}
			}
		}

		// Complete the snapshotting transition with error — leaves state as
		// Snapshotting (no restore to Running) and clears the transition key
		// so RemoveSandbox can proceed without deadlock.
		cp.finish(err)

		if killErr := o.RemoveSandbox(cleanupCtx, sbx.TeamID, sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionKill}); killErr != nil {
			telemetry.ReportError(cleanupCtx, "error killing sandbox after failed checkpoint", killErr)
		}

		return fmt.Errorf("checkpoint failed: %w", err)
	}

	var disk capturedDisk
	if takeReportedDiskSize(ctx, &sbx, checkpointed.DiskSizeMb) { //nolint:protogetter // nil tells an unknown size from an impossible one.
		disk = capturedDisk{sizeMB: sbx.TotalDiskSizeMB, resizesMB: diskResizeSizesMB(sbx)}
	}
	if err := build.publish(disk); err != nil {
		return errors.Join(fmt.Errorf("error updating build status: %w", err), o.restoreCheckpointed(ctx, cp.transition, checkpointed.GetNetwork(), cp.finish))
	}

	if err := o.restoreCheckpointed(ctx, cp.transition, checkpointed.GetNetwork(), cp.finish); err != nil {
		return err
	}

	telemetry.ReportEvent(ctx, "Checkpoint completed")

	return nil
}

// restoreCheckpointed ends the transition of a checkpoint the node completed.
// The record goes back to Running together with the network the node
// reported for the execution it left running, an absent placement included,
// in one write that refuses a record another execution replaced or that left
// Snapshotting. A node that predates the report leaves the recorded placement.
// One that reports another execution's placement did not answer for this one, so
// its lost writes and the end of its run stay as well. A superseded record
// is left as it is. A record whose write fails stays Snapshotting, as a
// failed restore leaves it, instead of serving with a placement its VM no
// longer has, and the error is returned. The healthy VM keeps running.
func (o *Orchestrator) restoreCheckpointed(ctx context.Context, transition sandbox.StateTransition, network *orchestrator.SandboxCheckpointNetwork, finish func(error)) error {
	ctx = context.WithoutCancel(ctx)
	defer finish(sandbox.ErrSkipRestore)
	sbx := transition.Sandbox
	placement := network.GetPlacement()
	if placement != nil && placement.GetExecutionId() != sbx.ExecutionID {
		logger.L().Warn(ctx, "Checkpoint reported another execution's network placement", logger.WithSandboxID(sbx.SandboxID))
		network = nil
	} else {
		if sbx.DiskLossUnresolved() || !sbx.RanUntil.IsZero() {
			transition.Sandbox.RanUntil = later(sbx.RanUntil, time.Now())
		}
		// The node captured the disk, so a lost-writes episode is over.
		transition.Sandbox.DiskRefusedSince, transition.Sandbox.DiskRefusedUntil = time.Time{}, time.Time{}
	}
	var err error
	if network != nil {
		_, err = o.sandboxStore.RestoreCheckpointed(ctx, transition, placement)
	} else {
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
