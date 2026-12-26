package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gogo/status"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"

	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// refusalRetryAfter is how long every API replica's eviction sweep leaves a
// node-refused, restored auto-pause alone before asking the node again.
const refusalRetryAfter = 10 * time.Second

const pauseTimeout = 80 * time.Second

// interruptedCreateKillTimeout bounds the best-effort kill of an instance a
// node may have created for a request that was cancelled before registration.
const interruptedCreateKillTimeout = 30 * time.Second

// killClaimAttempts bounds how many resumes a kill waits out before giving up.
const killClaimAttempts = 3

// SnapshotDeleteTimeout keeps a snapshot delete inside the kill claim that
// holds resumes back while it runs.
const SnapshotDeleteTimeout = redisreservations.KillClaimTTL - 5*time.Second

// ErrSandboxStillResuming means resumes kept winning against a kill.
var ErrSandboxStillResuming = errors.New("sandbox is still resuming")

// errKillRefused answers a kill the node refused while it migrates the
// sandbox: the record is running again, and the kill is answered as one of a
// held sandbox. It is sandbox.ErrLifecycleHeld too, which the evictor leaves
// for a later sweep.
var errKillRefused = fmt.Errorf("the node refused the kill: %w: %w", ErrSandboxLifecycleHeld, sandbox.ErrLifecycleHeld)

// KillAndClaim kills the running sandbox, if any, and claims its ID so that no
// resume can start while the caller deletes the snapshot. A resume already in
// flight is waited for, and the sandbox it started is killed too.
func (o *Orchestrator) KillAndClaim(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandbox.RemoveOpts) (claimID string, killed bool, err error) {
	for attempt := 1; ; attempt++ {
		err := o.RemoveSandbox(ctx, teamID, sandboxID, opts)
		switch {
		case err == nil:
			killed = true
		case errors.Is(err, ErrSandboxNotFound):
		default:
			return "", killed, err
		}

		claimID, claimed, err := o.sandboxStore.ClaimKill(ctx, teamID, sandboxID)
		if err != nil {
			return "", killed, fmt.Errorf("failed to claim sandbox for kill: %w", err)
		}
		if claimed {
			return claimID, killed, nil
		}
		if attempt == killClaimAttempts {
			return "", killed, ErrSandboxStillResuming
		}

		if err := o.sandboxStore.WaitForStart(ctx, teamID, sandboxID); err != nil {
			return "", killed, fmt.Errorf("%w: %w", ErrSandboxStillResuming, err)
		}
	}
}

// ReleaseKillClaim is best-effort; the claim also expires on its own.
func (o *Orchestrator) ReleaseKillClaim(ctx context.Context, teamID uuid.UUID, sandboxID, claimID string) {
	if err := o.sandboxStore.ReleaseKillClaim(ctx, teamID, sandboxID, claimID); err != nil {
		logger.L().Error(ctx, "failed to release paused-kill claim", zap.Error(err), logger.WithSandboxID(sandboxID))
	}
}

func (o *Orchestrator) RemoveSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandbox.RemoveOpts) error {
	ctx, span := tracer.Start(ctx, "remove-sandbox")
	defer span.End()

	// A pause outlives its caller, so it is tracked from the start: a drain
	// that already stopped waiting must not admit one.
	if opts.Action == sandbox.StateActionPause {
		releaseWork, ok := o.TrackWork()
		if !ok {
			return ErrDraining
		}
		defer releaseWork()
	}

	transition, alreadyDone, finish, err := o.sandboxStore.StartRemoving(ctx, teamID, sandboxID, opts)
	sbx := transition.Sandbox
	if err != nil {
		// For eviction, propagate all errors to the evictor.
		if opts.Eviction {
			return err
		}
		if errors.Is(err, sandbox.ErrLifecycleHeld) {
			return ErrSandboxLifecycleHeld
		}
		// The record's lock expired under this call before it wrote
		// anything, so a retry can succeed.
		if errors.Is(err, sandbox.ErrLockLost) {
			return err
		}

		switch opts.Action {
		case sandbox.StateActionKill:
			if errors.Is(err, sandbox.ErrNotFound) {
				logger.L().Info(ctx, "Sandbox not found, already removed",
					logger.WithSandboxID(sandboxID),
					zap.String("kill_reason", opts.Reason.String()),
				)

				return ErrSandboxNotFound
			}

			// A kill that joined one the node refused finds the record
			// running again.
			if pauseRefusalOf(err) != nil {
				return errKillRefused
			}

			// A kill that waited for a pause refused for a deleted record or
			// project finds the sandbox ended by that refusal.
			if waitedForSandboxDeleted(err) {
				logger.L().Info(ctx, "Sandbox was ended by a pause refused for a deleted record or project",
					logger.WithSandboxID(sandboxID),
					zap.String("kill_reason", opts.Reason.String()),
				)

				return nil
			}

			switch sbx.State {
			case sandbox.StateKilling:
				logger.L().Info(ctx, "Sandbox is already killed",
					logger.WithSandboxID(sandboxID),
					zap.String("kill_reason", opts.Reason.String()),
				)

				return nil
			default: // It shouldn't happen the sandbox ended in paused state
				logger.L().Error(ctx, "Error killing sandbox",
					zap.Error(err),
					logger.WithSandboxID(sandboxID),
					zap.String("kill_reason", opts.Reason.String()),
				)

				return ErrSandboxOperationFailed
			}
		case sandbox.StateActionPause:
			if errors.Is(err, sandbox.ErrNotFound) {
				logger.L().Info(ctx, "Sandbox not found for pause", logger.WithSandboxID(sandboxID))

				return ErrSandboxNotFound
			}

			if transErr, ok := errors.AsType[*sandbox.InvalidStateTransitionError](err); ok {
				if transErr.CurrentState == sandbox.StateKilling {
					logger.L().Info(ctx, "Sandbox is already killed", logger.WithSandboxID(sandboxID))

					return ErrSandboxNotFound
				}

				return fmt.Errorf("sandbox is in '%s' state: %w", transErr.CurrentState, err)
			}

			// A pause that joined one the node refused gets the answer the pause
			// it rode got: the retryable refusal, or the permanent unsupported one.
			if refusal := pauseRefusalOf(err); refusal != nil {
				return refusal
			}

			// A pause that joined one refused for a deleted record or project
			// gets that pause's answer.
			if waitedForSandboxDeleted(err) {
				return ErrSandboxDeleted
			}

			if errors.Is(err, sandbox.ErrExecutionMismatch) {
				return ErrExecutionChanged
			}

			logger.L().Error(ctx, "Error pausing sandbox", zap.Error(err), logger.WithSandboxID(sandboxID))

			return ErrSandboxOperationFailed
		default:
			logger.L().Error(ctx, "Invalid state action", logger.WithSandboxID(sandboxID), zap.String("state_action", opts.Action.Name))

			return ErrSandboxOperationFailed
		}
	}
	defer func() {
		finish(context.WithoutCancel(ctx), err)
	}()

	if alreadyDone {
		logger.L().Info(ctx, "Sandbox was already in the process of being removed", logger.WithSandboxID(sandboxID), zap.String("state", string(sbx.State)))

		if time.Since(sbx.EndTime) > sandbox.StaleCutoff && opts.Action.Effect == sandbox.TransitionExpires {
			o.sandboxStore.Remove(context.WithoutCancel(ctx), teamID, sandboxID, sbx.ExecutionID)
			o.reportSandboxRemoved(context.WithoutCancel(ctx), sbx, opts.Action)
		}

		return nil
	}

	if opts.Action == sandbox.StateActionPause {
		// Once the transition commits, caller cancellation must not abandon its snapshot.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), pauseTimeout)
		defer cancel()
	}

	// Team and cluster contexts travel explicitly: the evictor's sweep has
	// no request context.
	restoreOnRefusal := opts.Action == sandbox.StateActionPause &&
		o.featureFlagsClient.BoolFlag(ctx, featureflags.PauseRefusalRestoreFlag,
			featureflags.TeamContext(teamID.String()), featureflags.ClusterContext(sbx.ClusterID))

	preserveRecord := false
	defer func() {
		if preserveRecord {
			return
		}
		o.stampPausedExpiry(context.WithoutCancel(ctx), sbx)
		o.sandboxStore.Remove(context.WithoutCancel(ctx), teamID, sandboxID, sbx.ExecutionID)
		o.reportSandboxRemoved(context.WithoutCancel(ctx), sbx, opts.Action)
	}()
	err = o.removeSandboxFromNode(ctx, sbx, opts)
	if err != nil {
		if refusal := pauseRefusalOf(err); refusal != nil {
			// A checkpoint in flight is the node's word that the sandbox is
			// alive and the refusal ends with it; an unanswered envd probe
			// left the VM untouched and running; a refusal the node will never
			// admit (PauseUnsupportedError) would lose the sandbox for nothing
			// if killed. All three restore the record whatever the flag says
			// for a busy node. A kill is only ever refused for a checkpoint
			// in flight, a migration's.
			if restoreOnRefusal || errors.Is(refusal, PauseRefusedCheckpointInProgressError{}) || errors.Is(refusal, PauseRefusedEnvdUnresponsiveError{}) || errors.Is(refusal, PauseUnsupportedError{}) {
				outcome := o.restoreRefusedPause(context.WithoutCancel(ctx), transition, refusal)
				if opts.Action == sandbox.StateActionPause {
					o.recordRefusalRestore(ctx, sbx.TeamID.String(), outcome, opts.Eviction)
				}
				switch outcome {
				case restoreOutcomeRestored:
					preserveRecord = true
					err = &sandbox.RestoredTransitionError{Refusal: refusal}
				case restoreOutcomeSuperseded:
					preserveRecord = true
					err = sandbox.ErrTransitionRestored

					return fmt.Errorf("%w: %w", ErrSandboxNotFound, sandbox.ErrExecutionMismatch)
				}
			}

			if opts.Action == sandbox.StateActionKill {
				logger.L().Info(ctx, "Kill refused by the node while it migrates the sandbox",
					logger.WithSandboxID(sbx.SandboxID),
					zap.String("kill_reason", opts.Reason.String()),
					zap.Bool("restored", preserveRecord),
				)
				// A failed restore removes the record. The node would refuse
				// a kill of the sandbox again, so it is left to the orphan
				// reconciler.
				if !preserveRecord {
					return ErrSandboxOperationFailed
				}

				return errKillRefused
			}

			logger.L().Info(ctx, "Pause refused by the node",
				logger.WithSandboxID(sbx.SandboxID),
				zap.String("refusal", refusal.Error()),
				zap.Bool("restored", preserveRecord),
			)

			if !preserveRecord {
				// The node refused before it stopped the sandbox, so its route
				// is still live; the record is going away, so the VM goes now
				// rather than waiting for the orphan reconciler.
				o.killRefusedSandbox(ctx, sbx)

				return ErrSandboxOperationFailed
			}

			return refusal
		}

		if errors.Is(err, ErrSandboxDeleted) {
			return ErrSandboxDeleted
		}

		fields := []zap.Field{
			zap.String("state_action", opts.Action.Name),
			zap.Error(err),
			logger.WithSandboxID(sbx.SandboxID),
		}
		if opts.Action == sandbox.StateActionKill {
			fields = append(fields, zap.String("kill_reason", opts.Reason.String()))
		}

		logger.L().Error(ctx, "Error removing sandbox", fields...)

		return ErrSandboxOperationFailed
	}

	return nil
}

type restoreOutcome string

const (
	restoreOutcomeRestored      restoreOutcome = "restored"
	restoreOutcomeRestoreFailed restoreOutcome = "restore_failed"
	restoreOutcomeSuperseded    restoreOutcome = "superseded"
)

func (o *Orchestrator) recordRefusalRestore(ctx context.Context, teamID string, outcome restoreOutcome, eviction bool) {
	caller := "request"
	if eviction {
		caller = "eviction"
	}

	o.pauseRefusalRestoreCounter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("outcome", string(outcome)),
		attribute.String("caller", caller),
		telemetry.WithTeamID(teamID),
	))
}

func (o *Orchestrator) killRefusedSandbox(ctx context.Context, sbx sandbox.Sandbox) {
	ctx = context.WithoutCancel(ctx)
	node := o.getOrConnectNode(ctx, sbx.ClusterID, sbx.NodeID)
	if node == nil {
		logger.L().Error(ctx, "failed to get node to kill a refused sandbox after a failed restore", logger.WithNodeID(sbx.NodeID), logger.WithSandboxID(sbx.SandboxID))

		return
	}

	if err := o.killSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), sandbox.KillReasonOrphaned); err != nil {
		logger.L().Error(ctx, "failed to kill a refused sandbox after a failed restore", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))
	}
}

// restoreRefusedPause puts the record back to Running after the node refused
// the pause. Routing needs no repair: the node refuses before it stops the
// sandbox, so its route was never removed.
func (o *Orchestrator) restoreRefusedPause(ctx context.Context, transition sandbox.StateTransition, refusal error) restoreOutcome {
	sbx := transition.Sandbox
	_, err := o.sandboxStore.RestoreRunning(ctx, transition, sandbox.RestoreOpts{
		RetryAfter: refusalRetryAfter,
		// A checkpoint holding the sandbox, a guest agent that does not
		// answer or a capture the guest cannot take says nothing about the
		// node, so the sweep is held without charging the overstay budget a
		// busy node is measured against.
		HoldOnly: errors.Is(refusal, PauseRefusedCheckpointInProgressError{}) || errors.Is(refusal, PauseRefusedEnvdUnresponsiveError{}) || errors.Is(refusal, PauseUnsupportedError{}),
		// The guest agent's refusals keep their own episode, which the
		// evictor's bypass grace is measured against.
		EnvdRefusal: errors.Is(refusal, PauseRefusedEnvdUnresponsiveError{}),
	})
	if err != nil {
		if errors.Is(err, sandbox.ErrExecutionMismatch) || errors.Is(err, sandbox.ErrRestoreConflict) {
			logger.L().Warn(ctx, "Pause restore superseded", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))

			return restoreOutcomeSuperseded
		}

		logger.L().Error(ctx, "Failed to restore refused pause; falling back to removal",
			zap.Error(err),
			logger.WithSandboxID(sbx.SandboxID),
		)

		return restoreOutcomeRestoreFailed
	}

	// A resume can install a new incarnation right after the restore releases
	// its lock, so the ownership check reads the record back.
	current, err := o.sandboxStore.Get(ctx, sbx.TeamID, sbx.SandboxID)
	if errors.Is(err, sandbox.ErrNotFound) || (err == nil && current.ExecutionID != sbx.ExecutionID) {
		return restoreOutcomeSuperseded
	}
	if err != nil {
		logger.L().Warn(ctx, "Failed to verify pause ownership after successful restore", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))
	}

	return restoreOutcomeRestored
}

func (o *Orchestrator) removeSandboxFromNode(ctx context.Context, sbx sandbox.Sandbox, opts sandbox.RemoveOpts) error {
	ctx, span := tracer.Start(ctx, "remove-sandbox-from-node")
	defer span.End()

	stateAction, reason := opts.Action, opts.Reason

	node := o.getOrConnectNode(ctx, sbx.ClusterID, sbx.NodeID)
	if node == nil {
		fields := []zap.Field{
			logger.WithNodeID(sbx.NodeID),
		}
		if stateAction == sandbox.StateActionKill {
			fields = append(fields, zap.String("kill_reason", reason.String()))
		}

		logger.L().Error(ctx, "failed to get node", fields...)

		return fmt.Errorf("node '%s' not found", sbx.NodeID)
	}

	sbxlogger.I(sbx).Debug(ctx, "Removing sandbox",
		zap.Bool("auto_pause", sbx.AutoPause),
		zap.String("state_action", stateAction.Name),
	)

	switch stateAction {
	case sandbox.StateActionPause:
		err := o.pauseSandbox(ctx, node, sbx, opts)
		if err != nil {
			if dberrors.IsForeignKeyViolation(err) {
				killErr := o.killSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), sandbox.KillReasonBaseTemplateMissing)
				logger.L().Error(ctx, "Pause failed due to missing base template, killed sandbox as fallback",
					logger.WithSandboxID(sbx.SandboxID),
					zap.String("base_template_id", sbx.BaseTemplateID),
					zap.String("kill_reason", sandbox.KillReasonBaseTemplateMissing.String()),
					zap.NamedError("pause_error", err),
					zap.NamedError("kill_error", killErr),
				)

				return fmt.Errorf("failed to pause sandbox '%s': base template no longer exists: %w", sbx.SandboxID, err)
			}

			// Nothing was saved and the record is about to leave the store,
			// so the VM goes now instead of waiting for the orphan reconciler.
			if errors.Is(err, ErrSandboxDeleted) {
				killErr := o.killSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), sandbox.KillReasonSaveIntoDeleted)
				level := zap.InfoLevel
				if killErr != nil {
					level = zap.WarnLevel
				}
				logger.L().Log(ctx, level, "Pause refused for a deleted sandbox or project, killing the sandbox",
					logger.WithSandboxID(sbx.SandboxID),
					logger.WithTeamID(sbx.TeamID.String()),
					zap.String("kill_reason", sandbox.KillReasonSaveIntoDeleted.String()),
					zap.NamedError("kill_error", killErr),
				)
				// The cached snapshot may still hold the deleted record, which
				// would answer a later pause or fork as already paused.
				o.snapshotCache.Invalidate(context.WithoutCancel(ctx), sbx.SandboxID)

				return err
			}

			return fmt.Errorf("failed to auto pause sandbox '%s': %w", sbx.SandboxID, err)
		}

		return nil
	case sandbox.StateActionKill:
		return o.killSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), reason)
	}

	return nil
}

// endPoweredOffSandbox ends a sandbox whose guest powered off with its
// timeout action, as the evictor would at its end time.
func (o *Orchestrator) endPoweredOffSandbox(ctx context.Context, sbx sandbox.NodeSandbox) {
	if o.sandboxEvictor == nil {
		return
	}

	o.sandboxEvictor.EvictPoweredOff(ctx, sbx)
}

// endEndedSandbox ends the record of a sandbox its node reports ended without
// being asked to, as a requested kill would, instead of leaving it running
// until its end time. Only the listed execution is ended, and only while its
// record is running: a later sync or another API instance finds it gone or
// killing and does nothing, and a pause or kill in flight has its own end.
func (o *Orchestrator) endEndedSandbox(ctx context.Context, node sandbox.NodeSandbox) {
	sbx, err := o.sandboxStore.Get(ctx, node.TeamID, node.SandboxID)
	// Only the node the record places the sandbox on may end it.
	if err != nil || sbx.ExecutionID != node.ExecutionID || sbx.NodeID != node.NodeID || sbx.ClusterID != node.ClusterID || sbx.State != sandbox.StateRunning {
		return
	}

	logger.L().Info(ctx, "Sandbox ended on its node, ending it in the store",
		logger.WithSandboxID(node.SandboxID),
		logger.WithNodeID(node.NodeID),
		zap.String("guest_event", node.GuestEvent),
	)

	err = o.RemoveSandbox(ctx, node.TeamID, node.SandboxID, sandbox.RemoveOpts{
		Action:            sandbox.StateActionKill,
		Reason:            sandbox.KillReasonEndedOnNode,
		ExpectExecutionID: node.ExecutionID,
	})
	if err != nil && !errors.Is(err, ErrSandboxNotFound) {
		logger.L().Warn(ctx, "Failed to end a sandbox that ended on its node", zap.Error(err), logger.WithSandboxID(node.SandboxID))
	}
}

func (o *Orchestrator) killOrphanSandbox(ctx context.Context, sbx sandbox.NodeSandbox) {
	node := o.GetNode(sbx.ClusterID, sbx.NodeID)
	if node == nil {
		logger.L().Error(ctx, "Node not found for orphan sandbox kill",
			logger.WithSandboxID(sbx.SandboxID),
			logger.WithNodeID(sbx.NodeID),
			zap.String("kill_reason", sandbox.KillReasonOrphaned.String()),
		)

		return
	}

	err := o.killSandboxOnNode(ctx, node, sbx, sandbox.KillReasonOrphaned)
	if err != nil {
		logger.L().Error(ctx, "Failed to kill orphan sandbox on node",
			zap.Error(err),
			logger.WithSandboxID(sbx.SandboxID),
			logger.WithNodeID(sbx.NodeID),
			zap.String("kill_reason", sandbox.KillReasonOrphaned.String()),
		)
	}
}

// compensateInterruptedCreate best-effort kills an instance a node may have
// created for a request whose context was cancelled before the API registered
// it. It runs the same node-side kill as the orphan reconciler, just eagerly on
// the failure path so the leak window is near-zero instead of an orphan grace
// period. A no-op on the node (NotFound) is handled by killSandboxOnNode, so a
// create the node never actually completed costs only a cheap delete RPC. The
// caller must pass a context detached from the cancelled request.
func (o *Orchestrator) compensateInterruptedCreate(ctx context.Context, node *nodemanager.Node, sandboxID, executionID string, vcpu, ramMB int64) {
	ctx, cancel := context.WithTimeout(ctx, interruptedCreateKillTimeout)
	defer cancel()

	nodeSbx := sandbox.NodeSandbox{
		SandboxID:   sandboxID,
		ExecutionID: executionID,
		NodeID:      node.ID,
		ClusterID:   node.ClusterID,
		VCpu:        vcpu,
		RamMB:       ramMB,
	}

	if err := o.killSandboxOnNode(ctx, node, nodeSbx, sandbox.KillReasonOrphaned); err != nil {
		logger.L().Error(ctx, "Failed to compensate interrupted sandbox create on node",
			zap.Error(err),
			logger.WithSandboxID(sandboxID),
			logger.WithNodeID(node.ID),
			zap.String("kill_reason", sandbox.KillReasonOrphaned.String()),
		)
	}
}

func (o *Orchestrator) killSandboxOnNode(
	ctx context.Context,
	node *nodemanager.Node,
	sbx sandbox.NodeSandbox,
	reason sandbox.KillReason,
) error {
	killReason := reason.String()
	req := &orchestrator.SandboxDeleteRequest{
		SandboxId:  sbx.SandboxID,
		KillReason: &killReason,
	}

	client, ctx := node.GetSandboxClient(ctx, sbx.TeamID.String())
	_, err := client.Sandbox.Delete(ctx, req)
	st, ok := status.FromError(err)
	switch {
	case ok && st.Code() == codes.NotFound:
		logger.L().Info(ctx, "Sandbox not found during kill",
			logger.WithSandboxID(sbx.SandboxID),
			logger.WithNodeID(node.ID),
			zap.String("kill_reason", killReason),
		)

		return nil
	case ok && st.Code() == codes.ResourceExhausted && isCheckpointInProgress(err):
		// The node refuses to kill a sandbox it is migrating with the answer
		// a pause gets: a checkpoint is in flight and the sandbox runs on.
		return PauseRefusedCheckpointInProgressError{}
	case err != nil:
		return fmt.Errorf("failed to delete sandbox: %w", err)
	}

	node.OptimisticRemove(ctx, nodeSandboxResources(sbx))

	return nil
}

func nodeSandboxResources(sbx sandbox.NodeSandbox) nodemanager.SandboxResources {
	return nodemanager.SandboxResources{
		CPUs:      sbx.VCpu,
		MiBMemory: sbx.RamMB,
		HugePages: sbx.HugePages,
	}
}
