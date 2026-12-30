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
	redisbackend "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// refusalRetryAfter is how long every API replica's eviction sweep leaves a
// node-refused, restored auto-pause alone before asking the node again.
const refusalRetryAfter = 10 * time.Second

// The retry window of a disk that lost writes starts at minDiskRefusalRetry and
// doubles with each refused sweep up to maxDiskRefusalRetry. Every retry
// inserts a build row before the node is asked, so the minimum is also what
// bounds the failed rows of the sweeps to one an hour.
const (
	minDiskRefusalRetry = time.Hour
	maxDiskRefusalRetry = 4 * time.Hour
)

// keepsSweepRetryAfter is the retry window of a refusal that leaves the next sweep
// where it is. It is not zero because the store tells by a new window that a
// transition was restored already.
const keepsSweepRetryAfter = time.Millisecond

// A record that must not be given up is written back up to restoreAttempts
// times, with a wait that starts at restoreRetryDelay and doubles: 37.75 s when
// every attempt runs into its timeout, but no longer than refusalWriteBound after
// the transition began, see transitionContext. What that leaves until the marker
// expires is for a publication of the outcome that hangs too.
const (
	restoreAttempts       = 6
	restoreRetryDelay     = 250 * time.Millisecond
	restoreAttemptTimeout = 5 * time.Second
	refusalWriteBound     = pauseTimeout + restoreAttemptTimeout
)

const pauseTimeout = 80 * time.Second

// lateWriteTimeout is what a write of a transition still gets when the time it
// belongs to is over.
const lateWriteTimeout = time.Second

// snapshotDropWait is what the drop of a refused pause's cached snapshot still
// gets when that time is over: the drop's own limit in Redis.
const snapshotDropWait = 2 * time.Second

// transitionContext bounds the work that follows the node's answer to bound
// after the transition began. Once the store's transition marker expires, a
// request that joined the transition is told that it succeeded, so the outcome
// must be published before. Work that starts too late still gets
// lateWriteTimeout: without its record a kept sandbox is lost.
func transitionContext(ctx context.Context, transition sandbox.StateTransition, bound time.Duration) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, later(transition.BegunAt.Add(bound), time.Now().Add(lateWriteTimeout)))
}

// untilDone returns the answer of work, or ctx's error once ctx ends without one.
// The API's Redis client does not end a command it has sent at the deadline of its
// context, so work can still be in that command then. It sends no other but the
// release of its lock, and ends by itself. Work must be safe to finish late.
func untilDone[T any](ctx context.Context, work func(ctx context.Context) (T, error)) (T, error) {
	type answer struct {
		value T
		err   error
	}
	answers := make(chan answer, 1)
	go func() {
		value, err := work(ctx)
		answers <- answer{value, err}
	}()

	select {
	case a := <-answers:
		return a.value, a.err
	case <-ctx.Done():
		var none T

		return none, fmt.Errorf("no answer from the store in time: %w", ctx.Err())
	}
}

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
	return o.removeSandbox(ctx, teamID, sandboxID, opts, nil)
}

// removeSandbox is RemoveSandbox, or with restart set the pause of that restart.
func (o *Orchestrator) removeSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandbox.RemoveOpts, restart *DiskRestart) error {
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
				if restart != nil {
					return ErrSandboxNotFound
				}

				return o.answerNotOnRecord(ctx, teamID, sandboxID, "")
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
	// What has to happen once the transition began, whatever became of the caller.
	cleanupCtx := context.WithoutCancel(ctx)
	if restart != nil {
		var cancel context.CancelFunc
		cleanupCtx, cancel = context.WithDeadline(cleanupCtx, restart.Until)
		defer cancel()
	}
	defer func() {
		endCtx, cancelEnd := restart.recordContext(cleanupCtx)
		defer cancelEnd()
		finishCtx, cancel := transitionContext(endCtx, transition, redisbackend.TransitionKeyTTL)
		defer cancel()
		finish(finishCtx, err)
	}()

	if alreadyDone {
		logger.L().Info(ctx, "Sandbox was already in the process of being removed", logger.WithSandboxID(sandboxID), zap.String("state", string(sbx.State)))

		if time.Since(sbx.EndTime) > sandbox.StaleCutoff && opts.Action.Effect == sandbox.TransitionExpires {
			o.sandboxStore.Remove(context.WithoutCancel(ctx), teamID, sandboxID, sbx.ExecutionID)
			o.reportSandboxRemoved(context.WithoutCancel(ctx), sbx, opts.Action)
		}

		if opts.Action == sandbox.StateActionPause && !opts.Eviction && transition.InFlightID == "" {
			if answer := o.answerLeftPausing(cleanupCtx, sbx); !errors.Is(answer, ErrSandboxNotFound) {
				return answer
			}
			if restart == nil {
				return o.answerNotOnRecord(cleanupCtx, teamID, sandboxID, sbx.ExecutionID)
			}
		}
		if restart != nil {
			return ErrPauseJoined
		}

		return nil
	}

	if restart != nil {
		var answer error
		if answer, err = o.beginDiskRestart(cleanupCtx, &transition, restart); err != nil {
			return answer
		}
		sbx = transition.Sandbox
	}

	if opts.Action == sandbox.StateActionPause {
		// Once the transition commits, caller cancellation must not abandon its snapshot.
		deadline := time.Now().Add(pauseTimeout)
		if restart != nil {
			deadline = restart.pauseDeadline(deadline)
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(context.WithoutCancel(ctx), deadline)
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
		// A pause refused for a deleted record or project has no live snapshot
		// to stamp, and the stamp's cache clear would wait for a cache writer
		// and hold the refusal back.
		if !errors.Is(err, ErrSandboxDeleted) {
			o.stampPausedExpiry(cleanupCtx, sbx)
		}
		removeCtx, cancel := restart.recordContext(cleanupCtx)
		defer cancel()
		o.sandboxStore.Remove(removeCtx, teamID, sandboxID, sbx.ExecutionID)
		o.reportSandboxRemoved(context.WithoutCancel(ctx), sbx, opts.Action)
	}()
	snapshotBuildID, ran, err := o.removeSandboxFromNode(ctx, &sbx, opts)
	if err != nil && restart != nil {
		if kept, answer, ended := o.keepAfterFailedPause(cleanupCtx, transition, sbx, err, restart); kept {
			preserveRecord, err = true, ended

			return answer
		}
	}
	refusal := pauseRefusalOf(err)
	// A node lists a sandbox that ended by itself for minutes only, so that
	// answers for the run up to now as well.
	if !sbx.RanUntil.IsZero() && (ran || refusal != nil || opts.Reason == sandbox.KillReasonEndedOnNode) {
		sbx.RanUntil = later(sbx.RanUntil, time.Now())
	}
	if err != nil {
		if refusal != nil {
			killReason := sandbox.KillReasonOrphaned
			// A kill is only ever refused for a checkpoint in flight, a
			// migration's.
			if o.diskLossLimitReached(ctx, transition, refusal, opts) {
				killReason = sandbox.KillReasonTimeout
				o.recordRefusalRestore(ctx, sbx.TeamID.String(), restoreOutcomeLimitReached, opts.Eviction)
				logger.L().Error(ctx, "Sandbox whose disk lost writes reached the longest time it may run past its end time; killing it, its disk is lost",
					logger.WithSandboxID(sbx.SandboxID),
					logger.WithTeamID(sbx.TeamID.String()),
					logger.WithNodeID(sbx.NodeID),
					zap.String("kill_reason", killReason.String()),
					zap.Duration("past_expiry", time.Since(*transition.OriginalEndTime)),
				)
			} else if restoreOnRefusal || keepsSandbox(refusal) || keepsRecord(sbx, refusal, opts.Action) {
				outcome := o.restoreRefusedPause(cleanupCtx, transition, refusal, opts)
				if opts.Action == sandbox.StateActionPause {
					o.recordRefusalRestore(ctx, sbx.TeamID.String(), outcome, opts.Eviction)
				}
				switch outcome {
				case restoreOutcomeRestored, restoreOutcomeUnsettled:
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
				o.killRefusedSandbox(ctx, sbx, killReason)

				return ErrSandboxOperationFailed
			}

			return refusal
		}

		if errors.Is(err, ErrSandboxDeleted) {
			o.clearRefusedPause(ctx, transition)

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

	if restart != nil {
		restart.BuildID = snapshotBuildID
		// The sandbox runs on in a moment, so a pause that joined this one gets a
		// refusal to retry on, not a success.
		err = &sandbox.RestoredTransitionError{Refusal: PauseRefusedCheckpointInProgressError{}}
	}

	return nil
}

// answerLeftPausing answers a pause of a sandbox that nobody pauses: an earlier
// pause ended without taking its record. If that pause took its snapshot, the
// record goes and the sandbox is a paused one. Otherwise, as after
// restoreOutcomeUnsettled, the sandbox can still run as the only copy of its
// state, so the record stays.
func (o *Orchestrator) answerLeftPausing(ctx context.Context, sbx sandbox.Sandbox) error {
	last, err := o.sqlcDB.GetLastSnapshot(ctx, sbx.SandboxID)
	if err != nil && !dberrors.IsNotFoundError(err) {
		logger.L().Error(ctx, "Failed to look up the snapshot of a sandbox left pausing", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))

		return ErrSandboxOperationFailed
	}

	if config := last.Snapshot.Config; config != nil && sbx.ExecutionID != "" && config.PausedExecutionID == sbx.ExecutionID {
		o.sandboxStore.Remove(ctx, sbx.TeamID, sbx.SandboxID, sbx.ExecutionID)

		return ErrSandboxNotFound
	}

	logger.L().Warn(ctx, "Sandbox was left pausing by an earlier pause without a snapshot", logger.WithSandboxID(sbx.SandboxID))

	return ErrSandboxOperationFailed
}

type restoreOutcome string

const (
	restoreOutcomeRestored      restoreOutcome = "restored"
	restoreOutcomeRestoreFailed restoreOutcome = "restore_failed"
	restoreOutcomeSuperseded    restoreOutcome = "superseded"
	// restoreOutcomeUnsettled leaves the VM running, and the record pausing
	// unless a write that got no answer in time lands. As for any record left
	// pausing, nothing restores it: the sweep ends it once it is stale.
	restoreOutcomeUnsettled restoreOutcome = "unsettled"
	// restoreOutcomeLimitReached: not restored but killed, see
	// diskLossLimitReached.
	restoreOutcomeLimitReached restoreOutcome = "limit_reached"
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

func (o *Orchestrator) killRefusedSandbox(ctx context.Context, sbx sandbox.Sandbox, reason sandbox.KillReason) {
	ctx = context.WithoutCancel(ctx)
	node := o.getOrConnectNode(ctx, sbx.ClusterID, sbx.NodeID)
	if node == nil {
		logger.L().Error(ctx, "failed to get node to kill a refused sandbox after a failed restore", logger.WithNodeID(sbx.NodeID), logger.WithSandboxID(sbx.SandboxID))

		return
	}

	if err := o.killSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), reason); err != nil {
		logger.L().Error(ctx, "failed to kill a refused sandbox after a failed restore", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))
	}
}

// keepsSandbox reports a refusal that restores the record whatever the flag
// says for a busy node. A checkpoint in flight is the node's word that the
// sandbox is alive and the refusal ends with it; an unanswered envd probe left
// the VM untouched and running; a refusal the node will never admit
// (PauseUnsupportedError) would lose the sandbox for nothing if killed; and a
// disk that could not store every write exists only on the node, so a kill
// would lose all of it.
func keepsSandbox(refusal error) bool {
	return errors.Is(refusal, PauseRefusedCheckpointInProgressError{}) ||
		errors.Is(refusal, PauseRefusedEnvdUnresponsiveError{}) ||
		errors.Is(refusal, PauseUnsupportedError{}) ||
		errors.Is(refusal, PauseRefusedDiskWritesLostError{})
}

// keepsRecord reports a refused pause whose record is not removed, nor its VM
// killed, when the store does not take the record back.
func keepsRecord(sbx sandbox.Sandbox, refusal error, action sandbox.StateAction) bool {
	return action == sandbox.StateActionPause &&
		(errors.Is(refusal, PauseRefusedDiskWritesLostError{}) || sbx.DiskLossUnresolved())
}

// diskLossLimitReached reports a refused sweep that ends the sandbox, because its
// disk lost writes and it has run past its end time for as long as
// AutoPauseDiskWritesLostKillMs lets it. A request to save the sandbox never ends
// it, and neither does a refusal after which the next pause may capture the disk:
// of a busy node, of one that checkpoints the sandbox, for a guest that has just
// powered off, or for the first check its guest agent missed.
func (o *Orchestrator) diskLossLimitReached(ctx context.Context, transition sandbox.StateTransition, refusal error, opts sandbox.RemoveOpts) bool {
	sbx := transition.Sandbox
	if opts.Action != sandbox.StateActionPause || !opts.Eviction || !sbx.DiskLossUnresolved() ||
		transition.OriginalEndTime == nil || transition.OriginalEndTime.IsZero() {
		return false
	}
	now := time.Now()
	// A powered-off guest's refusal matches the one of a silent agent.
	agentStillSilent := errors.Is(refusal, PauseRefusedEnvdUnresponsiveError{}) &&
		!errors.Is(refusal, PauseRefusedGuestPoweredOffError{}) && sbx.EnvdRefusalEpisodeStart(now).Before(now)
	if !agentStillSilent && !errors.Is(refusal, PauseRefusedDiskWritesLostError{}) && !errors.Is(refusal, PauseUnsupportedError{}) {
		return false
	}
	limitMs := o.featureFlagsClient.IntFlag(ctx, featureflags.AutoPauseDiskWritesLostKillMs,
		featureflags.TeamContext(sbx.TeamID.String()), featureflags.ClusterContext(sbx.ClusterID))

	return limitMs >= 0 && now.Sub(*transition.OriginalEndTime).Milliseconds() >= int64(limitMs)
}

// diskRefusalRetryAfter is the retry window of a refused pause of a disk that
// first lost writes the given time ago. Counting from the age needs no stored attempt
// count, and a request's refusal between two sweeps does not double the window.
func diskRefusalRetryAfter(age time.Duration) time.Duration {
	return min(age+minDiskRefusalRetry, maxDiskRefusalRetry)
}

// clearRefusedPause removes the cached snapshot of a sandbox whose pause was
// refused for a deleted record or project: the cache may still hold that
// record, which would answer a later pause or fork as already paused. The
// entry is dropped first, and the pause waits for that drop for as long as the
// drop may take, also when it gets here late. The clear that follows waits for
// a cache writer that holds the entry's lock, and the pause waits for it only
// until refusalWriteBound after the transition began: once the marker has run
// out, a pause that joined is told that it succeeded. The clear runs on and
// removes what that writer still writes, and a drain waits for it.
func (o *Orchestrator) clearRefusedPause(ctx context.Context, transition sandbox.StateTransition) {
	ctx = context.WithoutCancel(ctx)
	sandboxID := transition.Sandbox.SandboxID
	dropped, cleared := make(chan struct{}), make(chan struct{})
	o.background.Go(func() {
		defer close(cleared)
		o.snapshotCache.Drop(ctx, sandboxID)
		close(dropped)
		o.invalidateSnapshot(ctx, sandboxID)
	})

	dropCtx, cancelDrop := context.WithDeadline(ctx, later(transition.BegunAt.Add(refusalWriteBound), time.Now().Add(snapshotDropWait)))
	defer cancelDrop()
	select {
	case <-dropped:
	case <-dropCtx.Done():
		return
	}

	clearCtx, cancelClear := context.WithDeadline(ctx, transition.BegunAt.Add(refusalWriteBound))
	defer cancelClear()
	select {
	case <-cleared:
	case <-clearCtx.Done():
	}
}

// restoreRefusedPause puts the record back to Running after the node refused
// the pause. Routing needs no repair: the node refuses before it stops the
// sandbox, or publishes its route again when it takes the sandbox back.
// For a record to keep (see keepsRecord) it retries a failed write, and never
// answers restoreOutcomeRestoreFailed, the outcome that removes the record.
func (o *Orchestrator) restoreRefusedPause(ctx context.Context, transition sandbox.StateTransition, refusal error, opts sandbox.RemoveOpts) restoreOutcome {
	return o.restoreNotPaused(ctx, ranUntil(transition, refusal, time.Now()), refusal, opts)
}

// ranUntil is transition with the run known to have lasted until at, when its node
// answered, if its record keeps that (see Sandbox.RanUntil).
func ranUntil(transition sandbox.StateTransition, refusal error, at time.Time) sandbox.StateTransition {
	if sbx := transition.Sandbox; sbx.DiskLossUnresolved() || !sbx.RanUntil.IsZero() || errors.Is(refusal, PauseRefusedDiskWritesLostError{}) {
		transition.Sandbox.RanUntil = later(sbx.RanUntil, at)
	}

	return transition
}

// restoreNotPaused is restoreRefusedPause for a pause that its node did not answer:
// refusal is what the pauses that joined it are told, and the run is not known to
// have lasted until now (see Sandbox.RanUntil).
func (o *Orchestrator) restoreNotPaused(ctx context.Context, transition sandbox.StateTransition, refusal error, opts sandbox.RemoveOpts) restoreOutcome {
	sbx := transition.Sandbox
	keepRecord := keepsRecord(sbx, refusal, opts.Action)
	boundedCtx, cancel := transitionContext(ctx, transition, refusalWriteBound)
	defer cancel()
	retryAfter := refusalRetryAfter
	switch {
	case sbx.DiskLossUnresolved() && !opts.Eviction:
		// Requests must not put off the sweep that ends the sandbox at the
		// limit, also one that came due while the node was asked.
		retryAfter = keepsSweepRetryAfter
	case sbx.DiskLossUnresolved(), errors.Is(refusal, PauseRefusedDiskWritesLostError{}):
		now := time.Now()
		transition.Sandbox.DiskRefusedSince = sbx.DiskRefusalStart(now)
		// Without an auto-pause the sweep kills, which inserts no build and
		// must not wait.
		if sbx.AutoPause {
			retryAfter = diskRefusalRetryAfter(now.Sub(transition.Sandbox.DiskRefusedSince))
		}
		transition.Sandbox.DiskRefusedUntil = now.Add(retryAfter)
	}
	restoreOpts := sandbox.RestoreOpts{
		RetryAfter: retryAfter,
		// The overstay budget measures a busy node, and these refusals do not
		// end when the node is less busy, so the sweep is held without
		// charging it.
		HoldOnly: keepsSandbox(refusal),
		// The guest agent's refusals keep their own episode, which the
		// evictor's bypass grace is measured against.
		EnvdRefusal: errors.Is(refusal, PauseRefusedEnvdUnresponsiveError{}),
	}
	var err error
	if keepRecord {
		// A write that lands late still says the truth, the sandbox runs, and the
		// store takes it only for the record as this transition left it.
		_, err = untilDone(boundedCtx, func(ctx context.Context) (struct{}, error) {
			return struct{}{}, o.restoreRunningWithRetries(ctx, transition, restoreOpts)
		})
	} else {
		_, err = o.sandboxStore.RestoreRunning(ctx, transition, restoreOpts)
	}
	if err != nil {
		if errors.Is(err, sandbox.ErrExecutionMismatch) || errors.Is(err, sandbox.ErrRestoreConflict) {
			logger.L().Warn(ctx, "Pause restore superseded", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))

			return restoreOutcomeSuperseded
		}

		if keepRecord {
			if _, ok := errors.AsType[*sandbox.InvalidStateTransitionError](err); ok || errors.Is(err, sandbox.ErrNotFound) {
				logger.L().Warn(ctx, "Pause restore superseded", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))

				return restoreOutcomeSuperseded
			}
			logger.L().Error(ctx, "Failed to restore a refused pause; the sandbox keeps running as the only copy of its state, and its record can be left pausing",
				zap.Error(err),
				logger.WithSandboxID(sbx.SandboxID),
				logger.WithTeamID(sbx.TeamID.String()),
				logger.WithNodeID(sbx.NodeID),
			)

			return restoreOutcomeUnsettled
		}

		logger.L().Error(ctx, "Failed to restore refused pause; falling back to removal",
			zap.Error(err),
			logger.WithSandboxID(sbx.SandboxID),
		)

		return restoreOutcomeRestoreFailed
	}

	// A resume can install a new incarnation right after the restore releases
	// its lock, so the ownership check reads the record back.
	current, err := untilDone(boundedCtx, func(ctx context.Context) (sandbox.Sandbox, error) {
		return o.sandboxStore.Get(ctx, sbx.TeamID, sbx.SandboxID)
	})
	if errors.Is(err, sandbox.ErrNotFound) || (err == nil && current.ExecutionID != sbx.ExecutionID) {
		return restoreOutcomeSuperseded
	}
	if err != nil {
		logger.L().Warn(ctx, "Failed to verify pause ownership after successful restore", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))
	}

	return restoreOutcomeRestored
}

// restoreRunningWithRetries is RestoreRunning repeated until the store gives an
// answer about the record or ctx leaves no time for another attempt. A failed
// attempt can have committed with its reply lost, so a record that has moved on
// after one was restored by it: the caller tells a successor apart by its
// execution.
func (o *Orchestrator) restoreRunningWithRetries(ctx context.Context, transition sandbox.StateTransition, opts sandbox.RestoreOpts) error {
	delay := restoreRetryDelay
	deadline, bounded := ctx.Deadline()
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, restoreAttemptTimeout)
		_, err := o.sandboxStore.RestoreRunning(attemptCtx, transition, opts)
		cancel()

		invalid, moved := errors.AsType[*sandbox.InvalidStateTransitionError](err)
		switch {
		case err == nil, moved && invalid.CurrentState == sandbox.StateRunning:
			return nil
		case errors.Is(err, sandbox.ErrRestoreConflict) && attempt > 1:
			return nil
		case moved, errors.Is(err, sandbox.ErrNotFound), errors.Is(err, sandbox.ErrExecutionMismatch), errors.Is(err, sandbox.ErrRestoreConflict):
			return err
		case attempt == restoreAttempts || bounded && time.Now().Add(delay).After(deadline):
			return fmt.Errorf("gave up after %d attempts: %w", attempt, err)
		}

		logger.L().Warn(ctx, "Failed to restore a refused pause, retrying", zap.Error(err), zap.Int("attempt", attempt), logger.WithSandboxID(transition.Sandbox.SandboxID))
		time.Sleep(delay)
		delay *= 2
	}
}

// removeSandboxFromNode returns the build of the snapshot a pause took, and whether
// the node ended the sandbox itself, so that it ran until now. It leaves the disk's
// final size in sbx when a resize had put the record's in doubt.
func (o *Orchestrator) removeSandboxFromNode(ctx context.Context, sbx *sandbox.Sandbox, opts sandbox.RemoveOpts) (snapshotBuildID uuid.UUID, ran bool, err error) {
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

		return uuid.Nil, false, fmt.Errorf("node '%s' not found", sbx.NodeID)
	}

	o.confirmDiskSize(ctx, node, sbx)

	sbxlogger.I(*sbx).Debug(ctx, "Removing sandbox",
		zap.Bool("auto_pause", sbx.AutoPause),
		zap.String("state_action", stateAction.Name),
	)

	switch stateAction {
	case sandbox.StateActionPause:
		buildID, err := o.pauseSandbox(ctx, node, sbx, opts)
		if err != nil {
			if dberrors.IsForeignKeyViolation(err) && ctx.Value(diskRestartKey{}) == nil {
				ran, killErr := o.deleteSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), sandbox.KillReasonBaseTemplateMissing)
				logger.L().Error(ctx, "Pause failed due to missing base template, killed sandbox as fallback",
					logger.WithSandboxID(sbx.SandboxID),
					zap.String("base_template_id", sbx.BaseTemplateID),
					zap.String("kill_reason", sandbox.KillReasonBaseTemplateMissing.String()),
					zap.NamedError("pause_error", err),
					zap.NamedError("kill_error", killErr),
				)

				return uuid.Nil, ran, fmt.Errorf("failed to pause sandbox '%s': base template no longer exists: %w", sbx.SandboxID, err)
			}

			// Nothing was saved and the record is about to leave the store,
			// so the VM goes now instead of waiting for the orphan reconciler.
			if errors.Is(err, ErrSandboxDeleted) {
				ran, killErr := o.deleteSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), sandbox.KillReasonSaveIntoDeleted)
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

				return uuid.Nil, ran, err
			}

			return uuid.Nil, false, fmt.Errorf("failed to auto pause sandbox '%s': %w", sbx.SandboxID, err)
		}

		return buildID, true, nil
	case sandbox.StateActionKill:
		ran, err := o.deleteSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), reason)

		return uuid.Nil, ran, err
	}

	return uuid.Nil, false, nil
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

func (o *Orchestrator) killSandboxOnNode(
	ctx context.Context,
	node *nodemanager.Node,
	sbx sandbox.NodeSandbox,
	reason sandbox.KillReason,
) error {
	_, err := o.deleteSandboxOnNode(ctx, node, sbx, reason)

	return err
}

// deleteSandboxOnNode is killSandboxOnNode that also reports whether the node
// had the sandbox.
func (o *Orchestrator) deleteSandboxOnNode(
	ctx context.Context,
	node *nodemanager.Node,
	sbx sandbox.NodeSandbox,
	reason sandbox.KillReason,
) (found bool, err error) {
	killReason := reason.String()
	req := &orchestrator.SandboxDeleteRequest{
		SandboxId:  sbx.SandboxID,
		KillReason: &killReason,
	}

	client, ctx := node.GetSandboxClient(ctx, sbx.TeamID.String())
	_, err = client.Sandbox.Delete(ctx, req)
	st, ok := status.FromError(err)
	switch {
	case ok && st.Code() == codes.NotFound:
		logger.L().Info(ctx, "Sandbox not found during kill",
			logger.WithSandboxID(sbx.SandboxID),
			logger.WithNodeID(node.ID),
			zap.String("kill_reason", killReason),
		)

		return false, nil
	case ok && st.Code() == codes.ResourceExhausted && isCheckpointInProgress(err):
		// The node refuses to kill a sandbox it is migrating with the answer
		// a pause gets: a checkpoint is in flight and the sandbox runs on.
		return false, PauseRefusedCheckpointInProgressError{}
	case err != nil:
		return false, fmt.Errorf("failed to delete sandbox: %w", err)
	}

	node.OptimisticRemove(ctx, nodeSandboxResources(sbx))

	return true, nil
}

func nodeSandboxResources(sbx sandbox.NodeSandbox) nodemanager.SandboxResources {
	return nodemanager.SandboxResources{
		CPUs:      sbx.VCpu,
		MiBMemory: sbx.RamMB,
		HugePages: sbx.HugePages,
	}
}
