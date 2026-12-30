package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/factories"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	storetypes "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// DiskRestart is a restart that grows a disk. It may end one run and resume the
// snapshot its own pause took of it, nothing else.
type DiskRestart struct {
	// ExecutionID is the run whose node asked for the restart.
	ExecutionID string
	SizeMB      int64
	// Until bounds the restart, all it waits for included.
	Until time.Time

	// Begun is set once the run began to pause.
	Begun bool
	// Timeout is what the run had left then.
	Timeout time.Duration
	// BuildID is the snapshot the pause took, set when it succeeded.
	BuildID uuid.UUID
	// GrownMB is the disk's size with ErrDiskAlreadyGrown.
	GrownMB int64
}

const (
	// DiskRestartCompletionTimeout is what each step of a restart gets that runs on
	// after its own time is over: the end of a start, the release of a lock.
	DiskRestartCompletionTimeout = 2 * time.Second

	// DiskRestartStartEnd is the longest a start of a restart takes to end after its
	// time is over. It ends the write of its record and releases the record's lock,
	// removes the sandbox from its node, and ends the reservation.
	DiskRestartStartEnd = StartedSandboxRemoveTimeout + 3*DiskRestartCompletionTimeout

	// DiskRestartStartReserve is kept after the pause for a plain resume.
	DiskRestartStartReserve = 20*time.Second + DiskRestartStartEnd

	// diskRestartRecordReserve is kept after the writes that end the run on record,
	// for the release of what they hold.
	diskRestartRecordReserve = 10 * time.Second

	// diskRestartRecordTimeout is the least the removal of the record and the end of
	// its transition each get. A record left behind keeps every request from starting
	// the sandbox.
	diskRestartRecordTimeout = 2 * time.Second

	// diskRestartRestoreTimeout bounds putting the record back to running, the check
	// that it worked included.
	diskRestartRestoreTimeout = 10 * time.Second

	// diskRestartMinPauseTime is the least the node gets for a pause. One that is cut
	// off loses the sandbox.
	diskRestartMinPauseTime = 10 * time.Second

	// diskRestartPauseAnswerReserve is kept of the pause's time for the node's answer.
	diskRestartPauseAnswerReserve = 5 * time.Second

	// diskRestartKeepRetryInterval is the wait before the record is looked at again.
	diskRestartKeepRetryInterval = 250 * time.Millisecond

	diskRestartListTimeout = 8 * time.Second

	snapshotHoldRetryInterval = 100 * time.Millisecond

	// startsAgainTimeout is far less than a mark is kept, or the marks it compares
	// could both have expired.
	startsAgainTimeout = 10 * time.Second
)

// ErrDiskRestartTooLate is a restart with too little time left to pause the
// sandbox, which runs on.
var ErrDiskRestartTooLate = errors.New("too little time left to pause the sandbox")

// ErrDiskRestartNotPaused is a restart whose pause failed and left the sandbox running.
var ErrDiskRestartNotPaused = errors.New("the sandbox was not paused")

// ErrDiskRestartUnconfirmed is a restart that was given up without knowing whether the
// sandbox runs, or without its record saying so. Nothing was removed.
var ErrDiskRestartUnconfirmed = errors.New("the state of the sandbox could not be confirmed")

var (
	errPauseNotSent = errors.New("the node was not asked to pause")
	// errCaptured is a pause whose node took the snapshot and whose result was lost.
	errCaptured = errors.New("the captured snapshot was not stored")
)

func (r *DiskRestart) pauseDeadline(latest time.Time) time.Time {
	if until := r.Until.Add(-DiskRestartStartReserve); until.Before(latest) {
		return until
	}

	return latest
}

// restoreContext is ctx for the first try to put the record back to running before the
// pause. It leaves at least half of the time for what follows.
func (r *DiskRestart) restoreContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, min(diskRestartRestoreTimeout, time.Until(r.Until)/2))
}

// keepContext is ctx for keeping a run whose restart is given up: nothing else follows
// but the end of its transition.
func (r *DiskRestart) keepContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline := r.Until.Add(-diskRestartRecordReserve - DiskRestartCompletionTimeout)
	if least := time.Now().Add(DiskRestartCompletionTimeout); deadline.Before(least) {
		deadline = least
	}

	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

// recordContext is ctx for a write that ends the run on record. It ends by Until,
// unless that is already over. Without a restart it is ctx.
func (r *DiskRestart) recordContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if r == nil {
		return ctx, func() {}
	}
	deadline := r.Until.Add(-diskRestartRecordReserve)
	now := time.Now()
	if least := now.Add(diskRestartRecordTimeout); deadline.Before(least) {
		deadline = least
		if now.Before(r.Until) && r.Until.Before(least) {
			deadline = r.Until
		}
	}

	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

type diskRestartKey struct{}

// invalidateSnapshot makes the cache forget the sandbox's previous snapshot. A
// restart did that before its pause and keeps the entry empty (PauseForDiskRestart).
func (o *Orchestrator) invalidateSnapshot(ctx context.Context, sandboxID string) {
	if ctx.Value(diskRestartKey{}) != nil {
		return
	}
	o.snapshotCache.Invalidate(ctx, sandboxID)
}

// BeginDiskRestart keeps other pauses from taking the sandbox for paused while the
// restart has it off the record, until end is called. It waits until ctx ends for
// another restart of the sandbox. If this process dies, the mark expires.
func (o *Orchestrator) BeginDiskRestart(ctx context.Context, teamID uuid.UUID, sandboxID string, until time.Time) (end func(context.Context), err error) {
	restartID := uuid.New()
	end = func(ctx context.Context) {
		if err := o.snapshotCache.EndRestart(ctx, teamID, sandboxID, restartID); err != nil {
			logger.L().Warn(ctx, "Restart mark of a sandbox not removed, it expires", zap.Error(err), logger.WithSandboxID(sandboxID))
		}
	}
	for {
		// The end of the last start may come after until.
		err := o.snapshotCache.BeginRestart(ctx, teamID, sandboxID, restartID, time.Until(until)+DiskRestartCompletionTimeout)
		if err == nil {
			return end, nil
		}
		select {
		case <-ctx.Done():
			// The mark can be this restart's, set by a call whose answer was lost.
			end(ctx)

			return nil, err
		case <-time.After(snapshotHoldRetryInterval):
		}
	}
}

// answerNotOnRecord answers a pause of a sandbox that is not on record: it is paused or
// gone, unless a restart has it off the record for a moment. The record of endedRun, a
// run that ended with its snapshot, can have stayed and does not count.
func (o *Orchestrator) answerNotOnRecord(ctx context.Context, teamID uuid.UUID, sandboxID, endedRun string) error {
	again, err := o.startsAgain(ctx, teamID, sandboxID, endedRun)
	switch {
	case err != nil:
		return fmt.Errorf("%w: %w", ErrRestartUnknown, err)
	case again:
		return SandboxRestartingError{}
	default:
		return ErrSandboxNotFound
	}
}

// startsAgain reports whether a sandbox that was not on record is being restarted or
// is back. It is false only if the record was missing at a moment without a restart:
// a restart changes its mark before it removes the record, and again once the new run
// is on record, so two equal marks that are not under way have none between them,
// however many came before. A record of the run endedRun counts as missing.
func (o *Orchestrator) startsAgain(ctx context.Context, teamID uuid.UUID, sandboxID, endedRun string) (bool, error) {
	ctx, cancel := context.WithTimeout(factories.WithRedisDeadline(ctx), startsAgainTimeout)
	defer cancel()

	before, err := o.snapshotCache.LastRestart(ctx, teamID, sandboxID)
	if err != nil || before.UnderWay() {
		return before.UnderWay(), err
	}
	current, err := o.sandboxStore.Get(ctx, teamID, sandboxID)
	left := err == nil && endedRun != "" && current.ExecutionID == endedRun
	if !left && !errors.Is(err, sandbox.ErrNotFound) {
		return err == nil, err
	}
	after, err := o.snapshotCache.LastRestart(ctx, teamID, sandboxID)

	return after != before, err
}

// holdSnapshot empties the sandbox's cached snapshot and keeps every writer out
// until its release, or until the end of the restart. It tries until ctx ends.
func (o *Orchestrator) holdSnapshot(ctx context.Context, sandboxID string, until time.Time) (*snapshotcache.Held, error) {
	for {
		held, err := o.snapshotCache.Hold(ctx, sandboxID, time.Until(until))
		if err == nil {
			if err = held.Drop(ctx); err == nil {
				return held, nil
			}
			held.Release(ctx)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("empty the cached snapshot: %w", err)
		case <-time.After(snapshotHoldRetryInterval):
		}
	}
}

// PauseForDiskRestart is RemoveSandbox for the pause of a restart. The waits for
// the run's other transitions and for its cached snapshot end with ctx; the pause
// itself does not.
//
// The cached snapshot is emptied and held before the pause begins and until the
// record is gone, or a resume by another request could start from the older one. A
// cache that fails therefore stops the restart while the sandbox still runs,
// untouched. Another pause needs the cache to end, so one under way is waited for
// first. One that begins in between waits for the release, which follows the end of
// ctx. If the release fails or this process dies, that pause waits as for any writer
// that keeps the entry's lock.
func (o *Orchestrator) PauseForDiskRestart(ctx context.Context, teamID uuid.UUID, sandboxID string, opts sandbox.RemoveOpts, restart *DiskRestart) error {
	opts.ExpectExecutionID = restart.ExecutionID
	if err := o.sandboxStore.WaitForStateChange(ctx, teamID, sandboxID); err != nil && ctx.Err() != nil {
		return fmt.Errorf("wait for another operation on the sandbox: %w", err)
	}
	held, err := o.holdSnapshot(ctx, sandboxID, restart.Until)
	if err != nil {
		return err
	}
	defer held.Release(ctx)
	if time.Until(restart.Until) < DiskRestartStartReserve+diskRestartMinPauseTime {
		return ErrDiskRestartTooLate
	}

	return o.removeSandbox(context.WithValue(ctx, diskRestartKey{}, true), teamID, sandboxID, opts, restart)
}

// beginDiskRestart takes what the restart needs once the record entered the pause.
// When the disk grew since the node refused, it puts the record back to running and
// returns the caller's answer and how the transition ended. When that fails, the
// restart goes on only with a record seen to be still in the pause, which transition
// then holds: a capture of any other would undo what was changed on it since.
func (o *Orchestrator) beginDiskRestart(ctx context.Context, transition *sandbox.StateTransition, restart *DiskRestart) (answer, ended error) {
	if DiskGrownTo(transition.Sandbox, restart.SizeMB) {
		restart.GrownMB = transition.Sandbox.TotalDiskSizeMB
		refusal := PauseRefusedCheckpointInProgressError{}
		restoreCtx, cancel := restart.restoreContext(ctx)
		defer cancel()
		outcome, pausing := o.restoreOrRead(restoreCtx, transition, refusal, time.Time{})
		if outcome == restoreOutcomeRestoreFailed && !pausing {
			outcome = o.putBack(ctx, *transition, refusal, time.Time{}, restart)
			if outcome == restoreOutcomeRestoreFailed {
				return ErrDiskRestartUnconfirmed, ErrDiskRestartUnconfirmed
			}
		}
		switch outcome {
		case restoreOutcomeRestored:
			return ErrDiskAlreadyGrown, &sandbox.RestoredTransitionError{Refusal: refusal}
		case restoreOutcomeSuperseded:
			return ErrExecutionChanged, sandbox.ErrTransitionRestored
		case restoreOutcomeRestoreFailed:
			// The restart goes on: its resume brings the sandbox back.
		}
	}

	endTime := transition.Sandbox.EndTime
	if transition.OriginalEndTime != nil {
		endTime = *transition.OriginalEndTime
	}
	restart.Begun, restart.Timeout = true, max(time.Until(endTime), time.Second)

	return nil, nil
}

// restoreOrRead puts the record back to running, or looks at it when that fails
// (readRestored). answeredAt is when the node said that the run goes on, zero if it
// did not. A repeated try has to pass the same time: the store says nothing of the run.
func (o *Orchestrator) restoreOrRead(ctx context.Context, transition *sandbox.StateTransition, refusal error, answeredAt time.Time) (outcome restoreOutcome, pausing bool) {
	restored := *transition
	if !answeredAt.IsZero() {
		restored = ranUntil(restored, refusal, answeredAt)
	}
	if o.restoreNotPaused(ctx, restored, refusal, sandbox.RemoveOpts{Action: sandbox.StateActionPause}) == restoreOutcomeRestored {
		return restoreOutcomeRestored, false
	}

	return o.readRestored(ctx, transition)
}

// readRestored looks at the record after a failed restoration, whose write can have
// succeeded all the same, until ctx ends. With pausing the record is still the
// transition's, and transition has it as it is now. The failed restoration can still
// be on its way, so the record gets a new name for the transition, which that
// restoration does not have, whenever it runs.
func (o *Orchestrator) readRestored(ctx context.Context, transition *sandbox.StateTransition) (outcome restoreOutcome, pausing bool) {
	sbx := transition.Sandbox
	for {
		outcome = restoreOutcomeRestoreFailed
		var named string
		current, err := o.sandboxStore.Update(ctx, sbx.TeamID, sbx.SandboxID, func(current sandbox.Sandbox) (sandbox.Sandbox, error) {
			switch {
			case current.ExecutionID != sbx.ExecutionID:
				outcome = restoreOutcomeSuperseded
			case current.State == sandbox.StateRunning:
				outcome = restoreOutcomeRestored
			case current.State == sbx.State && !strings.HasPrefix(current.TransitionID, transition.ID) && current.TransitionID != "":
				// It was put back, and another request pauses the run now.
				outcome = restoreOutcomeSuperseded
			case current.State == sbx.State:
				named = transition.ID + "/" + uuid.NewString()
				current.TransitionID = named

				return current, nil
			}

			return current, errRecordOnlyRead
		})
		if err == nil && current.TransitionID == named {
			transition.Sandbox = current

			return outcome, true
		}
		if err == nil {
			logger.L().Warn(ctx, "The sandbox store does not keep the name of a transition", logger.WithSandboxID(sbx.SandboxID))

			return outcome, false
		}
		if errors.Is(err, sandbox.ErrNotFound) {
			return restoreOutcomeSuperseded, false
		}
		if outcome != restoreOutcomeRestoreFailed || !waitToRetry(ctx) {
			return outcome, false
		}
	}
}

var errRecordOnlyRead = errors.New("the record was only read")

func waitToRetry(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(diskRestartKeepRetryInterval):
		return true
	}
}

// putBack puts the record of a run that was not paused back to running. It tries for
// as long as the restart has time: a record left in the pause is removed later, and the
// sandbox with it.
func (o *Orchestrator) putBack(ctx context.Context, transition sandbox.StateTransition, refusal error, answeredAt time.Time, restart *DiskRestart) restoreOutcome {
	ctx, cancel := restart.keepContext(ctx)
	defer cancel()
	for {
		tryCtx, cancelTry := context.WithTimeout(ctx, diskRestartRestoreTimeout)
		outcome, _ := o.restoreOrRead(tryCtx, &transition, refusal, answeredAt)
		cancelTry()
		if outcome != restoreOutcomeRestoreFailed || !waitToRetry(ctx) {
			return outcome
		}
	}
}

// keepAfterFailedPause keeps the run of a restart whose pause failed with pauseErr. It
// reports false when the run is known to have ended: its node captured it, or says that
// it ended, or the sandbox was deleted and the failed pause ended it. Then its record
// goes, as after any failed pause.
//
// The caller asked for a larger disk, not for the sandbox to end, so a run is kept
// whenever that is not known. If it did end, its record stays until its timeout or the
// next request that pauses or kills it.
func (o *Orchestrator) keepAfterFailedPause(ctx context.Context, transition sandbox.StateTransition, learned sandbox.Sandbox, pauseErr error, restart *DiskRestart) (kept bool, answer, ended error) {
	if errors.Is(pauseErr, errCaptured) || errors.Is(pauseErr, ErrSandboxDeleted) {
		return false, nil, nil
	}
	refusal := pauseRefusalOf(pauseErr)
	answer = refusal
	answeredAt := time.Now()
	if refusal == nil {
		answeredAt = time.Time{}
		refusal, answer = PauseRefusedCheckpointInProgressError{}, ErrDiskRestartNotPaused
		if !errors.Is(pauseErr, errPauseNotSent) {
			switch o.runAfterFailedPause(ctx, learned, pauseErr, restart) {
			case runEnded:
				return false, nil, nil
			case runUnknown:
				answer = ErrDiskRestartUnconfirmed
			case runGoesOn:
				answeredAt = time.Now()
			}
		}
		answer = fmt.Errorf("%w: %w", answer, pauseErr)
	}

	outcome := o.putBack(ctx, transition, refusal, answeredAt, restart)
	o.recordRefusalRestore(ctx, learned.TeamID.String(), outcome, false)
	logger.L().Info(ctx, "Pause of a disk restart did not happen", zap.Error(pauseErr), logger.WithSandboxID(learned.SandboxID), zap.Bool("restored", outcome == restoreOutcomeRestored))
	switch outcome {
	case restoreOutcomeRestored:
		return true, answer, &sandbox.RestoredTransitionError{Refusal: refusal}
	case restoreOutcomeSuperseded:
		return true, fmt.Errorf("%w: %w", ErrSandboxNotFound, sandbox.ErrExecutionMismatch), sandbox.ErrTransitionRestored
	default:
		return true, fmt.Errorf("%w: %w", ErrDiskRestartUnconfirmed, pauseErr), ErrDiskRestartUnconfirmed
	}
}

type runState int

const (
	runUnknown runState = iota
	runGoesOn
	runEnded
)

// runAfterFailedPause says what is known of a run whose pause failed with pauseErr. Only
// the node's word ends it. A run that is missing from the node's list has perhaps not
// ended: during a reboot in place the node does not list it, and it comes back. A run
// whose pause got no answer is unknown even while the node lists it, as the node can
// still begin to capture it.
func (o *Orchestrator) runAfterFailedPause(ctx context.Context, sbx sandbox.Sandbox, pauseErr error, restart *DiskRestart) runState {
	st, fromNode := status.FromError(pauseErr)
	if fromNode && pauseRefusedFor(st, sandboxtypes.PauseEndedReason) {
		return runEnded
	}
	ctx, cancel := restart.keepContext(ctx)
	defer cancel()
	ctx, cancelList := context.WithTimeout(ctx, diskRestartListTimeout)
	defer cancelList()

	var listed []sandbox.NodeSandbox
	err := fmt.Errorf("node '%s' not found", sbx.NodeID)
	if node := o.getOrConnectNode(ctx, sbx.ClusterID, sbx.NodeID); node != nil {
		listed, err = node.GetOrphanCandidates(ctx)
	}
	if err != nil {
		logger.L().Warn(ctx, "Node could not say whether a sandbox runs after a failed pause", zap.Error(err), logger.WithSandboxID(sbx.SandboxID))

		return runUnknown
	}
	i := slices.IndexFunc(listed, func(s sandbox.NodeSandbox) bool {
		return s.SandboxID == sbx.SandboxID && s.ExecutionID == sbx.ExecutionID
	})
	switch {
	case i < 0:
		return runUnknown
	case listed[i].EndedOnNode():
		return runEnded
	case answeredByNode(st.Code()):
		return runGoesOn
	default:
		return runUnknown
	}
}

// confirmPauseEndWithin is how long the node may take to see that a failed pause ended the
// sandbox. Only a restart needs to know that. Any other pause answers a request, or holds
// an eviction's place, that must not wait for it.
func confirmPauseEndWithin(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Value(diskRestartKey{}) == nil {
		return 0
	}

	return max(0, time.Until(deadline)-diskRestartPauseAnswerReserve)
}

// checkRestartPauseTime refuses the pause of a restart when its node would get too little
// time for it. PauseForDiskRestart checks the same before anything is written, but the
// steps in between can take as long as they like.
func checkRestartPauseTime(ctx context.Context) error {
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Value(diskRestartKey{}) == nil || time.Until(deadline) >= diskRestartMinPauseTime {
		return nil
	}

	return ErrDiskRestartTooLate
}

// answeredByNode reports whether a call that failed with code has ended on the node. The
// connection's own failures have the other codes.
func answeredByNode(code codes.Code) bool {
	switch code {
	case codes.Unknown, codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.Internal:
		return false
	default:
		return true
	}
}

// NoStartPending returns nil once it has seen that no request is starting the
// sandbox. With an error, one may be.
func (o *Orchestrator) NoStartPending(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	return o.sandboxStore.NoStartPending(ctx, teamID, sandboxID)
}

// WithDiskRestartCompletion limits what the pause and the starts of a restart do
// after their own time is over (DiskRestartCompletionTimeout). Their deadlines also
// end a Redis command that gets no answer.
func WithDiskRestartCompletion(ctx context.Context) context.Context {
	return storetypes.WithCompletionTimeout(factories.WithRedisDeadline(ctx), DiskRestartCompletionTimeout)
}

// FromBuild limits a start to the snapshot with that build, for a caller that
// paused the sandbox itself. A later snapshot, or a start already in flight,
// belongs to another request.
func FromBuild(buildID uuid.UUID) CreateOption {
	return func(o *createOptions) { o.onlyBuildID = buildID }
}

func checkOnlyBuild(sandboxID string, opts createOptions, buildID uuid.UUID) *api.APIError {
	if opts.onlyBuildID == uuid.Nil || opts.onlyBuildID == buildID {
		return nil
	}

	return &api.APIError{
		Code:      http.StatusConflict,
		ErrorCode: ErrCodeSandboxNotRunning,
		ClientMsg: fmt.Sprintf("Sandbox '%s' was resumed and paused again by another request; resume it to resize its disk", sandboxID),
		Err:       fmt.Errorf("snapshot build of sandbox %q is %s, not %s", sandboxID, buildID, opts.onlyBuildID),
		Retryable: apierrors.NoRetry,
	}
}
