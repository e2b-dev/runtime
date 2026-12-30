package sandboxtypes

import (
	"errors"
	"fmt"

	"github.com/google/uuid"
)

type LimitExceededError struct {
	TeamID uuid.UUID
}

func (e *LimitExceededError) Error() string {
	return fmt.Sprintf("team %s has exceeded the limit", e.TeamID.String())
}

func (e *LimitExceededError) Is(target error) bool {
	t, ok := target.(*LimitExceededError)

	return ok && t.TeamID == e.TeamID
}

var ErrNotFound = errors.New("sandbox not found")

type StartResultMissingError struct {
	SandboxID string
}

func (e *StartResultMissingError) Error() string {
	return fmt.Sprintf("sandbox %s is no longer pending and has no result", e.SandboxID)
}

type InvalidStateTransitionError struct {
	CurrentState State
	TargetState  State
}

func (e *InvalidStateTransitionError) Error() string {
	return fmt.Sprintf("invalid state transition from %s to %s", e.CurrentState, e.TargetState)
}

type NotRunningError struct {
	SandboxID string
	State     State
}

func (e *NotRunningError) Error() string {
	return fmt.Sprintf("sandbox %s is not running (state: %s)", e.SandboxID, e.State)
}

var ErrAlreadyExists = errors.New("sandbox already exists")

// ErrReservationLeaderLeft is the result a joined waiter sees when the leader
// request that held the reservation gave up only because its own context was
// cancelled (a client disconnect or deadline), not because the start genuinely
// failed. It says nothing about whether the sandbox can start, so a waiter
// whose own context is still alive should re-contend for the reservation
// rather than adopt it as a terminal failure.
var ErrReservationLeaderLeft = errors.New("sandbox start reservation leader left before completing")

var ErrEvictionInProgress = errors.New("sandbox eviction already in progress")

var ErrEvictionNotNeeded = errors.New("sandbox eviction not needed")

// ErrTransitionRestored is the result waiters on a pause transition see when
// the node refused the pause retryably and the sandbox went back to Running:
// the state changed, but not to the one they waited for.
var ErrTransitionRestored = errors.New("pause refused and sandbox restored to running")

// ErrSkipRestore completes a transition without automatically restoring Running.
// The caller owns the restore attempt and reports any failure separately.
// Waiters are released to retry their operation, even if the record is still
// Snapshotting. Completion does not assert that the sandbox is Running.
var ErrSkipRestore = errors.New("complete transition without restoring the sandbox")

// ErrDraining is this replica's refusal to start work that would outlive its
// shutdown; the sandbox keeps running and another replica can take it.
var ErrDraining = errors.New("api is draining")

// PauseQueueExhaustedError is a node's retryable refusal to snapshot right
// now; the sandbox keeps running and the same request can be retried.
type PauseQueueExhaustedError struct{}

func (PauseQueueExhaustedError) Error() string {
	return "The pause queue is exhausted"
}

// PauseRefusedCheckpointInProgressError is a node's retryable refusal to
// snapshot while another checkpoint of the same sandbox is in flight; the
// sandbox keeps running and the request succeeds once that checkpoint ends.
// It matches PauseQueueExhaustedError for every caller that does not tell
// the two apart, so a refusal flows through the same restore and retry paths.
// A node refuses a kill of a sandbox it is migrating with the same answer.
type PauseRefusedCheckpointInProgressError struct{}

func (PauseRefusedCheckpointInProgressError) Error() string {
	return "A checkpoint of the sandbox is in progress"
}

func (PauseRefusedCheckpointInProgressError) Is(target error) bool {
	_, ok := target.(PauseQueueExhaustedError)

	return ok
}

// TransitionFailedError is the failure a transition's starter finished it
// with, as its waiters read it back from the store.
type TransitionFailedError struct {
	Message string
}

func (e *TransitionFailedError) Error() string {
	return "transition failed: " + e.Message
}

// RestoredTransitionError is what the starter of a refused pause finishes
// its transition with and what the pause's waiters receive: it is
// ErrTransitionRestored to every existing check and carries the refusal, so
// a pause that joined the refused one answers as the starter did instead of
// reading a busy node. Between replicas the refusal travels as its class
// token beside the result; a replica that predates the token reads the
// restore alone.
type RestoredTransitionError struct {
	Refusal error
}

func (e *RestoredTransitionError) Error() string {
	if e.Refusal == nil {
		return ErrTransitionRestored.Error()
	}

	return ErrTransitionRestored.Error() + ": " + e.Refusal.Error()
}

func (e *RestoredTransitionError) Unwrap() []error {
	if e.Refusal == nil {
		return []error{ErrTransitionRestored}
	}

	return []error{ErrTransitionRestored, e.Refusal}
}

// refusalClasses are the refusals a restored pause's waiters are told
// about, by the token that names each between API replicas.
var refusalClasses = []struct {
	token   string
	refusal error
}{
	{"checkpoint_in_progress", PauseRefusedCheckpointInProgressError{}},
	// Before envd_unresponsive, which it also matches.
	{"guest_powered_off", PauseRefusedGuestPoweredOffError{}},
	{"envd_unresponsive", PauseRefusedEnvdUnresponsiveError{}},
	{"unsupported", PauseUnsupportedError{}},
	{"disk_writes_lost", PauseRefusedDiskWritesLostError{}},
}

// RefusalClass is the token naming a refusal for a restored pause's waiters;
// empty for the busy-node refusal, which needs none.
func RefusalClass(refusal error) string {
	for _, class := range refusalClasses {
		if errors.Is(refusal, class.refusal) {
			return class.token
		}
	}

	if unknown, ok := errors.AsType[unknownRefusalError](refusal); ok {
		return unknown.class
	}

	return ""
}

// unknownRefusalError is a refusal named by a token this build does not know.
// It is a busy node to every caller, and keeps the token so that a service
// between two newer replicas hands it on.
type unknownRefusalError struct {
	class string
}

func (unknownRefusalError) Error() string {
	return PauseQueueExhaustedError{}.Error()
}

func (unknownRefusalError) Is(target error) bool {
	_, ok := target.(PauseQueueExhaustedError)

	return ok
}

// RefusalFromClass is the refusal a token names. An empty token is the
// busy-node refusal, and one this build does not know matches it.
func RefusalFromClass(token string) error {
	for _, class := range refusalClasses {
		if class.token == token {
			return class.refusal
		}
	}
	if token != "" {
		return unknownRefusalError{class: token}
	}

	return PauseQueueExhaustedError{}
}

// PauseRefusedEnvdUnresponsiveError is a node's retryable refusal of a memory
// pause because the sandbox's guest agent did not answer its health probe; a
// snapshot taken now would never resume. The sandbox keeps running and its VM
// is untouched. It matches PauseQueueExhaustedError for every caller that does
// not tell the two apart, so the refusal flows through the same restore and
// retry paths.
type PauseRefusedEnvdUnresponsiveError struct{}

func (PauseRefusedEnvdUnresponsiveError) Error() string {
	return "The sandbox guest agent is not responding"
}

func (PauseRefusedEnvdUnresponsiveError) Is(target error) bool {
	_, ok := target.(PauseQueueExhaustedError)

	return ok
}

// PauseRefusedGuestPoweredOffError is PauseRefusedEnvdUnresponsiveError for a
// guest that powered off while the probe waited. It matches that error, so
// every caller that does not tell the two apart treats it the same. The node
// keeps the disk and captures it on the next pause without a probe.
type PauseRefusedGuestPoweredOffError struct{}

func (PauseRefusedGuestPoweredOffError) Error() string {
	return "The sandbox guest powered off"
}

func (PauseRefusedGuestPoweredOffError) Is(target error) bool {
	switch target.(type) {
	case PauseRefusedEnvdUnresponsiveError, PauseQueueExhaustedError:
		return true
	default:
		return false
	}
}

// PauseUnsupportedError is a node's refusal of a pause the sandbox's guest
// cannot take (a filesystem-only pause of a guest without a filesystem quiesce): the sandbox keeps
// running, and the same request will never succeed, so the record is
// restored and the caller told to pause differently.
type PauseUnsupportedError struct{}

func (PauseUnsupportedError) Error() string {
	return "The node refused the pause as unsupported for this sandbox"
}

// PauseRefusedDiskWritesLostError is a node's refusal to capture a sandbox
// whose disk could not store every write, as when the node's storage is full.
// The sandbox keeps running and its node holds the only copy of its state. It
// does not match PauseQueueExhaustedError: another capture of the same disk,
// filesystem-only or not, is refused until the guest writes the data again.
type PauseRefusedDiskWritesLostError struct{}

func (PauseRefusedDiskWritesLostError) Error() string {
	return "The sandbox disk could not store every write"
}

// ErrExecutionMismatch reports that the stored sandbox is a different
// incarnation than the caller intended to act on — the one it saw was already
// removed and the ID reused by a resume or recreate. Raised by StartRemoving
// when the caller opted in via RemoveOpts.ExpectExecutionID, and always by
// RestoreRunning.
var ErrExecutionMismatch = errors.New("sandbox execution no longer matches")

// ErrLifecycleHeld refuses an ordinary transition, update or replacement of a
// held record; see Sandbox.LifecycleHold.
var ErrLifecycleHeld = errors.New("the sandbox's lifecycle is held by another operation")

// ErrHoldConflict refuses a hold of a record that is another execution, not
// running, in a transition or held by another operation.
var ErrHoldConflict = errors.New("the sandbox record cannot be held by this operation")

// ErrLockLost refuses a write under the record's lock because the lock no
// longer holds this caller's token: it expired, and another caller may have
// written. Nothing was written, so a retry can succeed.
var ErrLockLost = errors.New("the record's lock was lost before the update was written")

// ErrInvalidUpdateToken refuses an UpdateToken that no BeginUpdate of this
// backend returned; nothing is written or released.
var ErrInvalidUpdateToken = errors.New("invalid update token")

// ErrNotHeld means the record is not held by the operation.
var ErrNotHeld = errors.New("the sandbox record is not held by this operation")

// ErrSandboxKilled reports that a delete claimed the sandbox ID first.
var ErrSandboxKilled = errors.New("sandbox was concurrently killed")

// ErrRestoreConflict reports that the record was rewritten between the
// restore's read and its compare-and-set; nothing was written.
var ErrRestoreConflict = errors.New("sandbox changed during restoration")
