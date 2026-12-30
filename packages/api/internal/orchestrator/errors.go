package orchestrator

import (
	"errors"
	"fmt"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
)

var (
	ErrSandboxNotFound        = errors.New("sandbox not found")
	ErrAccessForbidden        = errors.New("access forbidden")
	ErrSandboxOperationFailed = errors.New("sandbox operation failed")
	// ErrExecutionChanged: a pause pinned with RemoveOpts.ExpectExecutionID
	// found a different execution stored; nothing was changed.
	ErrExecutionChanged = errors.New("sandbox execution changed")
	// ErrPauseJoined: the pause of a disk restart found the sandbox paused by
	// another request.
	ErrPauseJoined = errors.New("sandbox was paused by another request")
	// ErrDiskAlreadyGrown: the disk of the run to restart grew since. The run
	// goes on.
	ErrDiskAlreadyGrown = errors.New("sandbox disk has already grown")
	// ErrSandboxLifecycleHeld: an operation outside the API's ordinary
	// lifecycle holds the sandbox. Nothing was changed.
	ErrSandboxLifecycleHeld = errors.New("sandbox lifecycle is held by another operation")
	// ErrSandboxDeleted: a pause, snapshot or fork found the sandbox's record
	// or its project deleted. Nothing was saved and the sandbox was ended. It
	// is sandbox.ErrNotFound too, which the evictor reads as a sandbox that is
	// gone and not as a failed pause.
	ErrSandboxDeleted = fmt.Errorf("the sandbox or its project was deleted: %w", sandbox.ErrNotFound)
	// ErrSnapshotNameUnsupported: a snapshot was asked for under a name on a
	// cluster listed in cfg.Config.SandboxDataDeletionClusters. Nothing was
	// saved and the sandbox still runs.
	ErrSnapshotNameUnsupported = errors.New("snapshot names are not supported on the sandbox's cluster")
)
