package utils

import (
	"fmt"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
)

func SandboxNotFoundMsg(sandboxID string) string {
	return fmt.Sprintf("Sandbox %q doesn't exist or you don't have access to it", sandboxID)
}

// SandboxDeletedMsg answers a pause, snapshot or fork that was refused.
func SandboxDeletedMsg(sandboxID string) string {
	return fmt.Sprintf("Sandbox %q or its project was deleted, so the sandbox was ended and nothing was saved", sandboxID)
}

func SandboxLifecycleHeldMsg(sandboxID string) string {
	return fmt.Sprintf("Sandbox %q is busy with another operation, please retry later", sandboxID)
}

// SandboxStillPausingMsg answers a request that waited for the pause to end. The
// evictor takes a record that a pause left behind after sandbox.StaleCutoff.
func SandboxStillPausingMsg(sandboxID string) string {
	return fmt.Sprintf("Sandbox %q is still being paused, please retry in a few seconds; if its pause was interrupted, this can take %d minutes or more", sandboxID, int(sandbox.StaleCutoff.Minutes()))
}

func SandboxChangingStateMsg(sandboxID string, state sandbox.State) string {
	switch state {
	case sandbox.StateKilling:
		return fmt.Sprintf("Sandbox %q is being killed", sandboxID)
	case sandbox.StatePausing:
		return fmt.Sprintf("Sandbox %q is being paused", sandboxID)
	case sandbox.StateSnapshotting:
		return fmt.Sprintf("Sandbox %q is being snapshotted", sandboxID)
	default:
		return fmt.Sprintf("Sandbox %q is in %s state", sandboxID, state)
	}
}
