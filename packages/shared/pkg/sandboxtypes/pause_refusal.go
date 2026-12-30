package sandboxtypes

// PauseRefusalDomain is the ErrorInfo domain of a pause the orchestrator
// refused before it touched the sandbox.
const PauseRefusalDomain = "orchestrator.e2b.dev"

// PauseRefusedUnsupportedReason marks a FailedPrecondition that refused a
// pause the guest cannot take, such as a filesystem-only pause of a guest
// without a filesystem quiesce: the sandbox keeps running, and the same request will never succeed.
const PauseRefusedUnsupportedReason = "PAUSE_REFUSED_UNSUPPORTED"

// PauseRefusedDiskWritesLostReason is the ErrorInfo reason of a pause or
// checkpoint refused because the node could not store every write of the
// sandbox's disk. The sandbox keeps running on its node, the only place that
// still holds what the disk did store.
const PauseRefusedDiskWritesLostReason = "DISK_WRITES_LOST"

// PauseEndedReason marks a failed pause that stopped the sandbox, once the node has
// seen its VM process exit. Only a caller that set confirm_end_within_ms gets it. A sandbox that the node does not find, or whose stop it has
// not seen end, does not get it: such a sandbox can be rebooting in place.
const PauseEndedReason = "PAUSE_SANDBOX_ENDED"
