package sandboxtypes

// PauseRefusalDomain is the ErrorInfo domain of a pause the orchestrator
// refused before it touched the sandbox, or failed and left running.
const PauseRefusalDomain = "orchestrator.e2b.dev"

// PauseRefusedUnsupportedReason marks a FailedPrecondition that refused a
// pause the guest cannot take, such as a filesystem-only pause of a guest
// without a filesystem quiesce: the sandbox keeps running, and the same request will never succeed.
const PauseRefusedUnsupportedReason = "PAUSE_REFUSED_UNSUPPORTED"

// PauseFailedGuestRunningReason marks a ResourceExhausted that answers a pause
// whose capture failed while the node kept the guest: nothing was persisted,
// the sandbox keeps running, and a retry may succeed.
const PauseFailedGuestRunningReason = "PAUSE_FAILED_GUEST_RUNNING"
