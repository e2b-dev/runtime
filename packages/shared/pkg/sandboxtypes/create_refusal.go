package sandboxtypes

// CreateRefusalDomain is the ErrorInfo domain of a node's refusal to start a
// sandbox.
const CreateRefusalDomain = PauseRefusalDomain

// DiskToolsUnavailableReason marks a FailedPrecondition that refused a start with
// a larger disk because the node could not run the tools that grow it. It is
// about that node only.
const DiskToolsUnavailableReason = "DISK_TOOLS_UNAVAILABLE"
