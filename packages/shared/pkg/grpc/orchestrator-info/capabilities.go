package orchestrator

// This file is hand-written, like status.go: generate.go only writes the
// .pb.go files.

// CapabilityListSnapshotWrites is in ServiceInfoResponse.capabilities of a
// node whose SandboxService serves ListSnapshotWrites. A node without it
// answers that call with Unimplemented.
const CapabilityListSnapshotWrites = "list-snapshot-writes"
