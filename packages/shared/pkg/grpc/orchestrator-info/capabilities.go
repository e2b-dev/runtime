package orchestrator

// This file is hand-written, like status.go: generate.go only writes the
// .pb.go files.

// CapabilitySandboxStorageListSnapshotWrites is in
// ServiceInfoResponse.capabilities of a node that serves
// SandboxStorageService.ListSnapshotWrites (e2b.sandbox.storage.v1). A node
// without it answers that call with Unimplemented.
const CapabilitySandboxStorageListSnapshotWrites = "sandbox-storage-list-snapshot-writes"

// CapabilitySandboxStorageDeleteSnapshotFiles is in
// ServiceInfoResponse.capabilities of a node that answers
// SandboxStorageService.DeleteSnapshotFiles (e2b.sandbox.storage.v1) as the
// call's contract describes. A node without it answers Unimplemented, or
// InvalidArgument to a request that breaks a field rule.
const CapabilitySandboxStorageDeleteSnapshotFiles = "sandbox-storage-delete-snapshot-files"
