//go:build linux

package server

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
)

// snapshotWrites is the set of snapshots this process may still write to
// storage, by build ID. ListSnapshotWrites answers with it, and a caller may
// delete a snapshot's files once it is no longer listed, so the set must never
// drop a snapshot that something here can still write. Every call that takes a
// snapshot holds it from its first statement, beginSnapshot, until it returns,
// and every writer that outlives its call takes a hold of its own before the
// call returns. The zero value is ready to use.
type snapshotWrites struct {
	mu sync.Mutex
	// holds counts the holders of each build ID. The call that takes a
	// snapshot, its background upload and its prefetch harvest overlap, and
	// the snapshot stays listed until the last of them has ended.
	holds map[string]int
	// sandboxes counts, by sandbox ID, the calls, background writers, uploads
	// and harvests whose snapshot is of the sandbox, a harvest that only
	// measures included. While one is counted, files of the sandbox on this
	// node can be in use with the sandbox closed and gone from the sandbox
	// map: a pause seals the overlay in the background, and a harvest runs a
	// throwaway on files named after the sandbox.
	sandboxes map[string]int
}

// hold lists buildID until the returned function is called; calling it again
// does nothing. The ID is listed as the upload spells it in storage, so a
// caller can match the list against the folders it is about to delete. An ID
// that is not a UUID is not listed: no snapshot can be taken under it.
func (w *snapshotWrites) hold(buildID string) (release func()) {
	id, err := uuid.Parse(buildID)
	if err != nil {
		return func() {}
	}
	buildID = id.String()

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.holds == nil {
		w.holds = make(map[string]int)
	}
	w.holds[buildID]++

	return sync.OnceFunc(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.holds[buildID]--; w.holds[buildID] == 0 {
			delete(w.holds, buildID)
		}
	})
}

// holdSandbox counts sandboxID until the returned function is called; calling
// it again does nothing.
func (w *snapshotWrites) holdSandbox(sandboxID string) (release func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sandboxes == nil {
		w.sandboxes = make(map[string]int)
	}
	w.sandboxes[sandboxID]++

	return sync.OnceFunc(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.sandboxes[sandboxID]--; w.sandboxes[sandboxID] == 0 {
			delete(w.sandboxes, sandboxID)
		}
	})
}

// holdSandboxWhileWritten counts sandboxID until each of diffs, those of a
// snapshot of it, is on disk or has failed, which is when the diff answers
// for its path. A diff written in the background, as by the seal that reads
// the sandbox's overlay, is still written when the call that took the
// snapshot has returned, and when an upload that gave up on it has ended.
// ctx must outlive the call.
func (w *snapshotWrites) holdSandboxWhileWritten(ctx context.Context, sandboxID string, diffs ...build.Diff) {
	release := w.holdSandbox(sandboxID)
	go func() {
		defer release()
		for _, diff := range diffs {
			_, _ = diff.CachePath(ctx)
		}
	}()
}

// countsSandbox reports whether a call that takes a snapshot of sandboxID, a
// background writer or the upload of one, or a prefetch harvest of one has
// not ended. Ask sandbox.Map.Holds first: a pause counts its sandbox here
// before the sandbox leaves the map, and a whole pause call fits between a
// no from here and a later no from the map.
func (w *snapshotWrites) countsSandbox(sandboxID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.sandboxes[sandboxID] > 0
}

// beginSnapshot is the first statement of every call that takes the snapshot
// buildID of sandboxID. The snapshot's write window counts from here, and the
// snapshot is listed and its sandbox counted until end is called. They go
// together: a snapshot that can be written and is not listed can have its
// files deleted under its writer.
func (s *Server) beginSnapshot(ctx context.Context, buildID, sandboxID string) (_ context.Context, end func()) {
	ctx = withSnapshotDeadline(ctx)
	endBuild := s.snapshotWrites.hold(buildID)
	endSandbox := s.snapshotWrites.holdSandbox(sandboxID)

	return ctx, func() {
		endBuild()
		endSandbox()
	}
}

func (w *snapshotWrites) list() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	return slices.Collect(maps.Keys(w.holds))
}

// ListSnapshotWrites answers with this process and the snapshots it may still
// write to storage. It reads memory only, answers in every node status and
// tracks no work, so asking never keeps a node from stopping.
func (s *Server) ListSnapshotWrites(context.Context, *storagepb.ListSnapshotWritesRequest) (*storagepb.ListSnapshotWritesResponse, error) {
	return storagepb.ListSnapshotWritesResponse_builder{
		ServiceId: s.info.ServiceId,
		BuildIds:  s.snapshotWrites.list(),
	}.Build(), nil
}
