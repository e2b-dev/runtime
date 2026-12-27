//go:build linux

package server

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/google/uuid"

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

// beginSnapshot is the first statement of every call that takes the snapshot
// buildID. The snapshot's write window counts from here, and the snapshot is
// listed until end is called. The two go together: a snapshot that can be
// written and is not listed can have its files deleted under its writer.
func (s *Server) beginSnapshot(ctx context.Context, buildID string) (_ context.Context, end func()) {
	return withSnapshotDeadline(ctx), s.snapshotWrites.hold(buildID)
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
