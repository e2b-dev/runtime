//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// maxDecisionAge is the age of the caller's decision, by this node's clock,
// from which a DeleteSnapshotFiles call starts no snapshot. Callers rely on
// the value: it is part of the call's contract, not a tuning value.
const maxDecisionAge = 5 * time.Minute

// maxDecisionAhead is how far ahead of this node's clock the caller's decision
// may lie. As maxDecisionAge, it is part of the call's contract.
const maxDecisionAhead = 30 * time.Second

// cacheRemovalLimit is how long the node allows the removal of one snapshot's
// folder from the shared cache.
const cacheRemovalLimit = time.Minute

const (
	filesGone          = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_GONE
	filesNotAttempted  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_NOT_ATTEMPTED
	filesStillWritten  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_STILL_WRITTEN
	filesInUse         = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_IN_USE
	filesLabelMismatch = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_LABEL_MISMATCH
	filesKeptCopies    = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_KEPT_COPIES
	filesRemain        = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_FILES_REMAIN
	filesStorageError  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_STORAGE_ERROR
)

const (
	refusedDeletesOff          = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_DELETES_OFF
	refusedNodeNotAccepting    = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_NODE_NOT_ACCEPTING
	refusedOtherProcess        = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_OTHER_PROCESS
	refusedDecisionNotCurrent  = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_DECISION_NOT_CURRENT
	refusedOtherStorage        = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_OTHER_STORAGE
	refusedStorageNotSupported = storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_STORAGE_NOT_SUPPORTED
)

// DeleteSnapshotFiles refuses a whole call that this node must not start, and
// answers every other call entry by entry. The call's contract says what each
// answer means.
func (s *Server) DeleteSnapshotFiles(ctx context.Context, req *storagepb.DeleteSnapshotFilesRequest) (*storagepb.DeleteSnapshotFilesResponse, error) {
	// Counted before the status is read, as Create: a node that is parked
	// after this line reports the call in its outstanding work.
	releaseWork := s.info.TrackWork()
	defer releaseWork()

	// A setting that cannot be read is off. A client that lost its connection
	// still answers its last value, so the connection is asked, and asked
	// first: a client that gets it back has replaced that value by then.
	if !s.featureFlags.Current() {
		return nil, deleteRefused(refusedDeletesOff, "this node receives no flag changes, so its setting for deleting snapshot files is not known")
	}
	on, err := s.featureFlags.BoolFlagWithError(ctx, featureflags.SnapshotFileDeletesFlag)
	switch {
	case err != nil:
		return nil, deleteRefused(refusedDeletesOff, "this node could not read its setting for deleting snapshot files")
	case !on:
		return nil, deleteRefused(refusedDeletesOff, "deleting snapshot files is off on this node")
	}
	if nodeStatus := s.info.Snapshot().Status; nodeStatus != orchestratorinfo.ServiceInfoStatus_Healthy {
		return nil, deleteRefused(refusedNodeNotAccepting, fmt.Sprintf("this node's status is %s", nodeStatus))
	}
	if req.GetServiceId() != s.info.ServiceId {
		return nil, deleteRefused(refusedOtherProcess, "the request names another process")
	}
	decidedAt := req.GetDecidedAt().AsTime()
	if age := time.Since(decidedAt); age > maxDecisionAge || age < -maxDecisionAhead {
		return nil, deleteRefused(refusedDecisionNotCurrent,
			fmt.Sprintf("the caller's decision is %s old by this node's clock", age.Round(time.Second)))
	}
	store, ok := s.persistence.(storage.BuildDeleter)
	if !ok {
		return nil, deleteRefused(refusedStorageNotSupported, "this node cannot list and delete in the kind of storage it has")
	}
	if address := store.BucketAddress(); req.GetStorageAddress() != address {
		return nil, deleteRefused(refusedOtherStorage, "this node's storage is "+address)
	}

	return storagepb.DeleteSnapshotFilesResponse_builder{
		Results: deleteSnapshots(ctx, store, s.snapshotBusy, s.cachedBuildRemover(), decidedAt, req.GetSnapshots()),
	}.Build(), nil
}

// deleteRefused is the answer to a call the node does not start. A caller
// reads the reason, never the message.
func deleteRefused(reason storagepb.DeleteSnapshotFilesErrorReason, message string) error {
	st, err := status.New(codes.FailedPrecondition, message).WithDetails(
		storagepb.DeleteSnapshotFilesErrorDetail_builder{Reason: reason}.Build(),
	)
	if err != nil {
		// The contract promises the reason with every FailedPrecondition.
		return status.Error(codes.Internal, "internal error")
	}

	return st.Err()
}

// deleteSnapshots answers the entries of a DeleteSnapshotFiles call in their
// order. An entry is not started once the call is past its limits, or once an
// earlier entry has stopped the call.
//
// busy says why this process must not delete a snapshot: it may still write
// the snapshot's files, or something in it reads them. removeCached removes a
// snapshot's folder from the shared cache, and is nil on a node without one.
func deleteSnapshots(
	ctx context.Context,
	store storage.BuildDeleter,
	busy func(buildID string) (storagepb.SnapshotFilesOutcome, bool),
	removeCached func(ctx context.Context, buildID uuid.UUID) error,
	decidedAt time.Time,
	snapshots []*storagepb.SnapshotFiles,
) []*storagepb.SnapshotFilesResult {
	results := make([]*storagepb.SnapshotFilesResult, 0, len(snapshots))
	stopped := false
	for _, snapshot := range snapshots {
		// A limit that has held once holds for the rest of the call, also when
		// the node's clock is then set back.
		stopped = stopped || pastLimits(ctx, decidedAt)
		outcome := filesNotAttempted
		if !stopped {
			outcome, stopped = deleteSnapshot(ctx, store, busy, removeCached, decidedAt, snapshot)
		}
		results = append(results, storagepb.SnapshotFilesResult_builder{
			BuildId: snapshot.GetBuildId(),
			Outcome: outcome,
		}.Build())
	}

	return results
}

// pastLimits reports whether a call may start no further snapshot: it has
// ended, or the caller's decision is maxDecisionAge old.
func pastLimits(ctx context.Context, decidedAt time.Time) bool {
	return callEnded(ctx) != nil || time.Since(decidedAt) >= maxDecisionAge
}

// deleteSnapshot takes one entry: it deletes the snapshot's stored files and,
// once a list shows none, removes its folder from the shared cache. stop is
// set when the call must start no further snapshot.
func deleteSnapshot(
	ctx context.Context,
	store storage.BuildDeleter,
	busy func(buildID string) (storagepb.SnapshotFilesOutcome, bool),
	removeCached func(ctx context.Context, buildID uuid.UUID) error,
	decidedAt time.Time,
	snapshot *storagepb.SnapshotFiles,
) (_ storagepb.SnapshotFilesOutcome, stop bool) {
	// The call's field rules accept only IDs that parse and a template ID that
	// is not empty. An entry that came past them is not started: its folder
	// cannot be named, or its template ID would match a file that has none.
	buildID, buildErr := uuid.Parse(snapshot.GetBuildId())
	teamID, teamErr := uuid.Parse(snapshot.GetTeamId())
	if buildErr != nil || teamErr != nil || snapshot.GetTemplateId() == "" {
		return filesNotAttempted, false
	}

	busyOutcome, isBusy := busy(buildID.String())
	// A snapshot is started within the call's limits, and the look takes time.
	if pastLimits(ctx, decidedAt) {
		return filesNotAttempted, true
	}
	if isBusy {
		return busyOutcome, false
	}

	outcome, stop, err := deleteStoredFiles(ctx, store, buildID, teamID, snapshot.GetTemplateId())
	if outcome == filesGone && removeCached != nil {
		// A removal that has begun can still complete after the call, so none
		// begins once the call has ended.
		if err = callEnded(ctx); err == nil {
			err = removeCached(ctx, buildID)
		}
		if err != nil {
			outcome, stop = filesStorageError, unanswered(err)
		}
	}
	// A writer or a reader that arrived while the folder was emptied: the
	// list showed nothing, and the snapshot is not gone.
	if outcome == filesGone {
		if late, nowBusy := busy(buildID.String()); nowBusy {
			outcome = late
		}
	}
	if outcome != filesGone {
		logger.L().Warn(ctx, "a snapshot's files are not gone",
			logger.WithBuildID(buildID.String()), zap.Stringer("outcome", outcome), zap.Error(err))
	}

	return outcome, stop
}

// snapshotBusy is the look deleteSnapshots takes at a snapshot. A snapshot
// that this process may still write is answered as written, also when
// something here reads it.
func (s *Server) snapshotBusy(buildID string) (storagepb.SnapshotFilesOutcome, bool) {
	id, err := uuid.Parse(buildID)
	if err != nil {
		return 0, false
	}

	// Both reads under the write set's lock, so that no writer can begin
	// between them: one that began as the last pin went would be seen by
	// neither.
	s.snapshotWrites.mu.Lock()
	defer s.snapshotWrites.mu.Unlock()

	switch {
	case s.snapshotWrites.holds[id.String()] > 0:
		return filesStillWritten, true
	case s.templateCache.PinsBuild(id):
		return filesInUse, true
	default:
		return 0, false
	}
}

// cachedBuildRemover is the removal deleteSnapshots runs for a snapshot, and
// nil on a node without a shared cache path.
func (s *Server) cachedBuildRemover() func(ctx context.Context, buildID uuid.UUID) error {
	root := s.config.SharedChunkCacheDir
	if root == "" {
		return nil
	}

	return func(ctx context.Context, buildID uuid.UUID) error {
		return s.removeWithin(ctx, func() error {
			return storage.RemoveCachedBuild(root, buildID)
		})
	}
}

// removeWithin answers for remove, unless cacheRemovalLimit passes or the call
// ends first. A removal cannot be interrupted: it is then left behind on its
// own goroutine, for as long as the folder's filesystem keeps it, and the
// answer is that of a request that got none. A call that has ended begins no
// removal, and while a removal has not ended no other begins: a share that
// stopped answering holds one goroutine, not one for each call.
func (s *Server) removeWithin(ctx context.Context, remove func() error) error {
	if err := callEnded(ctx); err != nil {
		return fmt.Errorf("remove from the shared cache: %w", err)
	}
	if !s.cacheRemovalRunning.CompareAndSwap(false, true) {
		return errors.New("remove from the shared cache: an earlier removal has not ended")
	}

	limited, cancel := context.WithTimeout(ctx, cacheRemovalLimit)
	defer cancel()

	// Buffered, so that a removal left behind can end.
	done := make(chan error, 1)
	go func() {
		// The call can end between the check above and this goroutine's start.
		err := callEnded(ctx)
		if err == nil {
			err = remove()
		}
		// Before the answer: the next removal can begin as soon as it is read.
		s.cacheRemovalRunning.Store(false)
		done <- err
	}()

	select {
	case err := <-done:
		return err
	case <-limited.Done():
		return fmt.Errorf("remove from the shared cache: %w", limited.Err())
	}
}

// deleteStoredFiles deletes what storage lists under one snapshot's folder and
// answers with what a list then showed: filesGone only for a list that showed
// nothing. A call that has ended sends storage nothing: filesNotAttempted
// before the first list, and filesStorageError once the snapshot is begun.
// stop is set when the function found that the call must send storage nothing
// more: storage keeps what was deleted from it, a list or a delete got no
// answer, or the call had ended when the function was about to send one. The
// error says why a snapshot is not gone: the file with another label, the
// first file that remains, the deletes that storage refused, and what cut the
// snapshot short.
func deleteStoredFiles(
	ctx context.Context,
	store storage.BuildDeleter,
	buildID, teamID uuid.UUID,
	templateID string,
) (_ storagepb.SnapshotFilesOutcome, stop bool, _ error) {
	if err := callEnded(ctx); err != nil {
		return filesNotAttempted, true, err
	}
	objects, err := store.ListBuild(ctx, buildID)
	if err != nil {
		return filesStorageError, unanswered(err), err
	}
	if len(objects) == 0 {
		return filesGone, false, nil
	}
	// A copy that storage keeps cannot be removed by name, and deleting the
	// object beside it would only add another.
	if slices.ContainsFunc(objects, isKeptCopy) {
		return filesKeptCopies, false, nil
	}
	// An unfinished upload has no labels: for it the caller's word stands.
	if i := slices.IndexFunc(objects, func(o storage.BuildObject) bool {
		return !o.Unfinished && !isPauseSnapshotOf(o.Metadata, teamID, templateID)
	}); i >= 0 {
		return filesLabelMismatch, false, fmt.Errorf("%s is not labelled as a pause's snapshot of the team and template", objects[i].Name)
	}

	var (
		sent    []string
		refused error
	)
	for _, object := range objects {
		// A blob's snapshots are listed under its name and go with it.
		if slices.Contains(sent, object.Name) {
			continue
		}
		if err := callEnded(ctx); err != nil {
			return filesStorageError, true, errors.Join(refused, err)
		}
		sent = append(sent, object.Name)

		keptIt, err := store.DeleteBuildObject(ctx, buildID, object.Name)
		switch {
		case unanswered(err):
			return filesStorageError, true, errors.Join(refused, err)
		case err != nil:
			// One name that cannot be deleted must not keep the others.
			refused = errors.Join(refused, err)
		case keptIt:
			return filesKeptCopies, true, refused
		}
	}

	// The list decides, not what the deletes answered.
	if err := callEnded(ctx); err != nil {
		return filesStorageError, true, errors.Join(refused, err)
	}
	left, err := store.ListBuild(ctx, buildID)
	switch {
	case err != nil:
		return filesStorageError, unanswered(err), errors.Join(refused, err)
	case len(left) == 0:
		return filesGone, false, nil
	case slices.ContainsFunc(left, isKeptCopy):
		return filesKeptCopies, true, refused
	case refused != nil:
		return filesStorageError, false, refused
	default:
		return filesRemain, false, fmt.Errorf("%d files are listed after the deletes, the first is %s", len(left), left[0].Name)
	}
}

func isKeptCopy(o storage.BuildObject) bool { return o.Kept }

// isPauseSnapshotOf reports whether an object's labels say that it is a file
// of a snapshot that a pause took for this team under this template ID. A team
// label matches only as the ID's canonical text, in any letter case. An empty
// template ID matches no file: a file without the label would have it.
func isPauseSnapshotOf(metadata storage.ObjectMetadata, teamID uuid.UUID, templateID string) bool {
	return strings.EqualFold(metadata[storage.ObjectMetadataTeamID], teamID.String()) &&
		templateID != "" && metadata[storage.ObjectMetadataTemplateID] == templateID &&
		storage.ObjectOrigin(metadata[storage.ObjectMetadataBuildOrigin]) == storage.ObjectOriginPause
}

// unanswered reports whether a request got no answer: its time limit passed,
// or the call ended first.
func unanswered(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// callEnded returns why the call has ended, or nil while it has not. It reads
// the clock as well as the context: a step can run at the call's deadline
// before the context's timer has marked the context done.
func callEnded(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}

	return nil
}
