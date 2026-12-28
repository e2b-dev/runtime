//go:build linux

package server

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

const (
	filesGone          = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_GONE
	filesNotAttempted  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_NOT_ATTEMPTED
	filesLabelMismatch = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_LABEL_MISMATCH
	filesKeptCopies    = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_KEPT_COPIES
	filesRemain        = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_FILES_REMAIN
	filesStorageError  = storagepb.SnapshotFilesOutcome_SNAPSHOT_FILES_OUTCOME_STORAGE_ERROR
)

// deleteStoredFiles deletes what storage lists under one snapshot's folder and
// answers with what a list then showed: filesGone only for a list that showed
// nothing. A call that has ended sends storage nothing: filesNotAttempted
// before the first list, and filesStorageError once the snapshot is begun.
// stop is set when the function found that the call must send storage nothing
// more: storage keeps what was deleted from it, a list or a delete got no
// answer, or the call had ended when the function was about to send one. The
// error is what failed behind a filesStorageError.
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
	if slices.ContainsFunc(objects, func(o storage.BuildObject) bool {
		return !o.Unfinished && !isPauseSnapshotOf(o.Metadata, teamID, templateID)
	}) {
		return filesLabelMismatch, false, nil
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
			return filesStorageError, true, err
		}
		sent = append(sent, object.Name)

		keptIt, err := store.DeleteBuildObject(ctx, buildID, object.Name)
		switch {
		case unanswered(err):
			return filesStorageError, true, err
		case err != nil:
			// One name that cannot be deleted must not keep the others.
			refused = errors.Join(refused, err)
		case keptIt:
			return filesKeptCopies, true, nil
		}
	}

	// The list decides, not what the deletes answered.
	if err := callEnded(ctx); err != nil {
		return filesStorageError, true, err
	}
	left, err := store.ListBuild(ctx, buildID)
	switch {
	case err != nil:
		return filesStorageError, unanswered(err), err
	case len(left) == 0:
		return filesGone, false, nil
	case slices.ContainsFunc(left, isKeptCopy):
		return filesKeptCopies, true, nil
	case refused != nil:
		return filesStorageError, false, refused
	default:
		return filesRemain, false, nil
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
