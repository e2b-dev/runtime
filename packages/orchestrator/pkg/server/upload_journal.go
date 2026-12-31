//go:build linux

package server

import (
	"context"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/retry"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// Events of the upload journal counter.
const (
	journalRecorded     = "recorded"
	journalRecordFailed = "record_failed"
	journalRemoveFailed = "remove_failed"
	journalResumed      = "resumed"
	journalDropped      = "dropped"
)

func (s *Server) countJournal(ctx context.Context, event string, entries int) {
	s.uploadJournalCounter.Add(ctx, int64(entries), metric.WithAttributes(attribute.String("event", event)))
}

// stopping reports whether the server has begun to shut down.
func (s *Server) stopping() bool {
	return s.shutdownCtx != nil && s.shutdownCtx.Err() != nil
}

// forgetUpload removes buildID's journal entry when its upload has ended. An
// upload that failed while the node is stopping keeps the entry, for the next
// process to run again. In a node that goes on running, no upload that has
// ended keeps an entry.
//
// A snapshot whose entry stays is one the next process may write, so it stays
// listed as a snapshot write for as long as this process answers.
func (s *Server) forgetUpload(ctx context.Context, buildID uuid.UUID, uploadErr error) {
	if uploadErr != nil && s.stopping() {
		s.snapshotWrites.hold(buildID.String())

		return
	}

	if err := s.uploadJournal.Remove(buildID); err != nil {
		s.snapshotWrites.hold(buildID.String())
		s.countJournal(ctx, journalRemoveFailed, 1)
		logger.L().Error(ctx, "failed to remove upload journal entry", logger.WithBuildID(buildID.String()), zap.Error(err))
	}
}

// journalUpload records res's upload in the upload journal while the upload
// runs, and returns the call that ends the recording, which the upload makes
// with its outcome before the snapshot leaves the list of snapshot writes.
func (s *Server) journalUpload(ctx context.Context, sbx *sandbox.Sandbox, res *snapshotResult) (forget func(uploadErr error)) {
	deadline, ok := snapshotDeadline(ctx)
	if s.uploadJournal == nil || !ok || !s.featureFlags.BoolFlag(ctx, featureflags.SnapshotUploadJournalFlag) {
		return func(error) {}
	}

	// The record waits for the snapshot's local files as the upload does, next
	// to it, so the upload starts no later than without the journal.
	recordCtx, stopRecord := context.WithCancel(ctx)
	recorded := make(chan struct{})
	go func() {
		defer close(recorded)

		err := s.uploadJournal.Record(recordCtx, res.upload, deadline)
		switch {
		case err == nil:
			s.countJournal(ctx, journalRecorded, 1)
		case recordCtx.Err() == nil:
			s.countJournal(ctx, journalRecordFailed, 1)
			sbxlogger.I(sbx).Warn(ctx, "snapshot upload not journaled: a restart of the node before it ends loses the snapshot", zap.Error(err))
		}
	}()

	return func(uploadErr error) {
		stopRecord()
		<-recorded

		s.forgetUpload(ctx, res.upload.BuildID(), uploadErr)
	}
}

// ResumeJournaledUploads runs again the snapshot uploads that an earlier
// process of this node left unfinished. Each is one more attempt of the same
// upload, within the snapshot's own write window.
//
// Every one of them is listed as a snapshot write before this returns, so it
// is called before the gRPC server starts: the first ListSnapshotWrites
// answer of this process already holds them.
func (s *Server) ResumeJournaledUploads(ctx context.Context) {
	if s.uploadJournal == nil {
		return
	}

	type resumed struct {
		pending               sandbox.PendingUpload
		upload                *sandbox.Upload
		releaseSnapshotWrites func()
	}

	// Every upload is registered before any runs, so one whose snapshot builds
	// on another's waits for it, as in the process that took them.
	var uploads []resumed
	entries, dropped := s.uploadJournal.Pending(ctx)
	s.countJournal(ctx, journalDropped, dropped)
	s.countJournal(ctx, journalResumed, len(entries))
	for _, pending := range entries {
		releaseSnapshotWrites := s.snapshotWrites.hold(pending.BuildID.String())

		upload, err := pending.Upload(s.uploads, s.persistence)
		if err != nil {
			logger.L().Error(ctx, "failed to resume snapshot upload", logger.WithBuildID(pending.BuildID.String()), zap.Error(err))
			s.forgetUpload(ctx, pending.BuildID, nil)
			releaseSnapshotWrites()

			continue
		}

		uploads = append(uploads, resumed{pending, upload, releaseSnapshotWrites})
	}

	for _, u := range uploads {
		s.resumeUpload(ctx, u.pending, u.upload, u.releaseSnapshotWrites)
	}
}

// resumeUpload is uploadSnapshotAsync for an upload from the journal: the
// snapshot is not in this process's template cache, and its deadline is the
// one the process that took it set.
func (s *Server) resumeUpload(ctx context.Context, pending sandbox.PendingUpload, upload *sandbox.Upload, releaseSnapshotWrites func()) {
	buildID := pending.BuildID.String()
	uploadCtx := withSnapshotDeadlineAt(context.WithoutCancel(ctx), pending.Deadline)
	res := &snapshotResult{upload: upload}

	releaseWork := s.info.TrackWork()
	s.uploadsInFlight.Add(1)
	s.uploadsWG.Go(func() {
		defer releaseWork()
		defer releaseSnapshotWrites()
		defer s.uploadsInFlight.Add(-1)

		spanCtx, span := tracer.Start(uploadCtx, "resume snapshot upload")
		defer span.End()

		retryCtx, cancelRetry := beforeSnapshotDeadline(spanCtx)
		defer cancelRetry()

		logger.L().Info(spanCtx, "resuming snapshot upload from the journal", logger.WithBuildID(buildID), logger.Time("deadline", pending.Deadline))

		err := retry.Do(
			retryCtx,
			defaultUploadRetryPolicy(),
			isRetryableUploadErr,
			res.runUpload,
			func(attempt int, backoff time.Duration, err error) {
				logger.L().Warn(spanCtx, "resumed snapshot upload attempt failed, retrying",
					logger.WithBuildID(buildID),
					zap.Int("attempt", attempt),
					zap.Duration("backoff", backoff),
					zap.Error(err),
				)
			},
		)
		// As in uploadSnapshotAsync: before the snapshot leaves the list.
		s.forgetUpload(spanCtx, pending.BuildID, err)

		if err != nil {
			logger.L().Error(spanCtx, "resumed snapshot upload did not durably land", logger.WithBuildID(buildID), zap.Error(err))
			s.uploadFailedCounter.Add(spanCtx, 1, metric.WithAttributes(
				attribute.Bool("fs_only", pending.FilesystemSnapshot),
				telemetry.WithTeamID(pending.TeamID),
			))
		} else {
			logger.L().Info(spanCtx, "resumed snapshot upload finished successfully", logger.WithBuildID(buildID))
		}

		upload.Finish(spanCtx, err)

		// The process that took the snapshot offered it to peers and died with
		// the offer standing. This one cannot serve it.
		if s.featureFlags.BoolFlag(spanCtx, featureflags.PeerToPeerChunkTransferFlag) {
			s.endPeerOffer(spanCtx, buildID, err == nil)
		}
	})
}
