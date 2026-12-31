//go:build linux

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jellydator/ttlcache/v3"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

func journalFlags(t *testing.T, journal, peers bool) *featureflags.Client {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.SnapshotUploadJournalFlag.Key()).VariationForAll(journal))
	td.Update(td.Flag(featureflags.PeerToPeerChunkTransferFlag.Key()).VariationForAll(peers))

	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	return ff
}

func openJournal(t *testing.T, dir string) *sandbox.UploadJournal {
	t.Helper()

	j, err := sandbox.NewUploadJournal(dir)
	require.NoError(t, err)

	return j
}

func journalEntries(t *testing.T, dir string) []string {
	t.Helper()

	dirs, err := os.ReadDir(dir)
	require.NoError(t, err)

	names := make([]string, 0, len(dirs))
	for _, d := range dirs {
		names = append(names, d.Name())
	}

	return names
}

// journaledUpload is checkpointUploadPut, listed under its build as a pause's
// upload is.
func journaledUpload(t *testing.T, put func(context.Context) error) (*snapshotResult, *uploadFinish, string) {
	t.Helper()

	res, f := checkpointUploadPut(t, put)
	buildID := res.upload.BuildID().String()
	res.meta = metadata.Template{Template: metadata.TemplateMetadata{BuildID: buildID}}

	return res, f, buildID
}

// The upload has its entry for as long as it writes, and the entry goes
// before the snapshot leaves the list of snapshot writes: a caller that no
// longer sees the snapshot listed must not have a later process write it.
func TestUploadSnapshotAsync_JournalsTheUploadWhileItRuns(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		journal   bool
		journaled bool
	}{
		{name: "journal on", journal: true, journaled: true},
		{name: "journal off"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			ff := journalFlags(t, tc.journal, false)

			synctest.Test(t, func(t *testing.T) {
				s := journalingServer(t, dir, ff)

				writing := make(chan struct{})
				finishWrite := make(chan struct{})
				res, f, buildID := journaledUpload(t, func(context.Context) error {
					close(writing)
					<-finishWrite

					return nil
				})

				var entriesAtEnd, listedAtEnd []string
				completeUpload := res.completeUpload
				res.completeUpload = func(ctx context.Context, err error) {
					entriesAtEnd, listedAtEnd = journalEntries(t, dir), s.snapshotWrites.list()
					completeUpload(ctx, err)
				}

				s.uploadSnapshotAsync(withSnapshotDeadline(t.Context()), testHarvestSandbox(), res)
				<-writing
				synctest.Wait()

				if tc.journaled {
					require.Equal(t, []string{buildID}, journalEntries(t, dir), "the upload is journaled while it writes")
				} else {
					require.Empty(t, journalEntries(t, dir))
				}

				close(finishWrite)
				s.uploadsWG.Wait()

				require.Empty(t, entriesAtEnd, "the entry is gone when the upload's end is announced")
				require.Equal(t, []string{buildID}, listedAtEnd, "and the snapshot is still listed then")
				require.Empty(t, journalEntries(t, dir))
				require.Empty(t, s.snapshotWrites.list())
				f.returned(t, template.UploadLanded)
			})
		})
	}
}

// journalingServer is a node that journals its uploads in dir.
func journalingServer(t *testing.T, dir string, ff *featureflags.Client) *Server {
	t.Helper()

	s := &Server{
		info:                 &service.ServiceInfo{},
		uploadFailedCounter:  noop.Int64Counter{},
		uploadJournalCounter: noop.Int64Counter{},
		featureFlags:         ff,
		uploadJournal:        openJournal(t, dir),
	}
	s.shutdownCtx, s.shutdown = context.WithCancel(t.Context())
	t.Cleanup(s.shutdown)

	return s
}

// In a node that goes on running, no upload that has ended keeps an entry,
// whatever its outcome: nothing would ever remove it. A failed upload keeps
// its entry only while the node is stopping, for the next process to run.
func TestUploadSnapshotAsync_KeepsTheJournalEntryOnlyWhenTheNodeIsStopping(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		putErr   error
		stopping bool
		kept     bool
	}{
		{name: "landed"},
		{name: "failed for good", putErr: storage.ErrObjectNotExist},
		{name: "ended by a cancelled context", putErr: context.Canceled},
		{name: "landed while the node is stopping", stopping: true},
		{name: "failed while the node is stopping", putErr: storage.ErrObjectNotExist, stopping: true, kept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			ff := journalFlags(t, true, false)

			synctest.Test(t, func(t *testing.T) {
				s := journalingServer(t, dir, ff)

				// The write waits for the entry, which is written next to the upload.
				res, _, buildID := journaledUpload(t, func(context.Context) error {
					synctest.Wait()
					if tc.stopping {
						s.BeginShutdown()
					}

					return tc.putErr
				})

				s.uploadSnapshotAsync(withSnapshotDeadline(t.Context()), testHarvestSandbox(), res)
				s.uploadsWG.Wait()

				if tc.kept {
					require.Equal(t, []string{buildID}, journalEntries(t, dir))
					require.Equal(t, []string{buildID}, s.snapshotWrites.list(), "a snapshot that has an entry stays listed")
				} else {
					require.Empty(t, journalEntries(t, dir))
					require.Empty(t, s.snapshotWrites.list())
				}
			})
		})
	}
}

// An entry that cannot be removed is one the next process may run, so its
// snapshot stays listed: a caller that no longer sees a snapshot listed may
// delete its files.
func TestUploadSnapshotAsync_KeepsTheSnapshotListedWhenItsJournalEntryStays(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "journal")
	ff := journalFlags(t, true, false)

	synctest.Test(t, func(t *testing.T) {
		s := journalingServer(t, dir, ff)

		res, _, buildID := journaledUpload(t, func(context.Context) error {
			synctest.Wait()
			// A file where the journal's directory was: removing the entry fails.
			if err := os.Rename(dir, dir+".moved"); err != nil {
				return err
			}

			return os.WriteFile(dir, nil, 0o600)
		})

		s.uploadSnapshotAsync(withSnapshotDeadline(t.Context()), testHarvestSandbox(), res)
		s.uploadsWG.Wait()

		require.Equal(t, []string{buildID}, journalEntries(t, dir+".moved"), "the entry was written")
		require.Equal(t, []string{buildID}, s.snapshotWrites.list())
	})
}

// recordingRegistry counts the peer offers withdrawn.
type recordingRegistry struct {
	peerclient.Registry

	mu           sync.Mutex
	unregistered []string
}

func (r *recordingRegistry) Unregister(_ context.Context, buildID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unregistered = append(r.unregistered, buildID)

	return nil
}

// journalEntry leaves in dir the entry of an upload whose process died while
// it wrote, with the snapshot's deadline at the end of window.
func journalEntry(t *testing.T, dir string, window time.Duration) string {
	t.Helper()

	res, _, buildID := journaledUpload(t, func(context.Context) error { return nil })
	require.NoError(t, openJournal(t, dir).Record(t.Context(), res.upload, time.Now().Add(window)))

	return buildID
}

// resumingServer is a new process of the node: it has the journal's
// directory and a store whose one write is put.
func resumingServer(t *testing.T, dir string, ff *featureflags.Client, buildID string, put func(context.Context) error) (*Server, *recordingRegistry) {
	t.Helper()

	store := storage.NewMockStorageProvider(t)
	blob := storage.NewMockBlob(t)
	store.EXPECT().OpenBlob(mock.Anything, storage.Paths{BuildID: buildID}.Metadata()).Return(blob, nil).Maybe()
	blob.EXPECT().Put(mock.Anything, []byte("{}"), mock.Anything).
		RunAndReturn(func(ctx context.Context, _ []byte, _ ...storage.PutOption) error { return put(ctx) }).Maybe()

	uploads := sandbox.NewUploads(nil, store, nil, nil, nil)
	t.Cleanup(uploads.Stop)

	registry := &recordingRegistry{}

	// The upload table's cleaner must be running before its Stop can end it,
	// and a test that resumes nothing would otherwise end first.
	synctest.Wait()

	s := journalingServer(t, dir, ff)
	s.persistence = store
	s.uploads = uploads
	s.peerRegistry = registry
	s.uploadedBuilds = ttlcache.New[string, struct{}]()

	return s, registry
}

// A new process runs the upload its predecessor left, and lists the snapshot
// as one it may still write before it answers any call.
func TestResumeJournaledUploads_ListsTheSnapshotThenUploadsIt(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		peers    bool
		putErr   error
		stopping bool
		kept     bool
	}{
		{name: "landed"},
		{name: "landed, with a peer offer standing", peers: true},
		{name: "failed for good", putErr: storage.ErrObjectNotExist},
		{name: "ended by a cancelled context", putErr: context.Canceled},
		{name: "landed while the node is stopping", stopping: true},
		{name: "failed while the node is stopping", putErr: storage.ErrObjectNotExist, stopping: true, kept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			ff := journalFlags(t, false, tc.peers)

			synctest.Test(t, func(t *testing.T) {
				buildID := journalEntry(t, dir, time.Hour)

				writing := make(chan struct{})
				finishWrite := make(chan struct{})
				var writes atomic.Int32
				s, registry := resumingServer(t, dir, ff, buildID, func(context.Context) error {
					writes.Add(1)
					close(writing)
					<-finishWrite

					return tc.putErr
				})

				s.ResumeJournaledUploads(t.Context())

				require.Equal(t, []string{buildID}, s.snapshotWrites.list(), "listed before the node answers its first call")
				require.Equal(t, int64(1), s.info.OutstandingWork())
				require.Equal(t, int64(1), s.uploadsInFlight.Load())

				<-writing
				synctest.Wait()
				require.Equal(t, []string{buildID}, journalEntries(t, dir), "the entry stays while the upload writes")

				if tc.stopping {
					s.BeginShutdown()
				}
				close(finishWrite)
				s.uploadsWG.Wait()

				require.Equal(t, int32(1), writes.Load())
				require.Zero(t, s.info.OutstandingWork())
				if tc.kept {
					require.Equal(t, []string{buildID}, journalEntries(t, dir))
					require.Equal(t, []string{buildID}, s.snapshotWrites.list(), "a snapshot that has an entry stays listed")
				} else {
					require.Empty(t, journalEntries(t, dir))
					require.Empty(t, s.snapshotWrites.list())
				}
				if tc.peers {
					require.Equal(t, []string{buildID}, registry.unregistered, "this process cannot serve the snapshot its predecessor offered")
				} else {
					require.Empty(t, registry.unregistered)
				}
			})
		})
	}
}

// The write window counts from the pause, in the process that took the
// snapshot. A later process gets what is left of it and no more.
func TestResumeJournaledUploads_KeepsTheSnapshotsDeadline(t *testing.T) {
	t.Parallel()

	t.Run("retries end with what is left of the window", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		ff := journalFlags(t, false, false)

		synctest.Test(t, func(t *testing.T) {
			buildID := journalEntry(t, dir, 40*time.Minute)

			// The node is down for a while.
			time.Sleep(15 * time.Minute)

			s, _ := resumingServer(t, dir, ff, buildID, func(context.Context) error { return errors.New("storage unavailable") })
			started := time.Now()
			s.ResumeJournaledUploads(t.Context())
			s.uploadsWG.Wait()

			require.Equal(t, 25*time.Minute, time.Since(started))
			require.Empty(t, journalEntries(t, dir))
			require.Empty(t, s.snapshotWrites.list())
		})
	})

	t.Run("no attempt after the window", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		ff := journalFlags(t, false, false)

		synctest.Test(t, func(t *testing.T) {
			buildID := journalEntry(t, dir, 40*time.Minute)

			time.Sleep(40 * time.Minute)

			var writes atomic.Int32
			s, _ := resumingServer(t, dir, ff, buildID, func(context.Context) error {
				writes.Add(1)

				return nil
			})
			s.ResumeJournaledUploads(t.Context())
			s.uploadsWG.Wait()

			require.Zero(t, writes.Load(), "no write is made once the window has ended")
			require.Empty(t, s.snapshotWrites.list())
			require.Empty(t, journalEntries(t, dir))
		})
	})
}

func TestResumeJournaledUploads_WithoutAJournal(t *testing.T) {
	t.Parallel()

	s := &Server{info: &service.ServiceInfo{}}
	s.ResumeJournaledUploads(t.Context())

	require.Empty(t, s.snapshotWrites.list())
}
