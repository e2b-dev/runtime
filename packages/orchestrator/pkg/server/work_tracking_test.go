//go:build linux

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

func TestCreateTracksWorkUntilCanceled(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, nil)
	s.info.MaxSandboxes.Store(int64(featureflags.MaxSandboxesPerNode.Fallback()))
	s.sandboxCreateDuration = noop.Int64Histogram{}

	synctest.Test(t, func(t *testing.T) {
		s.startingSandboxes = utils.Must(utils.NewAdjustableSemaphore(1))
		require.True(t, s.startingSandboxes.TryAcquire(1))
		defer s.startingSandboxes.Release(1)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := s.Create(ctx, &orchestrator.SandboxCreateRequest{
				Sandbox: &orchestrator.SandboxConfig{SandboxId: "sandbox-create", Snapshot: true, Vcpu: 1},
			})
			done <- err
		}()

		synctest.Wait()
		require.Equal(t, int64(1), s.info.OutstandingWork())
		require.Zero(t, s.sandboxFactory.Sandboxes.Count())

		cancel()
		require.Equal(t, codes.ResourceExhausted, status.Code(<-done))
		require.Zero(t, s.info.OutstandingWork())
		require.Zero(t, s.sandboxFactory.Sandboxes.Count())
	})
}

// harvestBuildID is the snapshot the harvest tests below harvest.
const harvestBuildID = "550e8400-e29b-41d4-a716-446655440000"

func TestUploadSnapshotAsyncTracksWorkThroughCompletion(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		firstErr error
		retry    bool
	}{
		{name: "success"},
		{name: "permanent failure", firstErr: storage.ErrObjectNotExist},
		{name: "retry then success", firstErr: errors.New("storage unavailable"), retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			metaPath := filepath.Join(t.TempDir(), "metadata.json")
			require.NoError(t, os.WriteFile(metaPath, []byte("{}"), 0o600))

			synctest.Test(t, func(t *testing.T) {
				s := &Server{info: &service.ServiceInfo{}, uploadFailedCounter: noop.Int64Counter{}}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				attemptStarted := make(chan context.Context, 1)
				finishAttempt := make(chan struct{})
				var attempts atomic.Int64
				store := storage.NewMockStorageProvider(t)
				blob := storage.NewMockBlob(t)
				buildID := uuid.New()
				store.EXPECT().OpenBlob(mock.Anything, storage.Paths{BuildID: buildID.String()}.Metadata()).Return(blob, nil)
				blob.EXPECT().Put(mock.Anything, []byte("{}"), mock.Anything).
					RunAndReturn(func(ctx context.Context, _ []byte, _ ...storage.PutOption) error {
						attempt := attempts.Add(1)
						attemptStarted <- ctx
						<-finishAttempt
						if attempt == 1 {
							return tc.firstErr
						}

						return nil
					})

				uploads := sandbox.NewUploads(nil, store, nil, nil, nil)
				defer uploads.Stop()
				upload, err := sandbox.NewUpload(ctx, uploads, &sandbox.Snapshot{
					BuildID:            buildID,
					FilesystemSnapshot: true,
					MemorySnapshot: sandbox.MemorySnapshot{
						Diff:       &build.NoDiff{},
						DiffHeader: sandbox.NewResolvedDiffHeader(nil),
					},
					RootfsDiff:       &build.NoDiff{},
					RootfsDiffHeader: sandbox.NewResolvedDiffHeader(nil),
					Metafile:         template.NewLocalFileLink(metaPath),
				}, store, storage.CompressConfig{}, nil, storage.UseCasePause, nil, nil)
				require.NoError(t, err)

				completeStarted := make(chan struct{})
				finishComplete := make(chan struct{})
				completeCalls := 0
				res := &snapshotResult{
					meta:   metadata.Template{Template: metadata.TemplateMetadata{BuildID: buildID.String()}},
					upload: upload,
					completeUpload: func(ctx context.Context, err error) {
						completeCalls++
						upload.Finish(ctx, err)
						close(completeStarted)
						<-finishComplete
					},
				}

				releaseParent := s.info.TrackWork()
				s.uploadSnapshotAsync(ctx, testHarvestSandbox(), res)
				require.Equal(t, int64(2), s.info.OutstandingWork(), "child must overlap parent before launch returns")
				require.Equal(t, []string{buildID.String()}, s.snapshotWrites.list(), "the upload must hold the snapshot before its call returns")
				assert.True(t, s.snapshotWrites.countsSandbox("sandbox-1"), "the upload must count its sandbox before its call returns")
				releaseParent()
				attemptCtx := <-attemptStarted
				synctest.Wait()
				require.Equal(t, int64(1), s.info.OutstandingWork())
				require.Equal(t, int64(1), s.uploadsInFlight.Load())
				require.Equal(t, []string{buildID.String()}, s.snapshotWrites.list(), "the snapshot stays listed while the upload writes")
				assert.True(t, s.snapshotWrites.countsSandbox("sandbox-1"), "its sandbox stays counted while the upload writes")

				cancel()
				require.NoError(t, attemptCtx.Err(), "request cancellation must not cancel detached upload")
				finishAttempt <- struct{}{}
				if tc.retry {
					synctest.Wait()
					require.Equal(t, int64(1), s.info.OutstandingWork(), "retry backoff still owns work")
					require.Equal(t, []string{buildID.String()}, s.snapshotWrites.list(), "the snapshot stays listed between attempts")
					assert.True(t, s.snapshotWrites.countsSandbox("sandbox-1"), "and its sandbox counted")
					<-attemptStarted
					require.Equal(t, int64(2), attempts.Load())
					finishAttempt <- struct{}{}
				}

				<-completeStarted
				synctest.Wait()
				if tc.firstErr != nil && !tc.retry {
					require.ErrorIs(t, upload.Wait(t.Context()), tc.firstErr)
				} else {
					require.NoError(t, upload.Wait(t.Context()))
				}
				require.Equal(t, int64(1), s.info.OutstandingWork(), "finished upload must retain work through completion cleanup")
				require.Equal(t, int64(1), s.uploadsInFlight.Load())
				assert.True(t, s.snapshotWrites.countsSandbox("sandbox-1"), "its sandbox stays counted through the completion cleanup")

				waitReturned := false
				go func() {
					s.uploadsWG.Wait()
					waitReturned = true
				}()
				synctest.Wait()
				require.False(t, waitReturned)
				close(finishComplete)
				synctest.Wait()
				require.True(t, waitReturned)
				require.Equal(t, 1, completeCalls)
				require.Zero(t, s.info.OutstandingWork())
				require.Zero(t, s.uploadsInFlight.Load())
				require.Empty(t, s.snapshotWrites.list(), "the snapshot leaves the list once its upload has ended")
				assert.False(t, s.snapshotWrites.countsSandbox("sandbox-1"), "its sandbox is counted no longer once its upload has ended")
			})
		})
	}
}

// A background upload ends with the snapshot's write window, which is counted
// from the receipt of the call and not from the upload's own start. Its end
// is still announced on a context that has not ended, and an upload that
// would begin after the window writes nothing.
func TestUploadSnapshotAsyncEndsAtTheSnapshotDeadline(t *testing.T) {
	t.Parallel()

	for name, put := range map[string]func(context.Context) error{
		"retries end with the window": func(context.Context) error { return errors.New("storage unavailable") },
		"a write in flight ends with the window": func(ctx context.Context) error {
			<-ctx.Done()

			return ctx.Err()
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				s := &Server{info: &service.ServiceInfo{}, uploadFailedCounter: noop.Int64Counter{}}
				res, f := checkpointUploadPut(t, put)
				received := time.Now()
				ctx := withSnapshotDeadline(t.Context())
				// Longer than the window leaves before an upload, so the window
				// ends the upload and not the upload's own retry budget.
				time.Sleep(30 * time.Minute)

				var ended time.Duration
				var endCtxErr error
				completeUpload := res.completeUpload
				res.completeUpload = func(ctx context.Context, err error) {
					ended, endCtxErr = time.Since(received), ctx.Err()
					completeUpload(ctx, err)
				}

				s.uploadSnapshotAsync(ctx, testHarvestSandbox(), res)
				s.uploadsWG.Wait()

				require.Equal(t, snapshotWriteWindow, ended, "the upload is counted from the receipt of the call")
				require.NoError(t, endCtxErr, "the upload's end is announced on a context that has not ended")
				require.ErrorIs(t, res.upload.Wait(t.Context()), errSnapshotDeadline)
				f.returned(t, template.UploadFailed)
			})
		})
	}

	t.Run("no attempt after the window", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			s := &Server{info: &service.ServiceInfo{}, uploadFailedCounter: noop.Int64Counter{}}
			// The store would take the write: it does not look at its context.
			var puts atomic.Int32
			res, f := checkpointUploadPut(t, func(context.Context) error {
				puts.Add(1)

				return nil
			})
			ctx := withSnapshotDeadline(t.Context())
			time.Sleep(snapshotWriteWindow)

			s.uploadSnapshotAsync(ctx, testHarvestSandbox(), res)
			s.uploadsWG.Wait()

			require.ErrorIs(t, res.upload.Wait(t.Context()), errSnapshotDeadline)
			require.Zero(t, puts.Load(), "no write is made once the window has ended")
			f.returned(t, template.UploadFailed)
		})
	})
}

func TestHarvestResumePrefetchAsyncTracksWorkThroughSealWait(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		consume bool
		timeout bool
		// sealed settles the seal, so the harvest goes on to wait for a start slot.
		sealed bool
	}{
		{name: "harvest only"},
		{name: "consume", consume: true},
		{name: "deadline", consume: true, timeout: true},
		{name: "deadline after the seal", consume: true, timeout: true, sealed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			td := ldtestdata.DataSource()
			td.Update(td.Flag(featureflags.PauseResumePrefetchHarvestFlag.Key()).VariationForAll(true))
			td.Update(td.Flag(featureflags.PauseResumePrefetchConsumeFlag.Key()).VariationForAll(tc.consume))
			td.Update(td.Flag(featureflags.PauseResumePrefetchHarvestTimeoutMsFlag.Key()).ValueForAll(ldvalue.Int(1000)))
			ff, err := featureflags.NewClientWithDatasource(td)
			require.NoError(t, err)
			t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

			synctest.Test(t, func(t *testing.T) {
				s := &Server{info: &service.ServiceInfo{}, featureFlags: ff, startGateWaitDuration: noop.Int64Histogram{}}
				// The one start slot is taken, so a harvest whose seal settled waits for it.
				s.startingSandboxes = utils.Must(utils.NewAdjustableSemaphore(1))
				require.True(t, s.startingSandboxes.TryAcquire(1))
				seal := utils.NewSetOnce[build.Diff]()
				res := &snapshotResult{rootfsDiff: build.NewDeferredDiff("rootfs", 4096, seal)}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				releaseParent := s.info.TrackWork()
				s.harvestResumePrefetchAsync(ctx, testHarvestSandbox(), res, harvestBuildID, nil, harvestSourcePause)
				require.Equal(t, int64(2), s.info.OutstandingWork())
				if tc.consume {
					require.Equal(t, []string{harvestBuildID}, s.snapshotWrites.list(), "the harvest must hold the snapshot before its call returns")
				} else {
					require.Empty(t, s.snapshotWrites.list(), "a harvest that only measures rewrites nothing, so it holds no snapshot")
				}
				assert.True(t, s.snapshotWrites.countsSandbox("sandbox-1"), "either kind of harvest must count its sandbox before its call returns")
				releaseParent()
				cancel()
				synctest.Wait()
				require.Equal(t, int64(1), s.info.OutstandingWork(), "request cancellation must not release harvest work")
				if tc.sealed {
					require.NoError(t, seal.SetValue(&build.NoDiff{}))
					synctest.Wait()
					require.Equal(t, []string{harvestBuildID}, s.snapshotWrites.list(), "the snapshot stays listed past the seal, for as long as the harvest runs")
					assert.True(t, s.snapshotWrites.countsSandbox("sandbox-1"), "its sandbox stays counted past the seal, when the throwaway runs")
				}
				if tc.timeout {
					<-time.After(time.Second)
				} else {
					require.NoError(t, seal.SetError(build.ErrDeferredSealFailed))
				}
				synctest.Wait()
				require.Zero(t, s.info.OutstandingWork())
				require.Empty(t, s.snapshotWrites.list(), "the snapshot leaves the list once the harvest has ended")
				assert.False(t, s.snapshotWrites.countsSandbox("sandbox-1"), "its sandbox is counted no longer once the harvest has ended")
			})
		})
	}
}

func TestHarvestResumePrefetchAsyncDisabledTracksNoWork(t *testing.T) {
	t.Parallel()

	s := &Server{info: &service.ServiceInfo{}, featureFlags: admissionFlagClient(t, nil)}
	s.harvestResumePrefetchAsync(t.Context(), nil, nil, harvestBuildID, nil, harvestSourcePause)
	require.Zero(t, s.info.OutstandingWork())
	require.Empty(t, s.snapshotWrites.list(), "a harvest that does not run holds no snapshot")
}
