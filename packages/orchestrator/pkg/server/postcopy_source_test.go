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

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	templatemocks "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/mocks"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// checkpointServer serves one migration checkpoint, with an empty memory
// payload. released counts the releases of the node's shutdown hold.
func checkpointServer(t *testing.T) (*Server, *PostCopyCheckpoint, *atomic.Int32) {
	t.Helper()
	s := &Server{checkpointOffers: newCheckpointOffers()}
	released := &atomic.Int32{}
	paths, err := storage.Paths{BuildID: "build-1"}.Cache(storage.Config{TemplateCacheDir: t.TempDir()})
	require.NoError(t, err)
	snapfile := sbxtemplate.NewLocalFileLink(paths.CacheSnapfile())
	require.NoError(t, os.WriteFile(snapfile.Path(), []byte("vm state"), 0o600))
	snapshot := &sandbox.Snapshot{
		MemorySnapshot: sandbox.MemorySnapshot{Diff: &build.NoDiff{}}, RootfsDiff: &build.NoDiff{},
		Snapfile: snapfile, CacheDir: paths,
	}
	offer := &checkpointOffer{
		buildID:     "build-1",
		files:       checkpointFiles(snapshot, nil, nil),
		releaseWork: func() { released.Add(1) },
		drained:     make(chan struct{}), received: make(chan struct{}),
	}
	require.NoError(t, s.checkpointOffers.add(offer))

	return s, &PostCopyCheckpoint{offer: offer, offers: s.checkpointOffers, peers: peerclient.NopRegistry()}, released
}

type failingCheckpointRegistration struct {
	fakePeerRegistry

	started chan struct{}
	fail    chan struct{}
}

func (r failingCheckpointRegistration) Register(context.Context, string, time.Duration) error {
	close(r.started)
	<-r.fail

	return context.DeadlineExceeded
}

func TestFailedCheckpointPublicationWaitsForReaders(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		registry := failingCheckpointRegistration{started: make(chan struct{}), fail: make(chan struct{})}
		s := &Server{checkpointOffers: newCheckpointOffers(), peerRegistry: registry}
		snapshot := &sandbox.Snapshot{
			MemorySnapshot:   sandbox.MemorySnapshot{DiffHeader: sandbox.NewResolvedDiffHeader(nil)},
			RootfsDiffHeader: sandbox.NewResolvedDiffHeader(nil),
		}
		result := make(chan error, 1)
		go func() {
			_, err := s.offerCheckpoint(t.Context(), snapshot, "build-1")
			result <- err
		}()
		<-registry.started
		offer, ok := s.checkpointOffers.lookup("build-1")
		require.True(t, ok)
		_, done, ok := s.checkpointRead("build-1")
		require.True(t, ok)

		close(registry.fail)
		synctest.Wait()
		_, ok = offer.read()
		require.False(t, ok, "a peer that found the offer before withdrawal cannot start another read")
		require.Empty(t, result, "capture must wait before the caller can resume the guest")
		done()
		require.ErrorIs(t, <-result, context.DeadlineExceeded)
	})
}

func TestCheckpointReceiptAndRelease(t *testing.T) {
	t.Parallel()
	s, checkpoint, released := checkpointServer(t)
	confirm := func(buildID string) codes.Code {
		_, err := s.ConfirmCheckpointCopied(t.Context(), &orchestrator.ConfirmCheckpointCopiedRequest{BuildId: buildID})

		return status.Code(err)
	}
	isReceived := func() bool {
		select {
		case <-checkpoint.Received():
			return true
		default:
			return false
		}
	}

	assert.Equal(t, codes.FailedPrecondition, confirm("build-2"), "another checkpoint")
	assert.False(t, isReceived(), "another build changes nothing")
	assert.Equal(t, codes.OK, confirm("build-1"))
	assert.True(t, isReceived())
	assert.Equal(t, codes.OK, confirm("build-1"), "a repeat after a lost reply")

	_, done, ok := s.checkpointRead("build-1")
	require.True(t, ok)
	short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.Error(t, checkpoint.Release(short))
	assert.Zero(t, released.Load(), "the files stay while a read runs")
	_, _, ok = s.checkpointRead("build-1")
	assert.False(t, ok, "no read starts after the withdrawal")
	done()
	require.NoError(t, checkpoint.Release(t.Context()))
	require.NoError(t, checkpoint.Release(t.Context()))
	assert.EqualValues(t, 1, released.Load())
	assert.NoDirExists(t, filepath.Dir(checkpoint.offer.files.Snapfile.Path()), "the release deletes the checkpoint's files")

	assert.Equal(t, codes.OK, confirm("build-1"), "a repeat after the release")
	_, _, ok = s.checkpointRead("build-1")
	assert.False(t, ok)
}

// parentsHeader is a header that maps one block to each of parents, in
// order, with no Builds entry for any of them.
func parentsHeader(t *testing.T, parents ...uuid.UUID) *header.Header {
	t.Helper()
	blockSize := uint64(header.PageSize)
	mappings := make([]header.BuildMap, 0, len(parents))
	for i, parent := range parents {
		mappings = append(mappings, header.BuildMap{Offset: uint64(i) * blockSize, Length: blockSize, BuildId: parent})
	}
	h, err := header.NewHeader(&header.Metadata{Version: header.MetadataVersionV5, BlockSize: blockSize, Size: uint64(len(parents)) * blockSize, Generation: 1, BuildId: uuid.New()}, mappings)
	require.NoError(t, err)

	return h
}

// durableDevice is a device whose durable header is h.
func durableDevice(t *testing.T, h *header.Header) block.ReadonlyDevice {
	t.Helper()
	durable := utils.NewSetOnce[*header.Header]()
	require.NoError(t, durable.SetValue(h))

	return &admissionRODevice{durable: durable, waiting: make(chan struct{})}
}

// localStorage is storage on the local filesystem, with a function that
// stores data at path in it, as an upload does.
func localStorage(t *testing.T) (storage.StorageProvider, func(path string, data []byte)) {
	t.Helper()
	dir := t.TempDir()
	persistence, err := storage.NewProvider(t.Context(), storage.Spec{Provider: storage.LocalStorageProvider, BasePath: dir})
	require.NoError(t, err)

	return persistence, func(path string, data []byte) {
		assert.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755))
		assert.NoError(t, os.WriteFile(filepath.Join(dir, path), data, 0o600))
	}
}

// watchedStorage calls opened with the path of every object it opens,
// before opening it.
type watchedStorage struct {
	storage.StorageProvider

	opened func(path string)
}

func (s watchedStorage) OpenSeekable(ctx context.Context, path string) (storage.Seekable, error) {
	s.opened(path)

	return s.StorageProvider.OpenSeekable(ctx, path)
}

// compressedPage is the frame table and the data of one zero page,
// compressed as an upload compresses it.
func compressedPage(t *testing.T) (*storage.FrameTable, []byte) {
	t.Helper()
	frames, packed, _, err := storage.CompressBytes(t.Context(), make([]byte, header.PageSize), storage.CompressConfig{
		Enabled: true, Type: storage.CompressionZstd.String(), Level: 2,
		EncoderConcurrency: 1, FrameEncodeWorkers: 1, FrameSizeKB: 256, MinPartSizeMB: 50,
	})
	require.NoError(t, err)

	return frames.Table(), packed
}

// parentUploads is the upload table of a node, over its empty template cache.
func parentUploads(t *testing.T, persistence storage.StorageProvider) (*sandbox.Uploads, *sbxtemplate.Cache) {
	t.Helper()
	cache, err := sbxtemplate.NewCache(cfg.Config{BuilderConfig: cfg.BuilderConfig{
		DefaultCacheDir: t.TempDir(),
		StorageConfig:   storage.Config{TemplateCacheDir: t.TempDir()},
	}}, &featureflags.Client{}, persistence, blockmetrics.Metrics{}, peerclient.NopResolver())
	require.NoError(t, err)
	uploads := sandbox.NewUploads(cache, persistence, peerclient.NopResolver(), nil, nil)
	t.Cleanup(uploads.Stop)

	return uploads, cache
}

// cachedPause caches buildID as a pause on this node does before its upload
// landed, with memfile as its memfile header. It returns the devices that a
// sandbox resumed from it reads, and the upload's finish.
func cachedPause(t *testing.T, cache *sbxtemplate.Cache, buildID uuid.UUID, memfile *header.Header) (block.ReadonlyDevice, block.ReadonlyDevice, func(sbxtemplate.UploadOutcome)) {
	t.Helper()
	memfile.IncompletePendingUpload = true
	memfileHeader, rootfsHeader := utils.NewSetOnce[*header.Header](), utils.NewSetOnce[*header.Header]()
	require.NoError(t, memfileHeader.SetValue(memfile))
	require.NoError(t, rootfsHeader.SetValue(parentsHeader(t, uuid.Nil)))
	dir := t.TempDir()
	finishUpload, err := cache.AddSnapshot(t.Context(), buildID.String(), sbxtemplate.SnapshotLineage{Origin: storage.ObjectOriginPause},
		memfileHeader, rootfsHeader,
		sbxtemplate.NewLocalFileLink(filepath.Join(dir, "snapfile")), sbxtemplate.NewLocalFileLink(filepath.Join(dir, "metadata.json")),
		&build.NoDiff{}, &build.NoDiff{}, nil, nil, time.Time{}, nil)
	require.NoError(t, err)
	tpl, release, ok := cache.LookupPinned(t.Context(), buildID.String())
	require.True(t, ok)
	t.Cleanup(release)
	memfileDevice, err := tpl.Memfile(t.Context())
	require.NoError(t, err)
	rootfsDevice, err := tpl.Rootfs(t.Context())
	require.NoError(t, err)

	return memfileDevice, rootfsDevice, finishUpload
}

// The check asks storage for a parent's data at the object a read of the
// parent would open: where the sandbox's header says, or where the parent's
// own stored header says when the sandbox's header has no entry or a zero
// one that storage contradicts. The source's check, over its devices, finds
// a parent storage holds without the upload table.
func TestDurableParentIsProvedByTheDataAReadWouldOpen(t *testing.T) {
	t.Parallel()
	persistence, store := localStorage(t)
	uploads, _ := parentUploads(t, persistence)
	storeHeader := func(buildID uuid.UUID, version uint64, self *header.BuildData) {
		h, err := header.NewHeader(&header.Metadata{Version: version, BlockSize: header.PageSize, Size: header.PageSize, Generation: 1, BuildId: buildID},
			[]header.BuildMap{{Length: header.PageSize, BuildId: buildID}})
		require.NoError(t, err)
		if self != nil {
			h.SetBuild(buildID, *self)
		}
		data, err := header.SerializeHeader(h)
		require.NoError(t, err)
		store(storage.Paths{BuildID: buildID.String()}.HeaderFile(storage.MemfileName), data)
	}
	frames, packed := compressedPage(t)

	compressed, legacy, headerOnly, missing := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	storeHeader(compressed, header.MetadataVersionV5, &header.BuildData{Size: header.PageSize, FrameData: frames})
	store(storage.Paths{BuildID: compressed.String()}.DataFile(storage.MemfileName, storage.CompressionZstd), packed)
	store(storage.Paths{BuildID: legacy.String()}.DataFile(storage.MemfileName, storage.CompressionNone), make([]byte, header.PageSize))
	storeHeader(headerOnly, 3, nil)

	described := func(parent uuid.UUID, entry header.BuildData) *header.Header {
		h := parentsHeader(t, parent)
		h.SetBuild(parent, entry)

		return h
	}
	for name, tc := range map[string]struct {
		memfile *header.Header
		own     uuid.UUID
		durable bool
	}{
		"no entry, the parent's own header and its compressed data":      {memfile: parentsHeader(t, compressed), durable: true},
		"no entry, a legacy parent with uncompressed data and no header": {memfile: parentsHeader(t, legacy), durable: true},
		"no entry, a header stored before its data":                      {memfile: parentsHeader(t, headerOnly)},
		"no entry, nothing stored":                                       {memfile: parentsHeader(t, missing)},
		"zero entry, uncompressed data":                                  {memfile: described(legacy, header.BuildData{}), durable: true},
		"zero entry written for a compressed parent":                     {memfile: described(compressed, header.BuildData{}), durable: true},
		"zero entry, nothing stored":                                     {memfile: described(missing, header.BuildData{})},
		"an entry for uncompressed data that storage does not hold":      {memfile: described(compressed, header.BuildData{Size: header.PageSize})},
		"the node-local parent the capture folds is not looked for":      {memfile: parentsHeader(t, missing), own: missing, durable: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &Server{persistence: persistence}
			if !tc.durable {
				s.uploads = uploads
			}
			rootfs := parentsHeader(t, uuid.Nil)
			for _, err := range []error{
				s.checkDurableParents(t.Context(), tc.own, tc.memfile, rootfs),
				s.awaitDurableParents(t.Context(), tc.own, durableDevice(t, tc.memfile), durableDevice(t, rootfs)),
			} {
				if tc.durable {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, errLayerNotDurable)
				}
			}
		})
	}
}

// A capture right after a resume on the node that paused the parent finds
// the parent's upload still running. The check waits for that upload, then
// checks every parent at the object named by the header the upload swapped
// in. Before the wait, the header named the parent's data uncompressed. The
// upload stores it compressed.
func TestDurableParentWaitsForAnUploadOnThisNode(t *testing.T) {
	t.Parallel()
	errUpload := errors.New("upload failed")
	frames, packed := compressedPage(t)
	for name, tc := range map[string]struct {
		// grandparent is the grandparent's entry in the header the upload
		// swaps in. The header before it names the stored uncompressed data.
		grandparent header.BuildData
		// failUpload and cancelWait end the wait that way instead.
		failUpload, cancelWait bool
		// cancelOnRecheck cancels the check as it probes the uploaded data.
		cancelOnRecheck bool
		wantErr         error
	}{
		"the upload stores the data the swapped header names":          {},
		"the swapped header names a grandparent storage does not hold": {grandparent: header.BuildData{Size: header.PageSize, FrameData: frames}, wantErr: errLayerNotDurable},
		"the upload fails":                           {failUpload: true, wantErr: errUpload},
		"the check is cancelled while it waits":      {cancelWait: true, wantErr: context.Canceled},
		"the upload lands as the check is cancelled": {cancelOnRecheck: true, wantErr: context.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			persistence, store := localStorage(t)
			uploads, cache := parentUploads(t, persistence)
			parent, grandparent := uuid.New(), uuid.New()
			store(storage.Paths{BuildID: grandparent.String()}.DataFile(storage.MemfileName, storage.CompressionNone), make([]byte, header.PageSize))
			stale := storage.Paths{BuildID: parent.String()}.DataFile(storage.MemfileName, storage.CompressionNone)
			uploaded := storage.Paths{BuildID: parent.String()}.DataFile(storage.MemfileName, storage.CompressionZstd)

			paused := parentsHeader(t, parent, grandparent)
			paused.Builds = map[uuid.UUID]header.BuildData{parent: {Size: header.PageSize}}
			memfile, rootfs, _ := cachedPause(t, cache, parent, paused)
			future, err := uploads.Start(parent)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			missing := make(chan struct{})
			var once sync.Once
			var rechecked atomic.Bool
			s := &Server{uploads: uploads, persistence: watchedStorage{StorageProvider: persistence, opened: func(path string) {
				switch path {
				case stale:
					once.Do(func() { close(missing) })
				case uploaded:
					rechecked.Store(true)
					if tc.cancelOnRecheck {
						cancel()
					}
				}
			}}}
			result := make(chan error, 1)
			go func() { result <- s.awaitDurableParents(ctx, uuid.Nil, memfile, rootfs) }()

			<-missing
			switch {
			case tc.failUpload:
				require.NoError(t, future.SetError(errUpload))
			case tc.cancelWait:
				cancel()
			default:
				// As Upload.publish and Upload.Finish do: the data, then the
				// header that names it, then the future.
				store(uploaded, packed)
				published := *paused
				published.IncompletePendingUpload = false
				published.Builds = map[uuid.UUID]header.BuildData{parent: {Size: header.PageSize, FrameData: frames}, grandparent: tc.grandparent}
				memfile.SwapHeader(&published)
				require.NoError(t, future.SetError(nil))
			}
			err = <-result
			switch {
			case tc.wantErr == nil:
				require.NoError(t, err)
				assert.True(t, rechecked.Load(), "the parent is found at the object the swapped header names")
			case errors.Is(tc.wantErr, errLayerNotDurable):
				require.ErrorIs(t, err, errLayerNotDurable)
				require.ErrorContains(t, err, grandparent.String())
			default:
				require.ErrorIs(t, err, tc.wantErr)
				require.NotErrorIs(t, err, errLayerNotDurable)
			}
		})
	}
}

func TestDurableParentMissingAfterLocalUpload(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		persistence, _ := localStorage(t)
		uploads, cache := parentUploads(t, persistence)
		// Stop only ends an already running upload-table sweeper.
		synctest.Wait()
		parent := uuid.New()
		paused := parentsHeader(t, parent)
		memfile, rootfs, _ := cachedPause(t, cache, parent, paused)
		future, err := uploads.Start(parent)
		require.NoError(t, err)

		published := *paused
		published.IncompletePendingUpload = false
		published.Builds = map[uuid.UUID]header.BuildData{parent: {Size: header.PageSize}}
		memfile.SwapHeader(&published)
		require.NoError(t, future.SetError(nil))

		start := time.Now()
		err = (&Server{uploads: uploads, persistence: persistence}).awaitDurableParents(t.Context(), uuid.Nil, memfile, rootfs)
		require.ErrorIs(t, err, errLayerNotDurable)
		require.ErrorContains(t, err, parent.String())
		assert.Zero(t, time.Since(start), "a completed local upload with missing data does not poll")
	})
}

// A peer's upload can store a parent's header before its data. The check
// waits for the header through the upload table, then probes the data again
// until storage holds it, and admits nothing on the header alone. A parent
// that no upload this node knows of will store fails at once, without a poll,
// as does a locally failed upload whose future expired.
func TestDurableParentWaitsForAPeersUpload(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		// peerUploads caches the parent with the header a peer served before
		// its upload landed. storesData has the peer store the data after
		// the check found only the header. failedHere caches the parent as
		// a pause on this node whose upload failed, with no upload future.
		peerUploads, storesData, failedHere bool
		wantErr                             error
	}{
		"the peer stores the header, then the data":     {peerUploads: true, storesData: true},
		"the peer stores only the header":               {peerUploads: true, wantErr: context.DeadlineExceeded},
		"no upload this node knows of":                  {wantErr: errLayerNotDurable},
		"the upload here failed and its future expired": {failedHere: true, wantErr: errLayerNotDurable},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				persistence, store := localStorage(t)
				uploads, cache := parentUploads(t, persistence)
				// Let the upload table's sweeper start: its Stop ends only a
				// sweeper already running, and the bubble waits for it.
				synctest.Wait()
				parent := uuid.New()
				paths := storage.Paths{BuildID: parent.String()}
				data := paths.DataFile(storage.MemfileName, storage.CompressionNone)
				stored, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: header.PageSize, Size: header.PageSize, Generation: 1, BuildId: parent},
					[]header.BuildMap{{Length: header.PageSize, BuildId: parent}})
				require.NoError(t, err)
				storedHeader, err := header.SerializeHeader(stored)
				require.NoError(t, err)

				memfile, rootfs := durableDevice(t, parentsHeader(t, parent)), durableDevice(t, parentsHeader(t, uuid.Nil))
				if tc.peerUploads || tc.failedHere {
					var finishUpload func(sbxtemplate.UploadOutcome)
					memfile, rootfs, finishUpload = cachedPause(t, cache, parent, parentsHeader(t, parent))
					if tc.failedHere {
						finishUpload(sbxtemplate.UploadFailed)
					}
				}
				// The probes of one round run before the next round starts.
				var headerStoredAt time.Time
				s := &Server{uploads: uploads, persistence: watchedStorage{StorageProvider: persistence, opened: func(path string) {
					if path != data || !tc.peerUploads {
						return
					}
					switch {
					case headerStoredAt.IsZero():
						store(paths.HeaderFile(storage.MemfileName), storedHeader)
						headerStoredAt = time.Now()
					case tc.storesData && time.Since(headerStoredAt) > 0:
						store(data, make([]byte, header.PageSize))
					}
				}}}

				start := time.Now()
				err = s.awaitDurableParents(t.Context(), uuid.Nil, memfile, rootfs)
				switch {
				case tc.wantErr == nil:
					require.NoError(t, err)
					assert.Positive(t, time.Since(start), "the data is probed again after the header is found")
				case errors.Is(tc.wantErr, errLayerNotDurable):
					require.ErrorIs(t, err, errLayerNotDurable)
					assert.Zero(t, time.Since(start), "no poll for a parent no upload will store")
				default:
					require.ErrorIs(t, err, tc.wantErr)
					require.NotErrorIs(t, err, errLayerNotDurable)
				}
			})
		})
	}
}

// A check storage could not answer is the check's own failure, not a layer
// storage does not hold.
func TestDurableParentCheckThatCouldNotRun(t *testing.T) {
	t.Parallel()
	errStorage := errors.New("storage: 503 service unavailable")
	persistence := storage.NewMockStorageProvider(t)
	persistence.EXPECT().OpenSeekable(mock.Anything, mock.Anything).Return(nil, errStorage)
	s := &Server{persistence: persistence}
	parent := uuid.New()
	described := parentsHeader(t, parent)
	described.Builds = map[uuid.UUID]header.BuildData{parent: {}}

	rootfs := parentsHeader(t, uuid.Nil)
	for _, err := range []error{
		s.checkDurableParents(t.Context(), uuid.Nil, described, rootfs),
		s.awaitDurableParents(t.Context(), uuid.Nil, durableDevice(t, described), durableDevice(t, rootfs)),
	} {
		require.ErrorIs(t, err, errStorage)
		require.NotErrorIs(t, err, errLayerNotDurable)
	}
}

// A post-copy target checks the parents while the source is frozen: the
// first parent storage does not hold fails the check at once, and cancels
// the probes of the others.
func TestDurableParentCheckFailsAtTheFirstMissingParent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		missing, slow := uuid.New(), uuid.New()
		data := func(buildID uuid.UUID) string {
			return storage.Paths{BuildID: buildID.String()}.DataFile(storage.MemfileName, storage.CompressionNone)
		}
		object := func(size func(context.Context) (int64, error)) storage.Seekable {
			o := storage.NewMockSeekable(t)
			o.EXPECT().Size(mock.Anything).RunAndReturn(size)

			return o
		}
		inFlight := make(chan struct{})
		var slowErr error
		persistence := storage.NewMockStorageProvider(t)
		persistence.EXPECT().OpenSeekable(mock.Anything, data(slow)).Return(object(func(ctx context.Context) (int64, error) {
			close(inFlight)
			<-ctx.Done()
			slowErr = ctx.Err()

			return 0, slowErr
		}), nil)
		persistence.EXPECT().OpenSeekable(mock.Anything, data(missing)).Return(object(func(context.Context) (int64, error) {
			<-inFlight

			return 0, storage.ErrObjectNotExist
		}), nil)
		memfile := parentsHeader(t, missing, slow)
		memfile.Builds = map[uuid.UUID]header.BuildData{missing: {Size: header.PageSize}, slow: {Size: header.PageSize}}

		start := time.Now()
		err := (&Server{persistence: persistence}).checkDurableParents(t.Context(), uuid.Nil, memfile, parentsHeader(t, uuid.Nil))
		require.ErrorIs(t, err, errLayerNotDurable)
		require.ErrorIs(t, slowErr, context.Canceled)
		assert.Zero(t, time.Since(start), "the check does not wait for its deadline")
	})
}

// A capture whose checkpoint would refer to a parent that storage does not
// hold, and that no upload will store, is refused before the guest pauses,
// and the guest keeps running.
func TestCapturePostCopyRefusesAParentStorageDoesNotHold(t *testing.T) {
	t.Parallel()
	errUpload := errors.New("upload failed")
	for name, tc := range map[string]struct {
		slot         int
		failedUpload bool
		wantErr      error
	}{
		"no upload stores the parent": {slot: 95, wantErr: errLayerNotDurable},
		"the parent's upload failed":  {slot: 96, failedUpload: true, wantErr: errUpload},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			persistence, _ := localStorage(t)
			s := admissionTestServer(t, new(-1))
			s.persistence = persistence
			s.uploads, _ = parentUploads(t, persistence)
			parentID := uuid.New()
			if tc.failedUpload {
				future, err := s.uploads.Start(parentID)
				require.NoError(t, err)
				require.NoError(t, future.SetError(errUpload))
			}

			durable := utils.NewSetOnce[*header.Header]()
			require.NoError(t, durable.SetValue(parentsHeader(t, parentID)))
			rootfs, err := block.NewEmpty(header.PageSize, header.PageSize, uuid.New())
			require.NoError(t, err)
			// Only what the checks before the pause read: a capture that went on
			// would ask the template for more and fail the mock.
			parent := templatemocks.NewMockTemplate(t)
			parent.EXPECT().Memfile(mock.Anything).Return(&admissionRODevice{durable: durable, waiting: make(chan struct{})}, nil)
			parent.EXPECT().Rootfs(mock.Anything).Return(rootfs, nil)

			const id = "sbx-capture-parent"
			sbx := admissionTestSandbox(t, id, tc.slot, utils.NewSetOnce[*header.Header]())
			sbx.Template = parent
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
			_, err = s.sandboxFactory.Sandboxes.BeginMigration(id, sbx.LifecycleID)
			require.NoError(t, err)

			_, err = s.CapturePostCopy(t.Context(), sbx, uuid.NewString())
			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorIs(t, err, ErrCaptureGuestRunning)
		})
	}
}
