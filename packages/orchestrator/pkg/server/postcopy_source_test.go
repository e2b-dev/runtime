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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	templatemocks "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/mocks"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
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

// The check asks storage for a parent's data at the object a read of the
// parent would open: where the sandbox's header says, or where the parent's
// own stored header says when the sandbox's header has no entry or a zero
// one that storage contradicts.
func TestDurableParentIsProvedByTheDataAReadWouldOpen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	persistence, err := storage.NewProvider(t.Context(), storage.Spec{Provider: storage.LocalStorageProvider, BasePath: dir})
	require.NoError(t, err)
	s := &Server{persistence: persistence}
	store := func(path string, data []byte) {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, path), data, 0o600))
	}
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
	frames, packed, _, err := storage.CompressBytes(t.Context(), make([]byte, header.PageSize), storage.CompressConfig{
		Enabled: true, Type: storage.CompressionZstd.String(), Level: 2,
		EncoderConcurrency: 1, FrameEncodeWorkers: 1, FrameSizeKB: 256, MinPartSizeMB: 50,
	})
	require.NoError(t, err)

	compressed, legacy, headerOnly, missing := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	storeHeader(compressed, header.MetadataVersionV5, &header.BuildData{Size: header.PageSize, FrameData: frames.Table()})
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
			err := s.checkDurableParents(t.Context(), tc.own, tc.memfile, parentsHeader(t, uuid.Nil))
			if tc.durable {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errLayerNotDurable)
			}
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

	err := s.checkDurableParents(t.Context(), uuid.Nil, described, parentsHeader(t, uuid.Nil))
	require.ErrorIs(t, err, errStorage)
	require.NotErrorIs(t, err, errLayerNotDurable)
}

// A capture whose checkpoint would refer to a parent storage does not hold
// is refused before the guest pauses, and the guest keeps running.
func TestCapturePostCopyRefusesAParentStorageDoesNotHold(t *testing.T) {
	t.Parallel()
	persistence, err := storage.NewProvider(t.Context(), storage.Spec{Provider: storage.LocalStorageProvider, BasePath: t.TempDir()})
	require.NoError(t, err)
	s := admissionTestServer(t, new(-1))
	s.persistence = persistence

	durable := utils.NewSetOnce[*header.Header]()
	require.NoError(t, durable.SetValue(parentsHeader(t, uuid.New())))
	rootfs, err := block.NewEmpty(header.PageSize, header.PageSize, uuid.New())
	require.NoError(t, err)
	// Only what the checks before the pause read: a capture that went on
	// would ask the template for more and fail the mock.
	parent := templatemocks.NewMockTemplate(t)
	parent.EXPECT().Memfile(mock.Anything).Return(&admissionRODevice{durable: durable, waiting: make(chan struct{})}, nil)
	parent.EXPECT().Rootfs(mock.Anything).Return(rootfs, nil)

	const id = "sbx-capture-parent"
	sbx := admissionTestSandbox(t, id, 95, utils.NewSetOnce[*header.Header]())
	sbx.Template = parent
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
	_, err = s.sandboxFactory.Sandboxes.BeginMigration(id, sbx.LifecycleID)
	require.NoError(t, err)

	_, err = s.CapturePostCopy(t.Context(), sbx, uuid.NewString())
	require.ErrorIs(t, err, errLayerNotDurable)
	require.ErrorIs(t, err, ErrCaptureGuestRunning)
}
