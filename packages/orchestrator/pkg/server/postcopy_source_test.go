//go:build linux

package server

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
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
