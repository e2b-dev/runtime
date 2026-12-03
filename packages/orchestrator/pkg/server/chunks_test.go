//go:build linux

package server

import (
	"bytes"
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerserver"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	orchestratormocks "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator/mocks"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// chunkStream is the server stream of a chunk RPC in test t, keeping the
// bytes sent.
type chunkStream[T interface{ GetData() []byte }] struct {
	grpc.ServerStream

	t    *testing.T
	data []byte
}

func (s *chunkStream[T]) Context() context.Context { return s.t.Context() }

func (s *chunkStream[T]) Send(response T) error {
	s.data = append(s.data, response.GetData()...)

	return nil
}

// payloadDiff is a checkpoint payload of the bytes it holds.
type payloadDiff struct {
	build.NoDiff

	data []byte
}

func (d *payloadDiff) BlockSize() int64 { return header.PageSize }

func (d *payloadDiff) Size(context.Context) (int64, error) { return int64(len(d.data)), nil }

func (d *payloadDiff) ReadAt(_ context.Context, p []byte, off int64, _ *storage.FrameTable) (int, error) {
	return copy(p, d.data[off:]), nil
}

func TestReadAtBuildSeekable_RejectsNegativeRange(t *testing.T) {
	t.Parallel()

	stream := orchestratormocks.NewMockChunkService_ReadAtBuildSeekableServer(t)
	stream.EXPECT().Context().Return(t.Context())

	s := &Server{}
	err := s.ReadAtBuildSeekable(&orchestrator.ReadAtBuildSeekableRequest{
		BuildId: "build-1",
		Name:    "memfile",
		Offset:  -1,
		Length:  1,
	}, stream)
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok)
	require.Equal(t, codes.InvalidArgument, st.Code())
}

// Every chunk RPC answers for a held checkpoint from the checkpoint's own
// files. The server here has no template cache to answer from instead.
func TestCheckpointIsServedByItsBuild(t *testing.T) {
	t.Parallel()
	s, checkpoint, _ := checkpointServer(t)
	s.featureFlags, s.checkpointBandwidth = admissionFlagClient(t, nil), newCheckpointBandwidth()
	disk := bytes.Repeat([]byte("disk"), peerserver.CheckpointPayloadMessageSize/2)
	checkpoint.offer.files.Rootfs = &payloadDiff{data: disk}

	response, err := s.GetBuildFileSize(t.Context(), &orchestrator.GetBuildFileSizeRequest{BuildId: "build-1", Name: storage.MemfileName})
	require.NoError(t, err)
	assert.Nil(t, response.GetAvailability(), "a held checkpoint never answers with an availability flag")
	assert.Zero(t, response.GetTotalSize(), "an empty payload has size 0")

	exists, err := s.GetBuildFileExists(t.Context(), &orchestrator.GetBuildFileExistsRequest{BuildId: "build-1", Name: storage.SnapfileName})
	require.NoError(t, err)
	assert.Nil(t, exists.GetAvailability())

	ranges := &chunkStream[*orchestrator.ReadAtBuildSeekableResponse]{t: t}
	require.NoError(t, s.ReadAtBuildSeekable(&orchestrator.ReadAtBuildSeekableRequest{
		BuildId: "build-1", Name: storage.RootfsName, Offset: header.PageSize, Length: int64(len(disk)) - header.PageSize,
	}, ranges))
	assert.Equal(t, disk[header.PageSize:], ranges.data, "a range spanning two messages")

	blob := &chunkStream[*orchestrator.GetBuildBlobResponse]{t: t}
	require.NoError(t, s.GetBuildBlob(&orchestrator.GetBuildBlobRequest{BuildId: "build-1", Name: storage.SnapfileName}, blob))
	assert.Equal(t, "vm state", string(blob.data))

	_, _, ok := s.checkpointRead("build-2")
	assert.False(t, ok, "another build is a read of the template cache")
}

// A checkpoint's blobs count against the same budget as its payload ranges.
func TestCheckpointBlobsShareTheBandwidth(t *testing.T) {
	t.Parallel()
	data := ldtestdata.DataSource()
	data.Update(data.Flag(featureflags.MigrationCheckpointTransferMiBps.Key()).ValueForAll(ldvalue.Int(1)))
	flags, err := featureflags.NewClientWithDatasource(data)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(t.Context()) })
	synctest.Test(t, func(t *testing.T) {
		s, checkpoint, _ := checkpointServer(t)
		s.featureFlags = flags
		s.checkpointBandwidth = newCheckpointBandwidth()
		require.NoError(t, os.WriteFile(checkpoint.offer.files.Snapfile.Path(), make([]byte, 2*checkpointSendQuantum), 0o600))

		stream := &chunkStream[*orchestrator.GetBuildBlobResponse]{t: t}
		start := time.Now()
		require.NoError(t, s.GetBuildBlob(&orchestrator.GetBuildBlobRequest{BuildId: "build-1", Name: storage.SnapfileName}, stream))
		assert.Equal(t, time.Second/16, time.Since(start), "the second quantum waits for the budget")
		assert.Len(t, stream.data, 2*checkpointSendQuantum)
	})
}

func TestCheckpointStreamsShareBurstCredit(t *testing.T) {
	t.Parallel()
	data := ldtestdata.DataSource()
	data.Update(data.Flag(featureflags.MigrationCheckpointTransferMiBps.Key()).ValueForAll(ldvalue.Int(1)))
	data.Update(data.Flag(featureflags.MigrationCheckpointTransferBurstKiB.Key()).ValueForAll(ldvalue.Int(256)))
	data.Update(data.Flag(featureflags.MigrationCheckpointTransferDemandReserveKiB.Key()).ValueForAll(ldvalue.Int(128)))
	flags, err := featureflags.NewClientWithDatasource(data)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(t.Context()) })

	synctest.Test(t, func(t *testing.T) {
		s := &Server{featureFlags: flags, checkpointBandwidth: newCheckpointBandwidth()}
		send := func(data []byte) error {
			assert.Len(t, data, checkpointSendQuantum)

			return nil
		}
		background := s.checkpointSender(t.Context(), storage.RootfsName, true, send)
		time.Sleep(time.Second)
		start := time.Now()
		payload := make([]byte, 2*checkpointSendQuantum)
		require.NoError(t, background.Send(payload))
		done := make(chan error, 1)
		go func() { done <- background.Send(payload[:checkpointSendQuantum]) }()
		synctest.Wait()
		require.Empty(t, done, "the remaining two grants are reserved for demand")
		demand := s.checkpointSender(t.Context(), storage.MemfileName, false, send)
		require.NoError(t, demand.Send(payload))
		assert.Equal(t, time.Duration(0), time.Since(start), "demand can use its saved credit immediately")

		next := s.checkpointSender(t.Context(), storage.MemfileName, false, send)
		require.NoError(t, next.Send(payload[:checkpointSendQuantum]))
		assert.Equal(t, time.Second/16, time.Since(start), "opening a stream does not refill the bucket")
		require.NoError(t, <-done)
		assert.Equal(t, 4*time.Second/16, time.Since(start), "the lone background stream earns the reserve and its next grant")
	})
}
