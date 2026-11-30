//go:build linux

package server

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerserver"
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
