package peerclient

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// fakePeer is the peer that holds build-1, seen through its client. Each
// stream it opens follows the next entry of streams, and sends what was
// asked once they ran out. Its payload is the memfile and every blob. As
// a real client, it opens no range stream for a call that already ended.
type fakePeer struct {
	orchestrator.ChunkServiceClient

	payload []byte
	streams []fakeStream
	// sizeHangs is how many size calls get no answer before one does.
	sizeHangs int
	ranges    []*orchestrator.ReadAtBuildSeekableRequest
	blobs     int
}

// fakeStream shapes one stream. With err or hang it sends cut of the bytes
// asked and then ends with err, or never. Otherwise it sends them all, and
// extra after them. useStore answers with a routing flag instead, and slow
// is the pause before every message but the first.
type fakeStream struct {
	cut      int
	err      error
	hang     bool
	extra    []byte
	useStore bool
	slow     time.Duration
}

// open returns the messages of the next stream, one a call.
func (p *fakePeer) open(ctx context.Context, asked []byte) func() ([]byte, *orchestrator.PeerAvailability, error) {
	var shape fakeStream
	if len(p.streams) > 0 {
		shape, p.streams = p.streams[0], p.streams[1:]
	}
	var routing *orchestrator.PeerAvailability
	end := io.EOF
	switch {
	case shape.useStore:
		asked, routing = nil, &orchestrator.PeerAvailability{UseStorage: true}
	case shape.hang:
		asked, end = asked[:shape.cut], nil
	case shape.err != nil:
		asked, end = asked[:shape.cut], shape.err
	default:
		asked = append(bytes.Clone(asked), shape.extra...)
	}
	canceled := func() error { return status.FromContextError(ctx.Err()).Err() }
	sent := 0

	return func() ([]byte, *orchestrator.PeerAvailability, error) {
		if flag := routing; flag != nil {
			routing = nil

			return nil, flag, nil
		}
		if sent > 0 && shape.slow > 0 {
			select {
			case <-time.After(shape.slow):
			case <-ctx.Done():
				return nil, nil, canceled()
			}
		}
		if sent == len(asked) && end == nil {
			<-ctx.Done()

			return nil, nil, canceled()
		}
		if sent == len(asked) {
			return nil, nil, end
		}
		n := min(len(asked)-sent, 1000)
		sent += n

		return asked[sent-n : sent], nil, nil
	}
}

// fakeRecv is the client side of a stream of messages M.
type fakeRecv[M any] struct {
	grpc.ClientStream

	next    func() ([]byte, *orchestrator.PeerAvailability, error)
	message func([]byte, *orchestrator.PeerAvailability) *M
}

func (s fakeRecv[M]) Recv() (*M, error) {
	data, routing, err := s.next()
	if err != nil {
		return nil, err
	}

	return s.message(data, routing), nil
}

func (p *fakePeer) ReadAtBuildSeekable(ctx context.Context, req *orchestrator.ReadAtBuildSeekableRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[orchestrator.ReadAtBuildSeekableResponse], error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	p.ranges = append(p.ranges, req)
	if req.GetName() != storage.MemfileName {
		return nil, status.Error(codes.InvalidArgument, "unknown file")
	}

	return fakeRecv[orchestrator.ReadAtBuildSeekableResponse]{
		next: p.open(ctx, p.payload[req.GetOffset():req.GetOffset()+req.GetLength()]),
		message: func(data []byte, routing *orchestrator.PeerAvailability) *orchestrator.ReadAtBuildSeekableResponse {
			return &orchestrator.ReadAtBuildSeekableResponse{Data: data, Availability: routing}
		},
	}, nil
}

func (p *fakePeer) GetBuildBlob(ctx context.Context, _ *orchestrator.GetBuildBlobRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[orchestrator.GetBuildBlobResponse], error) {
	p.blobs++

	return fakeRecv[orchestrator.GetBuildBlobResponse]{
		next: p.open(ctx, p.payload),
		message: func(data []byte, routing *orchestrator.PeerAvailability) *orchestrator.GetBuildBlobResponse {
			return &orchestrator.GetBuildBlobResponse{Data: data, Availability: routing}
		},
	}, nil
}

func (p *fakePeer) GetBuildFileSize(ctx context.Context, req *orchestrator.GetBuildFileSizeRequest, _ ...grpc.CallOption) (*orchestrator.GetBuildFileSizeResponse, error) {
	if p.sizeHangs > 0 {
		p.sizeHangs--
		<-ctx.Done()

		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if req.GetName() != storage.MemfileName {
		return nil, status.Error(codes.InvalidArgument, "unknown file")
	}

	return &orchestrator.GetBuildFileSizeResponse{TotalSize: int64(len(p.payload))}, nil
}

// checkpointOf returns a provider of build-1 read from peer. Its base fails
// on any call: a checkpoint read never falls back to storage.
func checkpointOf(t *testing.T, peer *fakePeer) *CheckpointProvider {
	t.Helper()

	return NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1")
}

// readRange reads [off, off+length) of the memfile through the provider as
// the chunker does: io.ReadFull, then Close.
func readRange(ctx context.Context, t *testing.T, provider storage.StorageProvider, off, length int64) ([]byte, error) {
	t.Helper()
	seekable, err := provider.OpenSeekable(ctx, "build-1/memfile")
	require.NoError(t, err)
	reader, source, err := seekable.OpenRangeReader(ctx, off, length, nil)
	assert.Equal(t, storage.SourcePeer, source)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, length)
	_, readErr := io.ReadFull(reader, buf)
	_, closeErr := reader.Close(ctx)
	if readErr != nil {
		return nil, readErr
	}

	return buf, closeErr
}

func checkpointPayload() []byte {
	payload := make([]byte, 1<<20)
	for i := range payload {
		payload[i] = byte(i*7 + i>>8)
	}

	return payload
}

var errPeerUnavailable = status.Error(codes.Unavailable, "connection reset")

func TestCheckpointRangeRead(t *testing.T) {
	t.Parallel()

	const off = 4096
	for name, tc := range map[string]struct {
		streams    []fakeStream
		length     int64
		background bool
		// resumed lists the offsets the reopened streams of a good read
		// asked for. A failed read names its error or its status instead.
		resumed  []int64
		wantErr  error
		wantCode codes.Code
	}{
		"whole stream": {},
		"a broken stream resumes where it stopped": {
			streams: []fakeStream{{cut: 5000, err: errPeerUnavailable}, {cut: 3, err: status.Error(codes.Internal, "read failed")}},
			resumed: []int64{off + 5000, off + 5003},
		},
		"a stream that ends early fails": {
			streams: []fakeStream{{cut: 5000, err: io.EOF}}, wantErr: io.ErrUnexpectedEOF,
		},
		"a stream with no bytes fails": {
			streams: []fakeStream{{err: io.EOF}}, wantErr: io.ErrUnexpectedEOF,
		},
		"an unsuccessful final status fails": {
			streams: []fakeStream{{cut: 32 << 10, err: errPeerUnavailable}}, wantCode: codes.Unavailable,
		},
		"a background segment with an unsuccessful final status fails": {
			streams: []fakeStream{{cut: checkpointBackgroundSegment, err: errPeerUnavailable}}, wantCode: codes.Unavailable,
			length: 2 * checkpointBackgroundSegment, background: true,
		},
		"a permanent error fails": {
			streams: []fakeStream{{cut: 5000, err: status.Error(codes.FailedPrecondition, "checkpoint released")}}, wantCode: codes.FailedPrecondition,
		},
		"bytes past the range fail": {
			streams: []fakeStream{{extra: []byte{1}}}, wantErr: errCheckpointOverrun,
		},
		"a first message past the range fails": {
			streams: []fakeStream{{extra: []byte{1}}}, wantErr: errCheckpointOverrun, length: 500,
		},
		"a message after the last byte fails": {
			streams: []fakeStream{{extra: []byte{1}}}, wantErr: errCheckpointOverrun, length: 1000,
		},
		"a pointer to storage fails": {
			streams: []fakeStream{{useStore: true}}, wantErr: errCheckpointUnavailable,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			peer := &fakePeer{payload: checkpointPayload(), streams: tc.streams}
			length := tc.length
			if length == 0 {
				length = 32 << 10
			}
			ctx := t.Context()
			if tc.background {
				ctx, _ = storage.WithBackgroundRead(ctx)
			}

			got, err := readRange(ctx, t, checkpointOf(t, peer), off, length)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)

				return
			case tc.wantCode != codes.OK:
				require.Equal(t, tc.wantCode, status.Code(err), "%v", err)

				return
			}
			require.NoError(t, err)
			assert.Equal(t, peer.payload[off:off+length], got)
			require.Len(t, peer.ranges, len(tc.resumed)+1)
			for i, resumed := range tc.resumed {
				assert.Equal(t, resumed, peer.ranges[i+1].GetOffset())
				assert.Equal(t, off+length-resumed, peer.ranges[i+1].GetLength(), "a resumed stream asks for the rest only")
			}
			for _, req := range peer.ranges {
				assert.Equal(t, "build-1", req.GetBuildId())
				assert.False(t, req.GetBackground())
			}
		})
	}
}

func TestCheckpointProviderRoutesOnlyItsBuild(t *testing.T) {
	t.Parallel()
	peer := &fakePeer{payload: checkpointPayload()}
	base := storage.NewMockStorageProvider(t)
	base.EXPECT().OpenSeekable(t.Context(), "parent/memfile").Return(nil, storage.ErrObjectNotExist)
	provider := NewCheckpointProvider(t.Context(), base, peer, "build-1")
	_, err := provider.OpenSeekable(t.Context(), "parent/memfile")
	require.ErrorIs(t, err, storage.ErrObjectNotExist, "another build reads through base")

	seekable, err := provider.OpenSeekable(t.Context(), "build-1/memfile.zstd")
	require.NoError(t, err)
	size, err := seekable.Size(t.Context())
	require.NoError(t, err, "the peer is asked for the uncompressed payload")
	assert.Equal(t, int64(len(peer.payload)), size)
}

func TestCheckpointBackgroundRangePromotion(t *testing.T) {
	t.Parallel()
	cut := int64(checkpointBackgroundSegment)
	peer := &fakePeer{payload: checkpointPayload()}
	size := int64(len(peer.payload))
	seekable, err := checkpointOf(t, peer).OpenSeekable(t.Context(), "build-1/memfile")
	require.NoError(t, err)
	background, promote := storage.WithBackgroundRead(t.Context())
	reader, _, err := seekable.OpenRangeReader(background, 0, size, nil)
	require.NoError(t, err)
	data := make([]byte, size)
	_, err = io.ReadFull(reader, data[:cut-4096])
	require.NoError(t, err)
	promote()
	_, err = io.ReadFull(reader, data[cut-4096:])
	require.NoError(t, err)
	_, err = reader.Close(t.Context())
	require.NoError(t, err)
	assert.Equal(t, peer.payload, data)
	require.Len(t, peer.ranges, 2, "the segment under way ends as it began, and one stream reads the rest")
	assert.True(t, peer.ranges[0].GetBackground())
	assert.Zero(t, peer.ranges[0].GetOffset())
	assert.Equal(t, cut, peer.ranges[0].GetLength())
	assert.False(t, peer.ranges[1].GetBackground())
	assert.Equal(t, cut, peer.ranges[1].GetOffset())
	assert.Equal(t, size-cut, peer.ranges[1].GetLength())
}

// The chunker detaches a fetch from the read that started it, so only the
// provider's owner ends a read the sandbox no longer needs.
func TestCheckpointReadEndsWithItsOwner(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		peer := &fakePeer{payload: checkpointPayload(), streams: []fakeStream{{cut: 5000, hang: true}}}
		owner, release := context.WithCancel(t.Context())
		defer release()
		seekable, err := NewCheckpointProvider(owner, storage.NewMockStorageProvider(t), peer, "build-1").
			OpenSeekable(t.Context(), "build-1/memfile")
		require.NoError(t, err)
		reader, _, err := seekable.OpenRangeReader(t.Context(), 0, 32<<10, nil)
		require.NoError(t, err)
		_, err = io.ReadFull(reader, make([]byte, 5000))
		require.NoError(t, err)

		release()
		_, err = reader.Read(make([]byte, 1))
		require.Equal(t, codes.Canceled, status.Code(err), "%v", err)
		_, err = reader.Close(t.Context())
		require.NoError(t, err, "a read that did not take every byte only releases its stream")
		assert.Len(t, peer.ranges, 1, "a read its owner ended is not retried")
	})
}

func TestCheckpointCallThatHangsIsTriedAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		peer := &fakePeer{payload: checkpointPayload(), sizeHangs: 1, streams: []fakeStream{{hang: true}}}
		provider := checkpointOf(t, peer)
		oneRetry := checkpointRetryPolicy.AttemptTimeout + checkpointRetryPolicy.InitialBackoff
		seekable, err := provider.OpenSeekable(t.Context(), "build-1/memfile")
		require.NoError(t, err)

		start := time.Now()
		size, err := seekable.Size(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int64(len(peer.payload)), size)
		assert.Equal(t, oneRetry, time.Since(start))

		start = time.Now()
		got, err := readRange(t.Context(), t, provider, 4096, 8192)
		require.NoError(t, err)
		assert.Equal(t, peer.payload[4096:4096+8192], got)
		assert.Len(t, peer.ranges, 2)
		assert.Equal(t, oneRetry, time.Since(start),
			"the open that hung was given up at the attempt's timeout, and the stream that answered outlived it")
	})
}

func TestCheckpointRetriesEndWithTheReadsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		peer := &fakePeer{payload: checkpointPayload(), streams: slices.Repeat([]fakeStream{{err: errPeerUnavailable}}, 100)}
		ctx, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
		defer cancel()
		_, err := readRange(ctx, t, checkpointOf(t, peer), 0, 4096)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, codes.Unavailable, status.Code(err), "the read's error names what the peer answered")
		assert.Len(t, peer.ranges, 3, "tried at 0, 100 and 300 ms")
	})
}

func TestCheckpointBlob(t *testing.T) {
	t.Parallel()

	slow := checkpointRetryPolicy.AttemptTimeout + time.Second
	for name, tc := range map[string]struct {
		streams []fakeStream
		// calls is how many streams the read opened, and written how many
		// bytes reached the destination.
		calls    int
		written  int
		wantErr  error
		wantCode codes.Code
	}{
		"whole blob": {calls: 1, written: 2000},
		"a stream that fails before any byte is tried again": {
			streams: []fakeStream{{err: errPeerUnavailable}, {err: errPeerUnavailable}}, calls: 3, written: 2000,
		},
		"a stream that breaks after some bytes cannot resume": {
			streams: []fakeStream{{cut: 1000, err: errPeerUnavailable}}, calls: 1, written: 1000, wantCode: codes.Unavailable,
		},
		"a pointer to storage fails": {
			streams: []fakeStream{{useStore: true}}, calls: 1, wantErr: errCheckpointUnavailable,
		},
		// The source's limit paces a stream, so only its open is timed.
		"an open that hangs is tried again, and a slow stream is not": {
			streams: []fakeStream{{hang: true}, {slow: slow}}, calls: 2, written: 2000,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				peer := &fakePeer{payload: checkpointPayload()[:2000], streams: tc.streams}
				blob, err := checkpointOf(t, peer).OpenBlob(t.Context(), "build-1/"+storage.SnapfileName)
				require.NoError(t, err)

				var dst bytes.Buffer
				written, err := blob.WriteTo(t.Context(), &dst)
				switch {
				case tc.wantErr != nil:
					require.ErrorIs(t, err, tc.wantErr)
				case tc.wantCode != codes.OK:
					require.Equal(t, tc.wantCode, status.Code(err), "%v", err)
				default:
					require.NoError(t, err)
				}
				assert.Equal(t, int64(tc.written), written)
				assert.True(t, bytes.Equal(peer.payload[:tc.written], dst.Bytes()))
				assert.Equal(t, tc.calls, peer.blobs)
			})
		})
	}
}

// lookupRegistry answers every lookup with one address or error.
type lookupRegistry struct {
	Registry

	address string
	err     error
}

func (r lookupRegistry) Lookup(context.Context, string) (string, bool, error) {
	return r.address, r.address != "", r.err
}

func TestCheckpointPeerIsTheOneThatRegisteredTheBuild(t *testing.T) {
	t.Parallel()
	redisDown := errors.New("redis is down")
	for name, tc := range map[string]struct {
		registry lookupRegistry
		wantErr  error
	}{
		"another node registered it":  {registry: lookupRegistry{address: "source:5008"}},
		"this node registered it":     {registry: lookupRegistry{address: "self:5008"}, wantErr: errNoCheckpointPeer},
		"no node registered it":       {wantErr: errNoCheckpointPeer},
		"the registry cannot be read": {registry: lookupRegistry{err: redisDown}, wantErr: redisDown},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			resolver := NewResolver(tc.registry, "self:5008", insecure.NewCredentials())
			t.Cleanup(resolver.Close)

			client, err := resolver.Checkpoint(t.Context(), "build-1")
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)

				return
			}
			require.NoError(t, err)
			require.NotNil(t, client)
			peers, ok := resolver.(*peerResolver)
			require.True(t, ok)
			_, dialled := peers.peerConns.Load("source:5008")
			assert.True(t, dialled, "the client reaches the registered address")
		})
	}
}
