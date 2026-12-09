package peerclient

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"slices"
	"sync"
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
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// fakePeer is the peer that holds a checkpoint, seen through its client.
// Each stream it opens follows the next entry of streams, and sends what was
// asked once they ran out. Its payload is the memfile, the rootfs and every
// blob. As a real client, it opens no range stream for a call that already
// ended.
type fakePeer struct {
	orchestrator.ChunkServiceClient

	payload []byte
	streams []fakeStream
	// sizeHangs is how many size calls get no answer before one does.
	sizeHangs int
	// rangesMu orders the requests of concurrent reads.
	rangesMu sync.Mutex
	ranges   []*orchestrator.ReadAtBuildSeekableRequest
	// rangeDone close as the range streams end, in ranges' order, and
	// beforeRange runs as each range stream opens.
	rangeDone   []<-chan struct{}
	beforeRange func()
	blobs       int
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
	if p.beforeRange != nil {
		p.beforeRange()
	}
	p.rangesMu.Lock()
	p.ranges = append(p.ranges, req)
	p.rangeDone = append(p.rangeDone, ctx.Done())
	p.rangesMu.Unlock()
	if req.GetName() != storage.MemfileName && req.GetName() != storage.RootfsName {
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

// pacedAt is a node's bandwidth of bytesPerSecond.
func pacedAt(bytesPerSecond int) *CheckpointBandwidth {
	bandwidth := NewCheckpointBandwidth()
	bandwidth.SetBytesPerSecond(bytesPerSecond)

	return bandwidth
}

// checkpointOf returns an unpaced provider of build-1 read from peer. Its
// base fails on any call: a checkpoint read never falls back to storage.
func checkpointOf(t *testing.T, peer *fakePeer) *CheckpointProvider {
	t.Helper()

	return NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1", nil)
}

// readRange reads [off, off+length) of the payload at path through the
// provider as the chunker does: io.ReadFull, then Close.
func readRange(ctx context.Context, t *testing.T, provider storage.StorageProvider, path string, off, length int64) ([]byte, error) {
	t.Helper()
	seekable, err := provider.OpenSeekable(ctx, path)
	require.NoError(t, err)
	buf, source, err := readSeekable(ctx, seekable, off, length)
	assert.Equal(t, storage.SourcePeer, source)

	return buf, err
}

// readSeekable reads [off, off+length) of seekable as readRange does.
func readSeekable(ctx context.Context, seekable storage.Seekable, off, length int64) ([]byte, storage.Source, error) {
	reader, source, err := seekable.OpenRangeReader(ctx, off, length, nil)
	if err != nil {
		return nil, source, err
	}
	buf := make([]byte, length)
	_, readErr := io.ReadFull(reader, buf)
	_, closeErr := reader.Close(ctx)
	if readErr != nil {
		return nil, source, readErr
	}

	return buf, source, closeErr
}

func checkpointPayload() []byte {
	payload := make([]byte, 1<<20)
	for i := range payload {
		payload[i] = byte(i*7 + i>>8)
	}

	return payload
}

var errPeerUnavailable = status.Error(codes.Unavailable, "connection reset")

const memfilePath = "build-1/" + storage.MemfileName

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
			streams: []fakeStream{{cut: checkpointSegment, err: errPeerUnavailable}}, wantCode: codes.Unavailable,
			length: 2 * checkpointSegment, background: true,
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

			got, err := readRange(ctx, t, checkpointOf(t, peer), memfilePath, off, length)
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
	provider := NewCheckpointProvider(t.Context(), base, peer, "build-1", nil)
	_, err := provider.OpenSeekable(t.Context(), "parent/memfile")
	require.ErrorIs(t, err, storage.ErrObjectNotExist, "another build reads through base")

	seekable, err := provider.OpenSeekable(t.Context(), "build-1/memfile.zstd")
	require.NoError(t, err)
	size, err := seekable.Size(t.Context())
	require.NoError(t, err, "the peer is asked for the uncompressed payload")
	assert.Equal(t, int64(len(peer.payload)), size)
}

// A guest that joins a background read gets its priority with the next
// stream, which reads the rest of the range from the first byte not yet
// delivered. A segment's stream ends as it began. A hugepage memfile page's
// stream is given up after the message already received, before the next
// stream opens. That stream is retried from the same byte, and paced if the
// receive budget began pacing meanwhile.
func TestCheckpointBackgroundRangePromotion(t *testing.T) {
	t.Parallel()
	const page = header.HugepageSize
	type request struct {
		offset, length int64
		background     bool
	}
	// The peer sends 1000-byte messages, so when the guest joins a page,
	// 500 bytes of the fifth message are received and not yet read.
	bgPage, rest := request{0, page, true}, request{5000, page - 5000, false}
	var pacedRest []request
	for off := int64(5000); off < page; off += checkpointSegment {
		pacedRest = append(pacedRest, request{off, min(checkpointSegment, page-off), false})
	}
	for name, tc := range map[string]struct {
		hugepages      bool
		length, before int64
		streams        []fakeStream
		paceOnPromote  bool
		want           []request
	}{
		"a segment": {
			length: 1 << 20, before: checkpointSegment - 4096,
			want: []request{{0, checkpointSegment, true}, {checkpointSegment, 1<<20 - checkpointSegment, false}},
		},
		"a hugepage memfile page": {
			hugepages: true, length: page, before: 4500, want: []request{bgPage, rest},
		},
		"a hugepage memfile page whose first demand stream fails": {
			hugepages: true, length: page, before: 4500, streams: []fakeStream{{}, {err: errPeerUnavailable}},
			want: []request{bgPage, rest, rest},
		},
		"a hugepage memfile page paced after it began": {
			hugepages: true, length: page, before: 4500, paceOnPromote: true,
			want: append([]request{bgPage}, pacedRest...),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ended := func(done <-chan struct{}) bool {
				select {
				case <-done:
					return true
				default:
					return false
				}
			}
			peer := &fakePeer{payload: bytes.Repeat(checkpointPayload(), 4), streams: tc.streams}
			bandwidth := NewCheckpointBandwidth()
			provider := NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1", bandwidth)
			if tc.hugepages {
				provider.UseHugepageMemfile()
			}
			seekable, err := provider.OpenSeekable(t.Context(), memfilePath)
			require.NoError(t, err)
			background, promote := storage.WithBackgroundRead(t.Context())
			reader, _, err := seekable.OpenRangeReader(background, 0, tc.length, nil)
			require.NoError(t, err)
			data := make([]byte, tc.length)
			_, err = io.ReadFull(reader, data[:tc.before])
			require.NoError(t, err)
			promote()
			if tc.paceOnPromote {
				bandwidth.SetBytesPerSecond(1 << 40)
			}
			if tc.hugepages {
				peer.beforeRange = func() {
					assert.True(t, ended(peer.rangeDone[0]), "the background stream ends before the next opens")
				}
			}
			_, err = io.ReadFull(reader, data[tc.before:])
			require.NoError(t, err)
			require.Len(t, peer.rangeDone, len(tc.want))
			assert.True(t, ended(peer.rangeDone[0]), "the background stream was given up")
			assert.False(t, ended(peer.rangeDone[len(tc.want)-1]))
			_, err = reader.Close(t.Context())
			require.NoError(t, err)
			assert.Equal(t, peer.payload[:tc.length], data)
			var asked []request
			for _, req := range peer.ranges {
				asked = append(asked, request{req.GetOffset(), req.GetLength(), req.GetBackground()})
			}
			assert.Equal(t, tc.want, asked)
		})
	}
}

// A paced read asks for one segment at a time, so one grant of the budget
// covers each request, and a broken stream resumes at the first missing
// byte. An unpaced background read asks for one segment at a time too,
// except for a hugepage memfile, which it asks for a page at a time: the
// chunker fetches such a memfile a page at a time, so one stream serves each.
func TestCheckpointRangeSegments(t *testing.T) {
	t.Parallel()

	const page = header.HugepageSize
	type request struct{ offset, length int64 }
	segments := []request{{4096, 262144}, {266240, 262144}, {528384, 90112}}
	for name, tc := range map[string]struct {
		unpaced, background, hugepages bool
		path                           string
		off, length                    int64
		streams                        []fakeStream
		want                           []request
	}{
		"one segment per request": {want: segments},
		"a broken stream resumes for one segment": {
			streams: []fakeStream{{cut: 5000, err: errPeerUnavailable}},
			want:    []request{{4096, 262144}, {9096, 262144}, {271240, 262144}, {533384, 85112}},
		},
		"a background page of a hugepage memfile takes one stream": {
			unpaced: true, background: true, hugepages: true, off: page, length: page, want: []request{{page, page}},
		},
		"a longer background read of a hugepage memfile asks for a page at a time": {
			unpaced: true, background: true, hugepages: true, off: 4096, length: 3 << 20,
			want: []request{{4096, page}, {4096 + page, 1 << 20}},
		},
		"a paced background read of a hugepage memfile keeps its segments": {
			background: true, hugepages: true, want: segments,
		},
		"a background read of a memfile with small pages keeps its segments": {
			unpaced: true, background: true, want: segments,
		},
		"a background read of the rootfs keeps its segments": {
			unpaced: true, background: true, hugepages: true, path: "build-1/" + storage.RootfsName, want: segments,
		},
		"a demand read of a hugepage memfile takes one stream": {
			unpaced: true, hugepages: true, want: []request{{4096, 600 << 10}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			peer := &fakePeer{payload: bytes.Repeat(checkpointPayload(), 4), streams: tc.streams}
			bandwidth := pacedAt(1 << 40)
			if tc.unpaced {
				bandwidth = nil
			}
			provider := NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1", bandwidth)
			if tc.hugepages {
				provider.UseHugepageMemfile()
			}
			path, off, length := cmp.Or(tc.path, memfilePath), cmp.Or(tc.off, 4096), cmp.Or(tc.length, 600<<10)
			ctx := t.Context()
			if tc.background {
				ctx, _ = storage.WithBackgroundRead(ctx)
			}

			got, err := readRange(ctx, t, provider, path, off, length)
			require.NoError(t, err)
			assert.Equal(t, peer.payload[off:off+length], got)
			var asked []request
			for _, req := range peer.ranges {
				asked = append(asked, request{req.GetOffset(), req.GetLength()})
				assert.Equal(t, tc.background, req.GetBackground())
			}
			assert.Equal(t, tc.want, asked)
		})
	}
}

// Every checkpoint range a node receives shares one budget, whatever its
// peer, build or payload, and is charged before its stream opens.
func TestCheckpointRangesShareTheNodesBandwidth(t *testing.T) {
	t.Parallel()

	memfile, rootfs := storage.MemfileName, storage.RootfsName
	// Like a chunk fetch's timeout, longer than one attempt and shorter
	// than the retry budget.
	const readTimeout = 50 * time.Second
	for name, tc := range map[string]struct {
		// drained is the payload of build-1 whose first segment took the
		// whole burst, if any, and read the payload of build-2 read next.
		drained, read  string
		bytesPerSecond int
		length         int64
		streams        []fakeStream
		ownerEnded     bool
		// opened is how many streams the read of build-2 opened, and a
		// failed read ends after its wait for the budget ended.
		opened  int
		wantErr error
		ended   time.Duration
	}{
		"a disk range waits for a memory range of another peer": {
			drained: memfile, read: rootfs, bytesPerSecond: 1, length: 4096, wantErr: context.DeadlineExceeded, ended: readTimeout,
		},
		"a read whose owner ended opens no stream, with the budget to spare": {
			read: memfile, bytesPerSecond: 1 << 40, length: 4096, ownerEnded: true, wantErr: context.Canceled,
		},
		"a resumed stream is charged again": {
			read: memfile, bytesPerSecond: 1, length: 200 << 10, opened: 1, wantErr: context.DeadlineExceeded, ended: readTimeout,
			streams: []fakeStream{{cut: 5000, err: errPeerUnavailable}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				bandwidth := pacedAt(tc.bytesPerSecond)
				if tc.drained != "" {
					drained := NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), &fakePeer{payload: checkpointPayload()}, "build-1", bandwidth)
					_, err := readRange(t.Context(), t, drained, "build-1/"+tc.drained, 0, checkpointSegment)
					require.NoError(t, err)
				}
				owner, release := context.WithCancel(t.Context())
				defer release()
				if tc.ownerEnded {
					release()
				}
				peer := &fakePeer{payload: checkpointPayload(), streams: tc.streams}
				provider := NewCheckpointProvider(owner, storage.NewMockStorageProvider(t), peer, "build-2", bandwidth)
				ctx, cancel := context.WithTimeout(t.Context(), readTimeout)
				defer cancel()

				start := time.Now()
				got, err := readRange(ctx, t, provider, "build-2/"+tc.read, 4096, tc.length)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					assert.Equal(t, tc.ended, time.Since(start), "the wait ends with the read, not when the budget refills")
				} else {
					require.NoError(t, err)
					assert.Equal(t, peer.payload[4096:4096+tc.length], got)
				}
				assert.Len(t, peer.ranges, tc.opened)
			})
		})
	}
}

// A wait longer than one attempt keeps its place: a range that waited first
// is granted first, though a later one joined the queue meanwhile.
func TestCheckpointBandwidthWaitKeepsItsPlace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// One 4 KiB grant takes about 41 s, longer than an attempt.
		bandwidth := pacedAt(100)
		peer := &fakePeer{payload: checkpointPayload()}
		provider := NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1", bandwidth)
		_, err := readRange(t.Context(), t, provider, memfilePath, 0, checkpointSegment)
		require.NoError(t, err)
		seekable, err := provider.OpenSeekable(t.Context(), memfilePath)
		require.NoError(t, err)

		// Like a chunk fetch's timeout, enough for one grant but not two.
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		first := make(chan error, 1)
		go func() {
			_, _, err := readSeekable(ctx, seekable, 4096, 4096)
			first <- err
		}()
		synctest.Wait()
		later := make(chan error, 1)
		go func() {
			_, _, err := readSeekable(t.Context(), seekable, 8192, 4096)
			later <- err
		}()
		require.NoError(t, <-first, "the first range kept its place in the queue")
		require.NoError(t, <-later)
	})
}

// Turning the budget off releases a range already waiting at the old rate,
// at once.
func TestCheckpointBandwidthTurnedOffReleasesWaiters(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		bandwidth := pacedAt(1)
		peer := &fakePeer{payload: checkpointPayload()}
		provider := NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1", bandwidth)
		_, err := readRange(t.Context(), t, provider, memfilePath, 0, checkpointSegment)
		require.NoError(t, err)
		seekable, err := provider.OpenSeekable(t.Context(), memfilePath)
		require.NoError(t, err)

		start := time.Now()
		done := make(chan error, 1)
		go func() {
			_, _, err := readSeekable(t.Context(), seekable, 4096, 4096)
			done <- err
		}()
		synctest.Wait()
		bandwidth.SetBytesPerSecond(0)
		require.NoError(t, <-done)
		assert.Zero(t, time.Since(start), "the waiting range was released, not granted at the old rate")
	})
}

// A guest that joins a background read while it waits for the budget gets
// its priority at the source with the stream that the grant opens.
func TestCheckpointPromotionDuringBandwidthWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		peer := &fakePeer{payload: checkpointPayload()}
		seekable, err := NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1", pacedAt(checkpointSegment)).
			OpenSeekable(t.Context(), memfilePath)
		require.NoError(t, err)
		background, promote := storage.WithBackgroundRead(t.Context())
		reader, _, err := seekable.OpenRangeReader(background, 0, 2*checkpointSegment, nil)
		require.NoError(t, err)
		data := make([]byte, 2*checkpointSegment)
		_, err = io.ReadFull(reader, data[:checkpointSegment])
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			_, err := io.ReadFull(reader, data[checkpointSegment:])
			done <- err
		}()
		synctest.Wait()
		promote()
		require.NoError(t, <-done)
		_, err = reader.Close(t.Context())
		require.NoError(t, err)
		assert.Equal(t, peer.payload[:2*checkpointSegment], data)
		require.Len(t, peer.ranges, 2)
		assert.True(t, peer.ranges[0].GetBackground())
		assert.False(t, peer.ranges[1].GetBackground(), "the guest joined before the request opened")
	})
}

// While ranges of both priorities wait for the node's budget, demand goes
// first.
func TestCheckpointDemandRangeGoesFirst(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		peer := &fakePeer{payload: checkpointPayload()}
		provider := NewCheckpointProvider(t.Context(), storage.NewMockStorageProvider(t), peer, "build-1", pacedAt(checkpointSegment))
		_, err := readRange(t.Context(), t, provider, memfilePath, 0, checkpointSegment)
		require.NoError(t, err)
		seekable, err := provider.OpenSeekable(t.Context(), memfilePath)
		require.NoError(t, err)

		done := make(chan error, 2)
		read := func(ctx context.Context) {
			go func() {
				_, _, err := readSeekable(ctx, seekable, 0, 4096)
				done <- err
			}()
		}
		background, _ := storage.WithBackgroundRead(t.Context())
		read(background)
		synctest.Wait()
		read(t.Context())
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		require.Len(t, peer.ranges, 3)
		assert.False(t, peer.ranges[1].GetBackground(), "the demand range that waited less opened first")
		assert.True(t, peer.ranges[2].GetBackground())
	})
}

// The chunker detaches a fetch from the read that started it, so only the
// provider's owner ends a read the sandbox no longer needs.
func TestCheckpointReadEndsWithItsOwner(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		peer := &fakePeer{payload: checkpointPayload(), streams: []fakeStream{{cut: 5000, hang: true}}}
		owner, release := context.WithCancel(t.Context())
		defer release()
		seekable, err := NewCheckpointProvider(owner, storage.NewMockStorageProvider(t), peer, "build-1", nil).
			OpenSeekable(t.Context(), memfilePath)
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
		seekable, err := provider.OpenSeekable(t.Context(), memfilePath)
		require.NoError(t, err)

		start := time.Now()
		size, err := seekable.Size(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int64(len(peer.payload)), size)
		assert.Equal(t, oneRetry, time.Since(start))

		start = time.Now()
		got, err := readRange(t.Context(), t, provider, memfilePath, 4096, 8192)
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
		_, err := readRange(ctx, t, checkpointOf(t, peer), memfilePath, 0, 4096)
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
