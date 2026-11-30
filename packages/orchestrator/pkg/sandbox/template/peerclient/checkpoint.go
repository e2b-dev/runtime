package peerclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/retry"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// checkpointRetryPolicy bounds the calls to the peer holding a checkpoint. No
// storage holds the checkpoint, so a call the peer could answer differently
// later is retried instead of falling back. The budget is the fetch timeout
// of one chunk, and one attempt gets half of it, so a call that hangs on a
// dead connection is tried once more.
var checkpointRetryPolicy = retry.Policy{
	TotalBudget:    time.Minute,
	AttemptTimeout: 30 * time.Second,
	InitialBackoff: 100 * time.Millisecond,
	MaxBackoff:     2 * time.Second,
	Multiplier:     2,
}

var (
	errCheckpointUnavailable = errors.New("the peer does not hold the migration checkpoint")
	errCheckpointOverrun     = errors.New("the peer sent more than the range asked")
	errCheckpointWrite       = errors.New("a migration checkpoint is never written through its peer")

	checkpointReadBytes = utils.Must(meter.Int64Counter("orchestrator.migration.checkpoint.read_bytes",
		metric.WithDescription("Bytes of migration checkpoint payloads read from the source peer"),
		metric.WithUnit("By")))
)

var _ storage.StorageProvider = (*CheckpointProvider)(nil)

// CheckpointProvider reads one migration checkpoint from the one peer that
// holds it, and every other build through base. The checkpoint exists only
// on that peer and on this node, so its reads never fall back to storage:
// a read the peer cannot answer fails, and a transient failure is retried
// within checkpointRetryPolicy and the caller's context.
type CheckpointProvider struct {
	// StorageProvider serves every other build, and every write.
	storage.StorageProvider

	// ownerDone closes when the copy that owns the provider ends. The shared
	// chunker detaches a fetch from the read that started it, so only this
	// ends a read in flight.
	ownerDone <-chan struct{}
	client    orchestrator.ChunkServiceClient
	buildID   string
}

// NewCheckpointProvider reads buildID, a migration checkpoint, from the peer
// client reaches, and anything else through base. Its reads end with owner,
// the copy of the checkpoint to this node.
func NewCheckpointProvider(owner context.Context, base storage.StorageProvider, client orchestrator.ChunkServiceClient, buildID string) *CheckpointProvider {
	return &CheckpointProvider{StorageProvider: base, ownerDone: owner.Done(), client: client, buildID: buildID}
}

func (p *CheckpointProvider) OpenBlob(ctx context.Context, path string) (storage.Blob, error) {
	buildID, name := storage.SplitPath(path)
	if buildID != p.buildID {
		return p.StorageProvider.OpenBlob(ctx, path)
	}

	return &checkpointBlob{provider: p, name: name}, nil
}

func (p *CheckpointProvider) OpenSeekable(ctx context.Context, path string) (storage.Seekable, error) {
	buildID, name := storage.SplitPath(path)
	if buildID != p.buildID {
		return p.StorageProvider.OpenSeekable(ctx, path)
	}

	return &checkpointSeekable{provider: p, name: storage.StripCompression(name)}, nil
}

// retryCheckpoint calls do until it succeeds, fails for good, or the retry
// budget or ctx ends.
func retryCheckpoint(ctx context.Context, do func(ctx context.Context) error) error {
	return retry.Do(ctx, checkpointRetryPolicy, transientCheckpointError, do, nil)
}

// transientCheckpointError reports a status the peer could answer
// differently on a later call: a lost connection, a call that timed out or
// was given up, or a local read error on the peer.
func transientCheckpointError(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Internal:
		return true
	default:
		return false
	}
}

// checkAvailability refuses every routing answer: the peer holding a
// checkpoint answers with data or a status, never with a pointer elsewhere.
func checkAvailability(avail *orchestrator.PeerAvailability) error {
	if avail.GetNotAvailable() || avail.GetUseStorage() {
		return errCheckpointUnavailable
	}

	return nil
}

var _ storage.Blob = (*checkpointBlob)(nil)

type checkpointBlob struct {
	provider *CheckpointProvider
	name     string
}

// WriteTo writes the whole blob to dst. A stream that fails before any
// byte reached dst is retried. One that fails after cannot be resumed, the
// blob having no offsets, and fails. As for a range, an attempt's timeout
// bounds only the open: the source's limit decides how long the rest takes.
func (b *checkpointBlob) WriteTo(ctx context.Context, dst io.Writer) (written int64, err error) {
	start := time.Now()
	defer func() { storage.RecordReadBlob(ctx, time.Since(start), written, b.name, storage.SourcePeer, err) }()
	unwritten := func(err error) bool { return written == 0 && transientCheckpointError(err) }
	err = retry.Do(ctx, checkpointRetryPolicy, unwritten, func(callCtx context.Context) error {
		streamCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stopTimeout := context.AfterFunc(callCtx, cancel)
		stream, err := b.provider.client.GetBuildBlob(streamCtx, &orchestrator.GetBuildBlobRequest{
			BuildId: b.provider.buildID, Name: b.name,
		})
		if err != nil {
			return err
		}
		for {
			msg, err := stream.Recv()
			stopTimeout()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("blob %s stream broke after %d bytes: %w", b.name, written, err)
			}
			if err := checkAvailability(msg.GetAvailability()); err != nil {
				return err
			}
			n, err := dst.Write(msg.GetData())
			written += int64(n)
			if err != nil {
				return err
			}
		}
	}, nil)

	return written, err
}

func (b *checkpointBlob) Put(context.Context, []byte, ...storage.PutOption) error {
	return errCheckpointWrite
}

// Exists is not served: no read of a checkpoint asks whether a blob exists.
func (b *checkpointBlob) Exists(context.Context) (bool, error) {
	return false, errors.ErrUnsupported
}

var (
	_ storage.Seekable = (*checkpointSeekable)(nil)
	_ PeerRouted       = (*checkpointSeekable)(nil)
)

// checkpointSeekable reads a checkpoint payload by range from its peer.
// It is peer-routed: the payload is uncompressed and its size comes from
// the peer.
type checkpointSeekable struct {
	provider *CheckpointProvider
	name     string
}

func (*checkpointSeekable) IsPeerRouted() {}

func (s *checkpointSeekable) Size(ctx context.Context) (size int64, err error) {
	start := time.Now()
	defer func() {
		storage.RecordReadSize(ctx, time.Since(start), storage.UnknownSeekableObjectType, storage.SourcePeer, err)
	}()
	err = retryCheckpoint(ctx, func(ctx context.Context) error {
		resp, err := s.provider.client.GetBuildFileSize(ctx, &orchestrator.GetBuildFileSizeRequest{
			BuildId: s.provider.buildID, Name: s.name,
		})
		if err != nil {
			return err
		}
		if err := checkAvailability(resp.GetAvailability()); err != nil {
			return err
		}
		size = resp.GetTotalSize()

		return nil
	})

	return size, err
}

// OpenRangeReader opens a reader of exactly [off, off+length). The reader
// resumes a stream that broke from where it stopped, and ends with io.EOF
// only once every byte arrived; Close then checks the stream ended there.
func (s *checkpointSeekable) OpenRangeReader(ctx context.Context, off, length int64, _ *storage.FrameTable) (_ storage.RangeReader, _ storage.Source, err error) {
	start := time.Now()
	defer func() {
		storage.RecordReadOpen(ctx, time.Since(start), storage.UnknownSeekableObjectType, storage.SourcePeer, storage.CompressionNone, err)
	}()
	r := &checkpointRangeReader{
		seekable: s, off: off, length: length,
	}
	streamCtx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-s.provider.ownerDone:
			cancel()
		case <-streamCtx.Done():
		}
	}()
	r.reopen = func() error { return r.open(streamCtx) }
	r.cancelStream = cancel
	if err := r.reopen(); err != nil {
		cancel()

		return nil, storage.SourcePeer, err
	}

	return r, storage.SourcePeer, nil
}

func (s *checkpointSeekable) StoreFile(context.Context, string, ...storage.PutOption) (*storage.FullFrameTable, [32]byte, error) {
	return nil, [32]byte{}, errCheckpointWrite
}

var _ storage.RangeReader = (*checkpointRangeReader)(nil)

type checkpointRangeReader struct {
	seekable   *checkpointSeekable
	off        int64
	length     int64
	segmentEnd int64

	// reopen opens a stream of the bytes not yet delivered, under the
	// context the read was opened with, which every stream of the read
	// runs under until Close. count records bytes delivered from it.
	reopen       func() error
	count        func(n int)
	cancelStream context.CancelFunc
	stream       orchestrator.ChunkService_ReadAtBuildSeekableClient
	cancelOne    context.CancelFunc
	pending      []byte
	delivered    int64
	read         time.Duration
}

// checkpointBackgroundSegment is how much one stream of a background read
// asks for. The source fixes a stream's priority as it opens, so a read a
// guest joined takes the guest's priority only at its next stream. A
// segment is four of the source's messages.
const checkpointBackgroundSegment = 256 << 10

// open starts a stream at the first undelivered byte, under the read's
// context, and retries the first response.
func (r *checkpointRangeReader) open(ctx context.Context) error {
	return retryCheckpoint(ctx, func(callCtx context.Context) error {
		// The call's timeout bounds only the open. The stream then lives
		// until the reader closes or opens the next one.
		streamCtx, cancel := context.WithCancel(ctx)
		stopTimeout := context.AfterFunc(callCtx, cancel)
		background := storage.IsBackgroundRead(ctx)
		end := r.length
		if background {
			end = min(end, r.delivered+checkpointBackgroundSegment)
		}
		stream, err := r.seekable.provider.client.ReadAtBuildSeekable(streamCtx, &orchestrator.ReadAtBuildSeekableRequest{
			BuildId: r.seekable.provider.buildID, Name: r.seekable.name,
			Offset: r.off + r.delivered, Length: end - r.delivered, Background: background,
		})
		var msg *orchestrator.ReadAtBuildSeekableResponse
		if err == nil {
			msg, err = stream.Recv()
		}
		stopTimeout()
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		if err == nil {
			err = checkAvailability(msg.GetAvailability())
		}
		if err == nil {
			err = r.accept(msg.GetData(), end)
		}
		if err != nil {
			cancel()

			return err
		}
		if r.cancelOne != nil {
			r.cancelOne()
		}
		r.stream, r.cancelOne, r.segmentEnd = stream, cancel, end
		attrs := metric.WithAttributes(attribute.String(storage.AttrFileType, r.seekable.name), attribute.Bool("background", background))
		r.count = func(n int) { checkpointReadBytes.Add(ctx, int64(n), attrs) }

		return nil
	})
}

// accept makes data the next bytes to deliver, unless it reaches past end.
func (r *checkpointRangeReader) accept(data []byte, end int64) error {
	if r.delivered+int64(len(data)) > end {
		return fmt.Errorf("checkpoint stream of %s: %w", r.seekable.name, errCheckpointOverrun)
	}
	r.pending = data

	return nil
}

func (r *checkpointRangeReader) Read(p []byte) (int, error) {
	start := time.Now()
	defer func() { r.read += time.Since(start) }()
	for len(r.pending) == 0 {
		if r.delivered == r.length {
			return 0, io.EOF
		}
		if r.delivered == r.segmentEnd {
			if err := r.checkEOF(); err != nil {
				return 0, err
			}
			if err := r.reopen(); err != nil {
				return 0, err
			}

			continue
		}
		msg, err := r.stream.Recv()
		switch {
		case errors.Is(err, io.EOF):
			return 0, fmt.Errorf("checkpoint stream of %s ended after %d of %d bytes: %w", r.seekable.name, r.delivered, r.length, io.ErrUnexpectedEOF)
		case err != nil && transientCheckpointError(err):
			// The reopen fails at once when the read's own context ended.
			if err := r.reopen(); err != nil {
				return 0, err
			}

			continue
		case err != nil:
			return 0, err
		}
		if err := r.accept(msg.GetData(), r.segmentEnd); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	r.delivered += int64(n)
	r.count(n)

	return n, nil
}

// Close checks that the stream ended right after the last byte asked, with
// the peer's successful status, and releases it. A read that did not take
// every byte only releases the stream.
func (r *checkpointRangeReader) Close(context.Context) (*storage.ReadStats, error) {
	defer r.cancelStream()
	stats := &storage.ReadStats{StoredBytes: r.delivered, DeliveredBytes: r.delivered, Read: r.read}
	if r.delivered != r.length {
		return stats, nil
	}

	return stats, r.checkEOF()
}

// checkEOF checks that the stream ends here with the peer's successful
// status, after every byte asked of it was delivered.
func (r *checkpointRangeReader) checkEOF() error {
	_, err := r.stream.Recv()
	switch {
	case errors.Is(err, io.EOF):
		return nil
	case err != nil:
		return fmt.Errorf("checkpoint stream of %s did not end cleanly: %w", r.seekable.name, err)
	default:
		return fmt.Errorf("checkpoint stream of %s: %w", r.seekable.name, errCheckpointOverrun)
	}
}
