package peerclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/limit"
	"github.com/e2b-dev/infra/packages/shared/pkg/retry"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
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

	checkpointRestoreAttempts = utils.Must(meter.Int64Counter("orchestrator.migration.checkpoint.restore_attempts",
		metric.WithDescription("Post-copy restores that reached device setup, including those with no pages to prefetch")))
	checkpointDemandWait = utils.Must(meter.Float64Histogram("orchestrator.migration.checkpoint.demand_wait",
		metric.WithDescription("Time a demand read waited for an uncached memory range of a post-copy checkpoint"),
		metric.WithUnit("ms"),
		metric.WithExplicitBucketBoundaries(0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000)))
	checkpointReadBytes = utils.Must(meter.Int64Counter("orchestrator.migration.checkpoint.read_bytes",
		metric.WithDescription("Bytes of migration checkpoint payloads read from the source peer"),
		metric.WithUnit("By")))
	checkpointPromotionReopens = utils.Must(meter.Int64Counter("orchestrator.migration.checkpoint.promotion_reopens",
		metric.WithDescription("Background hugepage streams of a migration checkpoint reopened at demand priority because a guest joined the page"),
		metric.WithUnit("{reopen}")))

	// checkpointReceiveWait shows what the receive budget costs a range: a
	// guest waits on the demand ones.
	checkpointReceiveWait = utils.Must(meter.Float64Histogram("orchestrator.migration.checkpoint.receive_wait",
		metric.WithDescription("Time a post-copy checkpoint range waited for the target's receive budget, by background"),
		metric.WithUnit("ms")))
)

// The classes of the receive budget. A guest waits on a demand range, so
// demand goes first. Background must still progress, because a guest can
// join a fetch that began as one.
const (
	checkpointDemand = iota
	checkpointBackground
)

// CheckpointBandwidth is the byte budget that every checkpoint payload range
// a node receives shares, whatever its migration, peer or payload. A nil
// budget paces nothing.
type CheckpointBandwidth struct {
	budget *limit.ByteRate
	// bytesPerSecond is the budget's rate, zero while it paces nothing. A
	// range request reads it as it opens.
	bytesPerSecond atomic.Int64
}

// NewCheckpointBandwidth returns a budget that paces nothing until
// SetBytesPerSecond gives it a positive rate. While both classes wait,
// demand gets four segments for each background segment.
func NewCheckpointBandwidth() *CheckpointBandwidth {
	// The rate only has to be positive, because a zero rate never grants.
	return &CheckpointBandwidth{budget: limit.NewByteRate(checkpointSegment, checkpointSegment, 4, 1)}
}

// SetBytesPerSecond changes the budget's rate and reports whether it
// changed. A nonpositive rate turns pacing off: the range requests that
// follow are unpaced, and those already waiting are granted at once, so
// turning the budget off also undoes a rate set too low.
func (b *CheckpointBandwidth) SetBytesPerSecond(bytesPerSecond int) bool {
	if bytesPerSecond <= 0 {
		changed := b.bytesPerSecond.Swap(0) != 0
		b.budget.SetBytesPerSecond(math.MaxInt)

		return changed
	}
	b.budget.SetBytesPerSecond(bytesPerSecond)

	return b.bytesPerSecond.Swap(int64(bytesPerSecond)) != int64(bytesPerSecond)
}

func (b *CheckpointBandwidth) paced() bool {
	return b != nil && b.bytesPerSecond.Load() > 0
}

// wait returns once the budget grants n bytes, at most one segment, to a
// request of the given priority.
func (b *CheckpointBandwidth) wait(ctx context.Context, background bool, n int64) error {
	class := checkpointDemand
	if background {
		class = checkpointBackground
	}
	start := time.Now()
	err := b.budget.Wait(ctx, class, int(n))
	checkpointReceiveWait.Record(ctx, float64(time.Since(start).Microseconds())/1000, metric.WithAttributes(attribute.Bool("background", background)))
	if err != nil {
		return fmt.Errorf("wait for the checkpoint receive budget: %w", err)
	}

	return nil
}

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
	bandwidth *CheckpointBandwidth
	// hugepageMemfile says the checkpoint's memfile is backed by hugepages,
	// which the chunker fetches a page at a time.
	hugepageMemfile bool
	prefetchSource  attribute.KeyValue
}

// NewCheckpointProvider reads buildID, a migration checkpoint, from the peer
// client reaches, and anything else through base. Its reads end with owner,
// the copy of the checkpoint to this node, and its payload ranges share the
// node's bandwidth, nil for none.
func NewCheckpointProvider(owner context.Context, base storage.StorageProvider, client orchestrator.ChunkServiceClient, buildID string, bandwidth *CheckpointBandwidth) *CheckpointProvider {
	return &CheckpointProvider{StorageProvider: base, ownerDone: owner.Done(), client: client, buildID: buildID, bandwidth: bandwidth}
}

// UseHugepageMemfile marks the checkpoint's memfile as backed by hugepages:
// an unpaced background read of it asks for a whole page in one stream. Call
// before publishing the provider to any readers.
func (p *CheckpointProvider) UseHugepageMemfile() { p.hugepageMemfile = true }

// BeginRestore records the selected policy before any payload reads start.
// It applies to demand, prefetch and full-copy reads even if no mapping exists.
func (p *CheckpointProvider) BeginRestore(ctx context.Context, source string) {
	p.prefetchSource = attribute.String("prefetch_source", source)
	checkpointRestoreAttempts.Add(ctx, 1, metric.WithAttributes(p.prefetchSource))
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

func (s *checkpointSeekable) RecordDemandWait(ctx context.Context, wait time.Duration) {
	checkpointDemandWait.Record(ctx, float64(wait)/float64(time.Millisecond), metric.WithAttributes(s.provider.prefetchSource))
}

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
	// runs under until Close. count records bytes delivered from it, and
	// promoted, nil for every other stream, reports that a guest joined the
	// background page it reads.
	reopen       func() error
	count        func(n int)
	promoted     func() bool
	cancelStream context.CancelFunc
	stream       orchestrator.ChunkService_ReadAtBuildSeekableClient
	cancelOne    context.CancelFunc
	pending      []byte
	delivered    int64
	read         time.Duration
}

// checkpointSegment is how much one stream of a background or paced read
// asks for, and the most one grant of the receive budget covers. The source
// fixes a stream's priority as it opens, so a read a guest joined takes the
// guest's priority only at its next stream. A segment is four of the
// source's messages. An unpaced background read of a hugepage memfile asks
// for a whole page instead, and a guest that joins it gets its priority with
// a new stream for the rest of the page.
const checkpointSegment = 256 << 10

// open starts a stream at the first undelivered byte, under the read's
// context, and retries the first response. A paced stream is charged once
// before it opens, under the read's context rather than an attempt's: a long
// wait keeps its place in the budget's queue and spends none of the retries.
// A retried open delivered no byte, so it is not charged again.
func (r *checkpointRangeReader) open(ctx context.Context) error {
	bandwidth := r.seekable.provider.bandwidth
	paced := bandwidth.paced()
	end := r.length
	segment := int64(checkpointSegment)
	page := !paced && r.seekable.provider.hugepageMemfile && r.seekable.name == storage.MemfileName
	if page {
		segment = header.HugepageSize
	}
	if paced || storage.IsBackgroundRead(ctx) {
		end = min(end, r.delivered+segment)
	}
	if paced {
		if err := bandwidth.wait(ctx, storage.IsBackgroundRead(ctx), end-r.delivered); err != nil {
			return err
		}
	}

	return retryCheckpoint(ctx, func(callCtx context.Context) error {
		select {
		case <-r.seekable.provider.ownerDone:
			// The owner ended before its watcher cancelled the read.
			r.cancelStream()

			return status.FromContextError(callCtx.Err()).Err()
		default:
		}
		// A guest that joined the read during the wait gets its priority at
		// the source with this stream.
		background := storage.IsBackgroundRead(ctx)
		// The call's timeout bounds only the open. The stream then lives
		// until the reader closes or opens the next one.
		streamCtx, cancel := context.WithCancel(ctx)
		stopTimeout := context.AfterFunc(callCtx, cancel)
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
		attrs := metric.WithAttributes(
			attribute.String(storage.AttrFileType, r.seekable.name),
			attribute.Bool("background", background),
			r.seekable.provider.prefetchSource,
		)
		r.count = func(n int) { checkpointReadBytes.Add(ctx, int64(n), attrs) }
		r.promoted = nil
		if page && background {
			r.promoted = func() bool { return !storage.IsBackgroundRead(ctx) }
		}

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
		if r.promoted != nil && r.promoted() {
			// Release the old stream's claim on the source budget before
			// requesting the remaining bytes at demand priority.
			checkpointPromotionReopens.Add(context.Background(), 1)
			r.cancelOne()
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
