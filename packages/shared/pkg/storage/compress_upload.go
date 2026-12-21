package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/units"
)

type partUploader interface {
	Start(ctx context.Context) error
	UploadPart(ctx context.Context, partIndex int, data ...[]byte) error
	Complete(ctx context.Context) error
	Close() error
}

const (
	// cloudMinPartSizeMB is the smallest non-final multipart part both S3 and
	// the GCS XML API accept (5 MiB). Smaller configured values would fail with
	// EntityTooSmall at CompleteMultipartUpload, after all bytes are shipped.
	cloudMinPartSizeMB = 5
	// cloudMaxParts bounds the part count; S3 and the GCS XML API cap multipart
	// uploads at 10,000 parts. Kept below the hard cap because parts are sized
	// by *compressed* bytes and incompressible frames can expand slightly past
	// the uncompressed file size this bound is computed from.
	cloudMaxParts = 9000
)

// clampCloudMinPartSize resolves the configured minimum part size against the
// multipart limits shared by S3 and the GCS XML API: at least 5 MiB per
// non-final part, and large enough that even an incompressible file of
// fileSize bytes stays under the 10,000-part cap.
func clampCloudMinPartSize(cfg CompressConfig, fileSize int64) CompressConfig {
	minMB := units.BytesToMB(cfg.MinPartSize()) // resolves the <= 0 default (50 MB)
	cfg.MinPartSizeMB = int(max(minMB, cloudMinPartSizeMB, units.BytesToMB(fileSize)/cloudMaxParts+1))

	return cfg
}

// storeFileCompressed streams localPath through compressStream into a
// provider-specific multipart upload. It owns the shared recipe — open, stat,
// stamp the uncompressed size into the object metadata (multipart APIs only
// accept metadata at initiate time) — so providers supply just the uploader.
func storeFileCompressed(ctx context.Context, localPath string, cfg CompressConfig, maxUploadConcurrency int, putOpts PutOptions, newUploader func(metadata ObjectMetadata) (partUploader, error)) (*FullFrameTable, [32]byte, error) {
	file, err := os.Open(localPath)
	if err != nil {
		return nil, [32]byte{}, fmt.Errorf("failed to open local file %s: %w", localPath, err)
	}
	defer file.Close()

	fi, err := file.Stat()
	if err != nil {
		return nil, [32]byte{}, fmt.Errorf("failed to stat local file %s: %w", localPath, err)
	}

	cfg = clampCloudMinPartSize(cfg, fi.Size())

	uploader, err := newUploader(putOpts.Metadata.WithUncompressedSize(fi.Size()))
	if err != nil {
		return nil, [32]byte{}, fmt.Errorf("failed to create multipart uploader: %w", err)
	}

	return compressStream(ctx, uploadFile{file, fi}, cfg, uploader, maxUploadConcurrency, putOpts.FrameSink)
}

type uploadFile struct {
	io.Reader
	os.FileInfo
}

type memPartUploader struct {
	mu    sync.Mutex
	parts map[int][]byte
}

func (m *memPartUploader) Start(context.Context) error {
	m.parts = make(map[int][]byte)

	return nil
}

func (m *memPartUploader) UploadPart(_ context.Context, partIndex int, data ...[]byte) error {
	var buf bytes.Buffer
	for _, d := range data {
		buf.Write(d)
	}
	m.mu.Lock()
	m.parts[partIndex] = buf.Bytes()
	m.mu.Unlock()

	return nil
}

func (m *memPartUploader) Complete(context.Context) error { return nil }
func (m *memPartUploader) Close() error                   { return nil }

func (m *memPartUploader) Assemble() []byte {
	keys := make([]int, 0, len(m.parts))
	for k := range m.parts {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var buf bytes.Buffer
	for _, k := range keys {
		buf.Write(m.parts[k])
	}

	return buf.Bytes()
}

// inputBufPool is shared across all uploads so frame-sized buffers (almost
// always DefaultCompressFrameSize) are reused between streams instead of being
// reallocated per call. See buffer_pool.go for the buffer lifecycle.
var inputBufPool = newBufferPool()

type frame struct {
	uncompressedSize int
	compressed       []byte
}

// heldFrames reports one stream's compressed frames to uploadFramesHeld. It
// counts capacity rather than length, since the whole allocation stays live
// until the upload releases the frame. Frames held by the FrameSink after
// their part is uploaded are not counted.
type heldFrames struct {
	attrs metric.MeasurementOption

	mu     sync.Mutex
	bytes  int64
	closed bool
}

func newHeldFrames(ct CompressionType) *heldFrames {
	return &heldFrames{attrs: metric.WithAttributeSet(attribute.NewSet(attribute.String(AttrCodec, ct.String())))}
}

// add counts n more bytes; a negative n releases them.
func (h *heldFrames) add(ctx context.Context, n int64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// A frame compressed after the stream returned is dropped unuploaded.
	if h.closed {
		return
	}
	h.bytes += n
	uploadFramesHeld.Add(ctx, n, h.attrs)
}

// close releases whatever the stream still holds, such as parts never
// uploaded after an error, so the counter cannot drift.
func (h *heldFrames) close(ctx context.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.closed = true
	if h.bytes != 0 {
		uploadFramesHeld.Add(ctx, -h.bytes, h.attrs)
		h.bytes = 0
	}
}

type part struct {
	index          int
	frames         []*frame
	compressedSize atomic.Int64
	compress       *errgroup.Group
	reserved       int64
}

// A discarded part may still have workers producing frames against its reservation.
func (p *part) discard() {
	if p.reserved != 0 {
		_ = p.compress.Wait()
		uploadFrameBudget.release(p.chargedBytes())
	}
}

// Call after all workers have finished charging their frames.
func (p *part) chargedBytes() int64 {
	if p.reserved == 0 {
		return 0
	}

	return max(p.reserved, p.compressedSize.Load())
}

func (p *part) recordFrame(ctx context.Context, size int64) {
	total := p.compressedSize.Add(size)
	if p.reserved == 0 || total <= p.reserved {
		return
	}

	// The file may have grown since Stat. Waiting for more space while
	// holding a partial part could deadlock every encoder. Charge only this
	// frame's excess and let subsequent admissions wait instead.
	excess := total - p.reserved
	overage := min(excess, size)
	uploadFrameBudget.used.Add(overage)
	if excess <= size {
		uploadReservationExceeded.Add(ctx, 1)
	}
	uploadReservationExceededBytes.Add(ctx, overage)
}

func newPart(index int, parentCtx context.Context, workers int) (*part, context.Context) {
	p := &part{index: index}
	var ctx context.Context
	p.compress, ctx = errgroup.WithContext(parentCtx)
	p.compress.SetLimit(workers)

	return p, ctx
}

func (p *part) addFrame(ctx context.Context, buf inputBuf, n int, pool *sync.Pool, held *heldFrames) {
	frameInPart := &frame{uncompressedSize: n}
	p.frames = append(p.frames, frameInPart)
	uncompressedData := buf.Bytes()[:n]

	p.compress.Go(func() error {
		defer buf.Free()
		if err := ctx.Err(); err != nil {
			return err
		}
		c := pool.Get().(compressor)
		out, err := c.compress(uncompressedData)
		if err != nil {
			// The pool is shared across uploads; don't hand an encoder that
			// failed mid-frame to the next one.
			return err
		}
		pool.Put(c)
		frameInPart.compressed = out
		p.recordFrame(ctx, int64(len(out)))
		held.add(ctx, int64(cap(out)))

		return nil
	})
}

func compressStream(ctx context.Context, in io.Reader, cfg CompressConfig, uploader partUploader, maxUploadConcurrency int, sink FrameSink) (*FullFrameTable, [32]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if err := uploader.Start(ctx); err != nil {
		return nil, [32]byte{}, fmt.Errorf("start upload: %w", err)
	}
	// Close aborts the upload unless it was committed; the deferred error
	// can't be returned, only logged.
	defer func() {
		if err := uploader.Close(); err != nil {
			logger.L().Warn(ctx, "failed to abort multipart upload", zap.Error(err))
		}
	}()

	compressors, err := sharedCompressorPool(cfg)
	if err != nil {
		return nil, [32]byte{}, err
	}

	held := newHeldFrames(cfg.CompressionType())
	defer held.close(context.WithoutCancel(ctx))

	// The read loop goroutine holds one slot for the duration of the stream;
	// at least one additional slot is required for uploaders to make progress.
	if maxUploadConcurrency < 1 {
		maxUploadConcurrency = 1
	}
	work, workCtx := errgroup.WithContext(ctx)
	work.SetLimit(maxUploadConcurrency + 1)

	var reservation int64
	if uploadFrameBudget.limit.Load() != 0 {
		reservation = uploadReservation(in, cfg, compressors)
	}
	budgeted := reservation != 0 || (sink != nil && cacheFrameBudget.limit.Load() != 0)
	// FrameSink cannot return an error, and an uploader can report the same
	// deadline before the reader does. Capture the wait before cleanup frees bytes.
	var budgetFailure atomic.Pointer[frameBudgetFailure]
	if reservation != 0 || sink != nil {
		workCtx = context.WithValue(workCtx, frameBudgetFailureKey{}, &budgetFailure)
	}

	// Start the read loop.
	q := make(chan *part, 2)
	hasher := sha256.New()
	work.Go(func() error {
		defer close(q)

		return readLoop(workCtx, in, cfg, hasher, q, compressors, held, reservation)
	})

	frameSizes, err := uploadLoop(ctx, workCtx, cancel, q, work, uploader, sink, held)
	failure := budgetFailure.Load()
	if err == nil && (budgeted || failure != nil) {
		err = ctx.Err()
	}
	if err != nil {
		if failure != nil && failure.waited && errors.Is(err, ctx.Err()) {
			err = fmt.Errorf("wait for %s frame budget (limit: %d bytes, in use: %d bytes, requested: %d bytes): %w",
				failure.owner, failure.limit, failure.used, failure.requested, err)
		}

		return nil, [32]byte{}, err
	}

	// Zero-byte input produces no parts, but S3 and the GCS XML API both
	// refuse to complete a multipart upload with zero parts — ship a single
	// empty final part so empty files still store successfully.
	if len(frameSizes) == 0 {
		if err := uploader.UploadPart(ctx, 1); err != nil {
			return nil, [32]byte{}, fmt.Errorf("upload empty part: %w", err)
		}
	}

	if err := uploader.Complete(ctx); err != nil {
		return nil, [32]byte{}, fmt.Errorf("complete upload: %w", err)
	}

	ft := NewFullFrameTable(cfg.CompressionType(), frameSizes)

	return ft, sum256(hasher), nil
}

func uploadLoop(ctx, uploadCtx context.Context, cancel context.CancelFunc, q <-chan *part, work *errgroup.Group, uploader partUploader, sink FrameSink, held *heldFrames) ([]FrameSize, error) {
	var frameSizes []FrameSize
	var cOffset int64
	var loopErr error
	for p := range q {
		err := p.compress.Wait()
		charged := p.chargedBytes()
		if uploadCtx.Err() != nil && ctx.Err() == nil {
			// Only the work group failed. Returning a worker's cancellation
			// alongside that failure would suppress retries.
			uploadFrameBudget.release(charged)

			break
		}
		if err != nil {
			uploadFrameBudget.release(charged)
			loopErr = fmt.Errorf("compress frames: %w", err)
			cancel()

			break
		}

		var compressed [][]byte
		var heldBytes int64
		for _, f := range p.frames {
			heldBytes += int64(cap(f.compressed))
			frameSizes = append(frameSizes, FrameSize{U: int32(f.uncompressedSize), C: int32(len(f.compressed))})
			compressed = append(compressed, f.compressed)
		}

		// Cache admission and upload slots can both block. Keep only the
		// actual frame buffers charged until the upload finishes.
		reserved := min(charged, heldBytes)
		uploadFrameBudget.release(charged - reserved)
		if sink != nil {
			for _, data := range compressed {
				sink(uploadCtx, cOffset, data)
				cOffset += int64(len(data))
			}
		}

		pi := p.index
		work.Go(func() error {
			defer uploadFrameBudget.release(reserved)
			defer held.add(ctx, -heldBytes)

			return uploader.UploadPart(uploadCtx, pi, compressed...)
		})
	}

	// Drain q so the read loop can exit and close it.
	for p := range q {
		p.discard()
	}

	// Join uploads before Close. When compression failed, cancellation of the
	// reader or an uploader is a consequence, not a reason to suppress retries.
	workErr := work.Wait()
	if loopErr != nil && errors.Is(workErr, context.Canceled) {
		return nil, loopErr
	}

	return frameSizes, errors.Join(loopErr, workErr)
}

func readLoop(ctx context.Context, in io.Reader, cfg CompressConfig, hasher io.Writer, q chan<- *part, compressors *sync.Pool, held *heldFrames, reservation int64) error {
	frameSize := cfg.FrameSize()
	minPartSize := cfg.MinPartSize()
	workers := max(cfg.FrameEncodeWorkers, 1)
	p, compressCtx := newPart(1, ctx, workers)
	defer func() {
		if p != nil {
			p.discard()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		buf := inputBufPool.Get(frameSize)
		data := buf.Bytes()
		n, err := io.ReadFull(in, data)

		eof := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !eof {
			buf.Free()

			return fmt.Errorf("read frame: %w", err)
		}

		if n > 0 {
			if len(p.frames) == 0 && reservation != 0 {
				p.reserved, err = uploadFrameBudget.reserve(ctx, reservation)
				if err != nil {
					buf.Free()

					return err
				}
			}
			hasher.Write(data[:n])
			p.addFrame(compressCtx, buf, n, compressors, held)
		} else {
			buf.Free()
		}

		if eof {
			if len(p.frames) > 0 {
				select {
				case q <- p:
					p = nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			return nil
		}

		if p.compressedSize.Load() >= minPartSize {
			select {
			case q <- p:
			case <-ctx.Done():
				return ctx.Err()
			}

			p, compressCtx = newPart(p.index+1, ctx, workers)
		}
	}
}
