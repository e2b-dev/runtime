package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"golang.org/x/sync/errgroup"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

func watchFrameBudget(tb testing.TB, value string) *ldtestdata.TestDataSource {
	tb.Helper()

	source := ldtestdata.DataSource()
	if value != "" {
		source.Update(source.Flag(featureflags.UploadFrameBudgetFlag.Key()).ValueForAll(ldvalue.Parse([]byte(value))))
	}
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(tb, err)
	tb.Cleanup(func() { require.NoError(tb, flags.Close(context.WithoutCancel(tb.Context()))) })
	tb.Cleanup(WatchUploadFrameBudget(tb.Context(), flags))

	return source
}

type budgetSample struct {
	attempts int64
	waits    uint64
	reserved int64
}

func readBudgetSample(t *testing.T, owner string) budgetSample {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, heldMetricsReader().Collect(t.Context(), &rm))
	var sample budgetSample
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "orchestrator.storage.upload.frames.reservation_attempts":
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					if v, _ := dp.Attributes.Value("owner"); v.AsString() == owner {
						sample.attempts = dp.Value
					}
				}
			case "orchestrator.storage.upload.frames.wait":
				for _, dp := range m.Data.(metricdata.Histogram[float64]).DataPoints {
					if v, _ := dp.Attributes.Value("owner"); v.AsString() == owner {
						sample.waits = dp.Count
					}
				}
			case "orchestrator.storage.upload.frames.reserved":
				for _, dp := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					if v, _ := dp.Attributes.Value("owner"); v.AsString() == owner {
						sample.reserved = dp.Value
					}
				}
			}
		}
	}

	return sample
}

//nolint:paralleltest // changes the process-wide flag while reservations are outstanding
func TestUploadFrameBudgetLiveChanges(t *testing.T) {
	source := watchFrameBudget(t, "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	before := readBudgetSample(t, "upload")
	for _, budget := range []*frameBudget{uploadFrameBudget, cacheFrameBudget} {
		held, err := budget.reserve(ctx, math.MaxInt64)
		require.NoError(t, err)
		require.Zero(t, held, "without a flag, no bytes should be reserved")
	}
	assert.Equal(t, before, readBudgetSample(t, "upload"), "disabled budgets must not count attempts")

	update := func(value string) {
		source.Update(source.Flag(featureflags.UploadFrameBudgetFlag.Key()).ValueForAll(ldvalue.Parse([]byte(value))))
	}
	update(`{"uploadMiB": 4, "cacheMiB": 1}`)
	require.Eventually(t, func() bool {
		return uploadFrameBudget.limit.Load() == 4*megabyte && cacheFrameBudget.limit.Load() == megabyte
	}, time.Second, time.Millisecond)

	held, err := uploadFrameBudget.reserve(ctx, 3*megabyte)
	require.NoError(t, err)
	require.Equal(t, int64(3*megabyte), held)
	defer uploadFrameBudget.release(held)
	immediate := readBudgetSample(t, "upload")
	assert.Greater(t, immediate.attempts, before.attempts)
	assert.Equal(t, before.waits, immediate.waits)
	assert.Equal(t, held, immediate.reserved)

	update(`{"uploadMiB": 2}`)
	require.Eventually(t, func() bool {
		return uploadFrameBudget.limit.Load() == 2*megabyte && cacheFrameBudget.limit.Load() == 0
	}, time.Second, time.Millisecond)

	done := make(chan error, 1)
	go func() {
		n, err := uploadFrameBudget.reserve(ctx, megabyte)
		uploadFrameBudget.release(n)
		done <- err
	}()
	select {
	case err := <-done:
		require.Failf(t, "lowering the limit forgot outstanding bytes", "error: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	update(`{"uploadMiB": 0, "cacheMiB": 0}`)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		require.Fail(t, "disabling the flag did not unblock the upload")
	}
	assert.Equal(t, held, readBudgetSample(t, "upload").reserved, "disabling a limit does not free outstanding bytes")
}

func TestFrameBudgetInvalidValuesAreUnlimited(t *testing.T) {
	t.Parallel()

	for _, v := range []string{`null`, `"1024"`, `-1`, `1.5`, `8796093022208`} {
		flag := ldvalue.Parse([]byte(`{"uploadMiB":` + v + `}`))
		assert.Zero(t, frameBudgetBytes(t.Context(), flag, "uploadMiB"), v)
	}
}

func TestFrameBudgetResizePreservesAdmissionOrder(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := newFrameBudget("upload")
		b.setLimit(4)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		held, err := b.reserve(ctx, 3)
		require.NoError(t, err)
		defer b.release(held)

		waiting := make(chan int64, 1)
		reserveTwo := func() {
			n, err := b.reserve(ctx, 2)
			assert.NoError(t, err)
			waiting <- n
		}
		go reserveTwo()
		synctest.Wait()

		// The last byte fits a smaller request but the queued part goes first.
		short, stop := context.WithTimeout(ctx, time.Millisecond)
		defer stop()
		_, err = b.reserve(short, 1)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		b.setLimit(5)
		n := <-waiting
		require.Equal(t, int64(2), n, "increasing the limit must admit the waiting part")

		go reserveTwo()
		synctest.Wait()
		require.Empty(t, waiting)
		b.release(n)
		n = <-waiting
		require.Equal(t, int64(2), n, "release must wake a waiter without a flag change")
		b.release(n)
	})
}

func TestPartReservationCoversUnfinishedFrames(t *testing.T) {
	t.Parallel()

	cfg := defaultCfg(CompressionZstd, 4, DefaultCompressFrameSize)
	assert.Equal(t, int64(70*megabyte), partReservation(cfg), "50 MiB plus 4 MiB each for four workers and one pending frame")
	// The part was one byte short when the reader submitted another frame.
	// Each worker and the new frame can still contribute incompressible data.
	pool, err := newCompressorPool(cfg)
	require.NoError(t, err)
	data := generateSparseData(cfg.FrameSize(), cfg.FrameSize(), cfg.FrameSize())
	out, err := pool.Get().(compressor).compress(data)
	require.NoError(t, err)
	needed := cfg.MinPartSize() - 1 + int64(cfg.FrameEncodeWorkers+1)*int64(cap(out))
	assert.GreaterOrEqual(t, partReservation(cfg), needed)

	cfg.FrameEncodeWorkers = math.MaxInt
	assert.Equal(t, int64(math.MaxInt64), partReservation(cfg), "worker count overflow must not shrink the reservation")
	cfg.FrameEncodeWorkers = 1
	cfg.MinPartSizeMB = math.MaxInt
	assert.Equal(t, int64(math.MaxInt64), partReservation(cfg), "part size overflow must not produce a negative weight")
}

//nolint:paralleltest // samples process-wide reservations during the frame handoff
func TestSmallFileReservation(t *testing.T) {
	watchFrameBudget(t, `{"uploadMiB": 8}`)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Leave room for the file but not a full multipart reservation.
	occupied, err := uploadFrameBudget.reserve(ctx, 6*megabyte)
	require.NoError(t, err)
	defer uploadFrameBudget.release(occupied)
	for _, codec := range []CompressionType{CompressionZstd, CompressionLZ4} {
		t.Run(codec.String(), func(t *testing.T) {
			const frameSize = 8 * megabyte
			cfg := defaultCfg(codec, 2, frameSize)
			pool, err := newCompressorPool(cfg)
			require.NoError(t, err)
			c := pool.Get().(compressor)
			data := generateSparseData(frameSize+1, frameSize, frameSize)
			for _, n := range []int{1, megabyte, frameSize} {
				out, err := c.compress(data[:n])
				require.NoError(t, err)
				assert.LessOrEqual(t, cap(out), c.maxEncodedSize(n), "input size %d", n)
			}

			reserved := uploadReservation(bytes.NewReader(data[:megabyte]), cfg, pool)
			assert.InDelta(t, 1.05*megabyte, reserved, kilobyte, "reserve the input bound plus 5%%")
			src := filepath.Join(t.TempDir(), "source")
			require.NoError(t, os.WriteFile(src, data[:megabyte], 0o600))
			dst := &fsObject{path: filepath.Join(t.TempDir(), "destination")}
			sink := func(_ context.Context, _ int64, frame []byte) {
				assert.Equal(t, occupied+int64(cap(frame)), uploadFrameBudget.used.Load())
			}
			_, _, err = dst.StoreFile(ctx, src, WithCompressConfig(cfg), WithFrameSink(sink))
			require.NoError(t, err)
			assert.Equal(t, occupied, uploadFrameBudget.used.Load())

			bound := c.maxEncodedSize(frameSize) + c.maxEncodedSize(1)
			assert.Equal(t, int64(math.Ceil(1.05*float64(bound))), uploadReservation(bytes.NewReader(data), cfg, pool))
		})
	}
}

func reservationCounters(t *testing.T) (parts, bytes int64) {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, heldMetricsReader().Collect(t.Context(), &rm))
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "orchestrator.storage.upload.frames.reservation_exceeded":
				parts = m.Data.(metricdata.Sum[int64]).DataPoints[0].Value
			case "orchestrator.storage.upload.frames.reservation_exceeded_bytes":
				bytes = m.Data.(metricdata.Sum[int64]).DataPoints[0].Value
			}
		}
	}

	return parts, bytes
}

//nolint:paralleltest // observes process-wide frame charges and counters
func TestUploadExceedingReservationDoesNotWaitForItself(t *testing.T) {
	watchFrameBudget(t, `{"uploadMiB": 1}`)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := defaultCfg(CompressionZstd, 4, 64*kilobyte)
	data := generateSparseData(2*megabyte, cfg.FrameSize(), cfg.FrameSize())
	src := filepath.Join(t.TempDir(), "source")
	require.NoError(t, os.WriteFile(src, data[:1], 0o600))
	pool, err := sharedCompressorPool(cfg)
	require.NoError(t, err)
	initial := uploadReservation(bytes.NewReader(data[:1]), cfg, pool)
	partsBefore, bytesBefore := reservationCounters(t)

	up := &heldPartUploader{started: make(chan int64, 1), release: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, _, err := storeFileCompressed(ctx, src, cfg, 1, PutOptions{}, func(ObjectMetadata) (partUploader, error) {
			// Grow the file after Stat, before the first read.
			return up, os.WriteFile(src, data, 0o600)
		})
		done <- err
	}()

	select {
	case held := <-up.started:
		require.Greater(t, held, int64(megabyte))
		assert.Equal(t, held, uploadFrameBudget.used.Load())
		parts, extra := reservationCounters(t)
		assert.Equal(t, int64(1), parts-partsBefore, "count the part once across concurrent frames")
		assert.Equal(t, held-initial, extra-bytesBefore)
	case err := <-done:
		require.Failf(t, "upload never started", "error: %v", err)
	case <-ctx.Done():
		require.Fail(t, "the over-budget part waited on itself")
	}

	waiting, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	n, err := uploadFrameBudget.reserve(waiting, 1)
	uploadFrameBudget.release(n)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(up.release)
	require.NoError(t, <-done)
	assert.Zero(t, uploadFrameBudget.used.Load(), "overage leaked after upload")
}

//nolint:paralleltest // discards an unfinished part against the process-wide budget
func TestReadFailureReleasesOverage(t *testing.T) {
	watchFrameBudget(t, `{"uploadMiB": 1}`)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	src := filepath.Join(t.TempDir(), "source")
	require.NoError(t, os.WriteFile(src, []byte{1}, 0o600))
	info, err := os.Stat(src)
	require.NoError(t, err)
	failure := errors.New("read failed")
	data := generateSparseData(2*megabyte, megabyte, megabyte)
	in := uploadFile{io.MultiReader(bytes.NewReader(data), iotest.ErrReader(failure)), info}
	cfg := defaultCfg(CompressionZstd, 2, megabyte)

	_, _, err = compressStream(ctx, in, cfg, &memPartUploader{}, 1, nil)
	require.ErrorIs(t, err, failure)
	assert.Zero(t, uploadFrameBudget.used.Load(), "discarded frames leaked the overage")
}

//nolint:paralleltest // exercises the shared upload budget with no other streams
func TestCompressStreamSharesFrameBudget(t *testing.T) {
	watchFrameBudget(t, `{"uploadMiB": 2, "cacheMiB": 1}`)
	const frameSize = 64 * kilobyte
	data := generateSparseData(3*megabyte, frameSize, 8*kilobyte)
	cfg := defaultCfg(CompressionZstd, 2, frameSize)
	// A large part needs the whole budget to start, but this final part is small.
	cfg.MinPartSizeMB = 3
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	occupied, err := cacheFrameBudget.reserve(ctx, megabyte)
	require.NoError(t, err)
	unblockCache := sync.OnceFunc(func() { cacheFrameBudget.release(occupied) })
	defer unblockCache()
	handoff := make(chan struct{})
	sink := func(ctx context.Context, offset int64, frame []byte) {
		if offset != 0 {
			return
		}
		close(handoff)
		n, err := cacheFrameBudget.reserve(ctx, int64(cap(frame)))
		cacheFrameBudget.release(n)
		assert.NoError(t, err)
	}
	up := &heldPartUploader{started: make(chan int64, 1), release: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, _, err := compressStream(ctx, bytes.NewReader(data), cfg, up, 1, sink)
		done <- err
	}()
	select {
	case <-handoff:
	case err := <-done:
		require.Failf(t, "cache handoff never started", "error: %v", err)
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}

	duringHandoff := uploadFrameBudget.used.Load()
	small := defaultCfg(CompressionLZ4, 1, frameSize)
	other, stopOther := context.WithTimeout(ctx, 2*time.Second)
	defer stopOther()
	_, _, otherErr := compressStream(other, bytes.NewReader(data[:megabyte]), small, &memPartUploader{}, 1, nil)
	unblockCache()
	select {
	case held := <-up.started:
		assert.Equal(t, held, duringHandoff, "only the actual part must stay charged during cache admission")
	case err := <-done:
		require.Failf(t, "upload never started", "error: %v", err)
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}

	waiting, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	in := bytes.NewReader(data)
	_, _, err = compressStream(waiting, in, cfg, &memPartUploader{}, 1, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "upload frame budget")
	require.ErrorContains(t, err, fmt.Sprintf("limit: %d bytes, in use: %d bytes", 2*megabyte, duringHandoff))
	assert.Positive(t, in.Len(), "a blocked upload consumed its entire input")

	close(up.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}
	require.NoError(t, otherErr, "a blocked cache handoff must not keep unused upload capacity")
	_, _, err = compressStream(ctx, bytes.NewReader(data), cfg, &memPartUploader{}, 1, nil)
	require.NoError(t, err, "all capacity must be available again")
	assert.Zero(t, uploadFrameBudget.used.Load())
	assert.Zero(t, cacheFrameBudget.used.Load())
}

//nolint:paralleltest // fills the upload queue and reads the process-wide held byte counter
func TestCompressStreamReleasesQueuedPartsOnFailure(t *testing.T) {
	watchFrameBudget(t, `{"uploadMiB": 16}`)
	cfg := defaultCfg(CompressionZstd, 1, 64*kilobyte)
	cfg.MinPartSizeMB = 1
	data := generateSparseData(8*megabyte, cfg.FrameSize(), cfg.FrameSize())
	base := uploadFramesHeldValue(t)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	up := &heldPartUploader{started: make(chan int64, 1), release: make(chan struct{}), err: errors.New("upload failed")}
	done := make(chan error, 1)
	go func() {
		_, _, err := compressStream(ctx, bytes.NewReader(data), cfg, up, 1, nil)
		done <- err
	}()

	// With one worker, each part holds at most 17 incompressible frames.
	// At 4.5 MiB the fifth part has started: part 2 waits for an upload
	// slot and parts 3 and 4 are queued. The drain must discard part 4.
	require.Eventually(t, func() bool {
		v, err := collectUploadFramesHeld(ctx)

		return err == nil && v-base >= 4*megabyte+megabyte/2
	}, 5*time.Second, time.Millisecond)
	close(up.release)
	select {
	case err := <-done:
		require.ErrorIs(t, err, up.err)
		require.NotErrorIs(t, err, context.Canceled, "an internally cancelled worker must not prevent retries")
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}
	assert.Equal(t, base, uploadFramesHeldValue(t))
	assert.Zero(t, uploadFrameBudget.used.Load(), "queued parts leaked capacity")
}

//nolint:paralleltest // enables the shared cache limit during a multipart upload
func TestCompressStreamFailureUnblocksCache(t *testing.T) {
	source := watchFrameBudget(t, "")
	cfg := defaultCfg(CompressionZstd, 1, megabyte)
	cfg.MinPartSizeMB = 1
	data := generateSparseData(2*megabyte+1, megabyte, megabyte)
	up := &heldPartUploader{
		started: make(chan int64, 1),
		release: make(chan struct{}),
		err:     fmt.Errorf("upload failed: %w", context.DeadlineExceeded),
	}
	callerCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var occupied int64
	defer func() { cacheFrameBudget.release(occupied) }()
	sink := func(ctx context.Context, _ int64, frame []byte) {
		// The short final frame arrives after at least one part has been submitted.
		if len(frame) >= megabyte {
			return
		}
		source.Update(source.Flag(featureflags.UploadFrameBudgetFlag.Key()).ValueForAll(ldvalue.Parse([]byte(`{"cacheMiB":1}`))))
		require.Eventually(t, func() bool { return cacheFrameBudget.limit.Load() == megabyte }, time.Second, time.Millisecond)
		var err error
		occupied, err = cacheFrameBudget.reserve(callerCtx, megabyte)
		require.NoError(t, err)
		close(up.release)
		n, err := cacheFrameBudget.reserve(ctx, int64(cap(frame)))
		cacheFrameBudget.release(n)
		assert.ErrorIs(t, err, context.Canceled)
	}

	_, _, err := compressStream(callerCtx, bytes.NewReader(data), cfg, up, 2, sink)
	require.ErrorIs(t, err, up.err)
	require.NotErrorIs(t, err, context.Canceled, "a failed upload must remain retryable")
	assert.NotContains(t, err.Error(), "frame budget")
	assert.NoError(t, callerCtx.Err(), "the cache wait lasted until the caller timed out")
}

func TestUploadLoopPreservesFailureWithoutReservation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	work, workCtx := errgroup.WithContext(ctx)
	// A cache-only upload has no part reservation. Its queued worker stops
	// when an earlier upload fails, not because the caller cancelled.
	p, compressCtx := newPart(2, workCtx, 1)
	p.compress.Go(func() error {
		<-compressCtx.Done()

		return compressCtx.Err()
	})
	q := make(chan *part, 1)
	q <- p
	close(q)
	failure := errors.New("upload failed")
	work.Go(func() error { return failure })

	_, err := uploadLoop(ctx, workCtx, cancel, q, work, &memPartUploader{}, nil, newHeldFrames(CompressionZstd))
	require.ErrorIs(t, err, failure)
	assert.NotErrorIs(t, err, context.Canceled, "internal cancellation would suppress retries")
}

func TestUploadLoopPreservesCompressionFailure(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	work, workCtx := errgroup.WithContext(ctx)
	work.Go(func() error {
		<-workCtx.Done()

		return workCtx.Err()
	})
	failure := errors.New("compression failed")
	p, _ := newPart(1, workCtx, 1)
	p.compress.Go(func() error { return failure })
	q := make(chan *part, 1)
	q <- p
	close(q)

	_, err := uploadLoop(ctx, workCtx, cancel, q, work, &memPartUploader{}, nil, newHeldFrames(CompressionZstd))
	require.ErrorIs(t, err, failure)
	assert.NotErrorIs(t, err, context.Canceled, "cancelling the reader must not suppress retries")
}

//nolint:paralleltest // changes the process-wide upload budget
func TestCompressStreamCancelledBeforeCommit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		flag    string
		wantErr error
	}{
		{name: "unset preserves uploader completion"},
		{name: "off preserves uploader completion", flag: `{"uploadMiB": 0, "cacheMiB": 0}`},
		{name: "cancelled during handoff", flag: `{"uploadMiB": 64}`, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			watchFrameBudget(t, tc.flag)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			// The final cache handoff cancels after the reader has finished.
			sink := func(context.Context, int64, []byte) { cancel() }
			cfg := defaultCfg(CompressionZstd, 1, 64*kilobyte)
			_, _, err := compressStream(ctx, bytes.NewReader([]byte("final frame")), cfg, &memPartUploader{}, 1, sink)
			require.ErrorIs(t, err, tc.wantErr)
			assert.Zero(t, uploadFrameBudget.used.Load(), "a cancelled handoff must release the remaining charge")
		})
	}
}

//nolint:paralleltest // changes the shared cache limit during the final handoff
func TestFSUploadCanceledDuringCacheAdmission(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "source")
	dst := &fsObject{path: filepath.Join(dir, "destination")}
	require.NoError(t, os.WriteFile(src, []byte("new contents"), 0o600))
	require.NoError(t, os.WriteFile(dst.path, []byte("original"), 0o600))

	flags := NewMockFeatureFlagsClient(t)
	flags.EXPECT().IntFlag(mock.Anything, mock.Anything).Return(1)
	cache := cachedSeekable{path: dir, flags: flags}
	writeFrame := cache.frameSink(t.Context(), CompressionZstd)
	callerCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sink := func(ctx context.Context, offset int64, frame []byte) {
		// Enable the limit after the reader finishes. Another upload owns all
		// capacity until this handoff is cancelled.
		cacheFrameBudget.setLimit(megabyte)
		defer cacheFrameBudget.setLimit(0)
		held, err := cacheFrameBudget.reserve(ctx, megabyte)
		require.NoError(t, err)
		defer cacheFrameBudget.release(held)
		timer := time.AfterFunc(50*time.Millisecond, cancel)
		defer timer.Stop()
		writeFrame(ctx, offset, frame)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	}

	cfg := defaultCfg(CompressionZstd, 1, 64*kilobyte)
	_, _, err := dst.StoreFile(callerCtx, src, WithCompressConfig(cfg), WithFrameSink(sink))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "cache frame budget")
	require.ErrorContains(t, err, fmt.Sprintf("limit: %d bytes, in use: %d bytes", megabyte, megabyte))
	data, err := os.ReadFile(dst.path)
	require.NoError(t, err)
	assert.Equal(t, "original", string(data))
	assert.NoFileExists(t, SizeSidecar(dst.path))
}

//nolint:paralleltest // holds the shared cache budget until the upload times out
func TestCompressStreamCacheBudgetDeadline(t *testing.T) {
	watchFrameBudget(t, `{"cacheMiB": 1}`)
	flags := NewMockFeatureFlagsClient(t)
	flags.EXPECT().IntFlag(mock.Anything, mock.Anything).Return(1)
	cache := cachedSeekable{path: t.TempDir(), flags: flags}
	sink := cache.frameSink(t.Context(), CompressionZstd)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	held, err := cacheFrameBudget.reserve(ctx, megabyte)
	require.NoError(t, err)
	defer cacheFrameBudget.release(held)

	// The uploader also returns the expired context after the cache handoff.
	up := &heldPartUploader{started: make(chan int64, 1), release: make(chan struct{})}
	cfg := defaultCfg(CompressionZstd, 1, 64*kilobyte)
	_, _, err = compressStream(ctx, bytes.NewReader([]byte("final frame")), cfg, up, 1, sink)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "cache frame budget")
}

//nolint:paralleltest // occupies all but one byte of the shared cache budget
func TestCacheFrameBudgetCancellation(t *testing.T) {
	watchFrameBudget(t, `{"cacheMiB": 1}`)
	flags := NewMockFeatureFlagsClient(t)
	flags.EXPECT().IntFlag(mock.Anything, mock.Anything).Return(1)
	c := cachedSeekable{path: t.TempDir(), flags: flags}
	sink := c.frameSink(t.Context(), CompressionZstd)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	before := readBudgetSample(t, "cache")
	occupied, err := cacheFrameBudget.reserve(ctx, megabyte-1)
	require.NoError(t, err)
	defer cacheFrameBudget.release(occupied)

	waiting, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stop()
	sink(waiting, 0, make([]byte, 1, 2))
	require.ErrorIs(t, waiting.Err(), context.DeadlineExceeded)
	blocked := readBudgetSample(t, "cache")
	assert.GreaterOrEqual(t, blocked.attempts-before.attempts, int64(2), "include immediate and timed-out reservations")
	assert.Greater(t, blocked.waits, before.waits)
	assert.Equal(t, occupied, blocked.reserved, "a timed-out wait never acquired bytes")

	sink(ctx, 1, []byte{42})
	finished := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-ctx.Done():
		require.NoError(t, ctx.Err())
	}
	assert.NoFileExists(t, makeFrameFilename(c.path, Range{Length: 1}))
	data, err := os.ReadFile(makeFrameFilename(c.path, Range{Offset: 1, Length: 1}))
	require.NoError(t, err)
	assert.Equal(t, []byte{42}, data)
	assert.Equal(t, occupied, readBudgetSample(t, "cache").reserved, "the completed cache write must release its bytes")
	held, err := cacheFrameBudget.reserve(ctx, 1)
	require.NoError(t, err, "cache write leaked capacity")
	cacheFrameBudget.release(held)
}

type stalledUpload struct {
	memPartUploader

	wait func()
}

func (u *stalledUpload) UploadPart(context.Context, int, ...[]byte) error {
	if u.wait != nil {
		u.wait()
	}

	return nil
}

func BenchmarkUploadFrames(b *testing.B) {
	for _, tc := range []struct {
		name string
		flag string
	}{
		{name: "Off"},
		{name: "On", flag: `{"uploadMiB": 1024, "cacheMiB": 128}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			watchFrameBudget(b, tc.flag)
			benchmarkUploadFrames(b)
		})
	}
}

func benchmarkUploadFrames(b *testing.B) {
	b.Helper()

	const frameSize = DefaultCompressFrameSize
	cfg := defaultCfg(CompressionZstd, 4, frameSize)
	b.Run("Compressible", func(b *testing.B) {
		data := generateSparseData(90*megabyte, frameSize, frameSize*2/9)
		b.SetBytes(int64(len(data)))
		b.ReportAllocs()
		for b.Loop() {
			_, _, err := compressStream(b.Context(), bytes.NewReader(data), cfg, &stalledUpload{}, 16, nil)
			require.NoError(b, err)
		}
	})
	b.Run("Stalled", func(b *testing.B) {
		data := generateSparseData(400*megabyte, frameSize, frameSize)
		heldMetricsReader()
		b.ReportAllocs()
		var sum int64
		for b.Loop() {
			var sampleErr error
			wait := sync.OnceFunc(func() {
				time.Sleep(2 * time.Second)
				var held int64
				held, sampleErr = collectUploadFramesHeld(b.Context())
				sum += held
			})
			var uploads errgroup.Group
			for range 4 {
				uploads.Go(func() error {
					_, _, err := compressStream(b.Context(), bytes.NewReader(data), cfg, &stalledUpload{wait: wait}, 16, nil)

					return err
				})
			}
			require.NoError(b, uploads.Wait())
			require.NoError(b, sampleErr)
		}
		b.ReportMetric(float64(sum)/float64(b.N)/megabyte, "MiB-held")
	})
}
