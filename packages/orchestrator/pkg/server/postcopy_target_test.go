//go:build linux

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	templatemocks "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/mocks"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	orchestratormocks "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator/mocks"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// copyDiff is a payload's diff that records what is sliced from it. It
// fails the first Slice of each chunk in failOnce, and with hang answers
// none until its caller leaves.
type copyDiff struct {
	build.NoDiff

	hang     bool
	failOnce map[int64]bool
	slices   []int64
	lengths  []int64
	demand   int
}

func (d *copyDiff) Slice(ctx context.Context, off, length int64, _ *storage.FrameTable) ([]byte, error) {
	d.slices = append(d.slices, off)
	d.lengths = append(d.lengths, length)
	if !storage.IsBackgroundRead(ctx) {
		d.demand++
	}
	if d.hang {
		<-ctx.Done()

		return nil, ctx.Err()
	}
	if d.failOnce[off] {
		delete(d.failOnce, off)

		return nil, errors.New("stream broke")
	}

	return make([]byte, length), nil
}

// The copy asks for every chunk in turn, as background reads, and asks again
// for one whose fetch failed before it moves on.
func TestCheckpointCopyAsksAgainForAChunkThatFailed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := &postCopyRestore{}
		chunk := int64(storage.MemoryChunkSize)
		diff := &copyDiff{failOnce: map[int64]bool{2 * chunk: true}}
		payload := checkpointPayload{name: storage.MemfileName, size: 3*chunk + 100, diff: diff}

		start := time.Now()
		require.True(t, r.copyPayload(t.Context(), payload))
		assert.Equal(t, []int64{0, chunk, 2 * chunk, 2 * chunk, 3 * chunk}, diff.slices)
		assert.Equal(t, 100*time.Millisecond, time.Since(start), "it waits before it asks again")
		assert.Equal(t, []int64{chunk, chunk, chunk, chunk, 100}, diff.lengths, "the last chunk ends with the payload")
		assert.Zero(t, diff.demand, "every copy read is a background read")

		stopped, cancel := context.WithCancel(t.Context())
		cancel()
		untouched := &copyDiff{}
		assert.False(t, r.copyPayload(stopped, checkpointPayload{name: storage.RootfsName, size: chunk, diff: untouched}), "a closed restore stops the copy")
		assert.Empty(t, untouched.slices)
	})
}

// restoreUnderTest is a restore of an empty checkpoint from source, in
// state. Its template closes once, and never under a running copy.
func restoreUnderTest(t *testing.T, source orchestrator.ChunkServiceClient, state restoreState) *postCopyRestore {
	t.Helper()
	template := templatemocks.NewMockTemplate(t)
	copyCtx, cancelCopy := context.WithCancel(t.Context())
	r := &postCopyRestore{
		server:  &Server{info: &service.ServiceInfo{}, shutdownCtx: t.Context()},
		buildID: uuid.New(), source: source, template: template, state: state,
		cancelCopy: cancelCopy, copyDone: make(chan struct{}), complete: func() {},
	}
	var copying atomic.Bool
	r.runCopy = func() {
		copying.Store(true)
		r.copy(copyCtx)
		copying.Store(false)
	}
	template.EXPECT().Close(mock.Anything).Run(func(context.Context) {
		assert.False(t, copying.Load(), "the template closed under a running copy")
	}).Return(nil).Once()

	return r
}

func TestCopiedReceiptSurvivesSandboxClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		remote := orchestratormocks.NewMockChunkServiceClient(t)
		r := restoreUnderTest(t, remote, restoreServed)
		request := &orchestrator.ConfirmCheckpointCopiedRequest{BuildId: r.buildID.String()}
		dropReply := make(chan struct{})
		firstAttempt := make(chan struct{})
		remote.EXPECT().ConfirmCheckpointCopied(mock.Anything, request).
			Run(func(ctx context.Context, _ *orchestrator.ConfirmCheckpointCopiedRequest, _ ...grpc.CallOption) {
				close(firstAttempt)
				select {
				case <-dropReply:
				case <-ctx.Done():
				}
			}).Return(nil, status.Error(codes.Unavailable, "reply lost")).Once()
		remote.EXPECT().ConfirmCheckpointCopied(mock.Anything, request).
			Return(&orchestrator.ConfirmCheckpointCopiedResponse{}, nil).Once()

		r.start()
		<-firstAttempt
		r.close(t.Context())
		assert.EqualValues(t, 1, r.server.info.OutstandingWork(), "the worker still owns the receipt after closing the sandbox")
		close(dropReply)
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Zero(t, r.server.info.OutstandingWork(), "successful retry releases the worker")
	})
}

// A restore that received the template owes the source one confirmation:
// that it copied the checkpoint, or that its execution stopped first.
func TestClosedRestoreTellsTheSourceOnce(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		state     restoreState
		finishing bool // the copy holds everything, and close runs first
		stopped   bool
		answer    error
	}{
		"a restore that never received the template": {state: restoreInstalled},
		"a sandbox that ended before the copy":       {state: restoreServed, stopped: true},
		"a sandbox that ended during the copy":       {state: restoreCopying, stopped: true},
		"a sandbox that ended as the copy finished":  {state: restoreCopying, finishing: true, stopped: true},
		"a sandbox that ended after the copy":        {state: restoreCopied},
		"a source that no longer holds the checkpoint is not asked again": {
			state: restoreServed, stopped: true, answer: status.Error(codes.FailedPrecondition, "no such checkpoint"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				remote := orchestratormocks.NewMockChunkServiceClient(t)
				r := restoreUnderTest(t, remote, min(tc.state, restoreServed))
				confirm := func(stopped bool, answer error) {
					remote.EXPECT().ConfirmCheckpointCopied(mock.Anything, &orchestrator.ConfirmCheckpointCopiedRequest{
						BuildId: r.buildID.String(), ExecutionStopped: stopped,
					}).Return(&orchestrator.ConfirmCheckpointCopiedResponse{}, answer).Once()
				}
				if tc.stopped {
					confirm(true, tc.answer)
				}
				switch {
				case tc.finishing:
					run, closing := r.runCopy, make(chan struct{})
					r.runCopy = func() {
						<-closing
						run()
					}
					r.start()
					go r.close(t.Context())
					synctest.Wait()
					close(closing)
				case tc.state == restoreCopying:
					r.payloads = []checkpointPayload{{name: storage.MemfileName, size: 1, diff: &copyDiff{hang: true}}}
					r.start()
					synctest.Wait()
				case tc.state == restoreCopied:
					confirm(false, nil)
					r.start()
					<-r.copyDone
				}
				r.close(t.Context())
				r.close(t.Context())
				r.start() // A copy never starts once the sandbox ended.
				time.Sleep(time.Minute)
				synctest.Wait()
				assert.Zero(t, r.server.info.OutstandingWork())
			})
		})
	}
}

// A restore that fails before any VM received the template says so, so its
// caller may try again.
func TestFailedInstallIsNotRestored(t *testing.T) {
	t.Parallel()
	for name, buildID := range map[string]string{
		"a build ID that does not parse": "not-a-build",
		"a node without a peer registry": uuid.NewString(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, _, err := (&Server{}).RestorePostCopy(t.Context(), &orchestrator.SandboxConfig{}, buildID, "lifecycle", time.Time{}, time.Time{})
			require.ErrorIs(t, err, ErrPostCopyNotRestored)
		})
	}
}

func TestReceiptDeliveryEndsWithTheWorker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		remote := orchestratormocks.NewMockChunkServiceClient(t)
		remote.EXPECT().ConfirmCheckpointCopied(mock.Anything, mock.Anything).Return(nil, status.Error(codes.Unavailable, "source gone"))
		r := restoreUnderTest(t, remote, restoreServed)
		shutdown, shutDown := context.WithCancel(t.Context())
		defer shutDown()
		r.server.shutdownCtx = shutdown

		r.close(t.Context())
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.EqualValues(t, 1, r.server.info.OutstandingWork(), "the delivery goes on while the worker runs")
		shutDown()
		synctest.Wait()
		assert.Zero(t, r.server.info.OutstandingWork())
	})
}

func TestCheckpointCopyWaitsForBothLocalPayloads(t *testing.T) {
	t.Parallel()
	flags, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(t.Context()) })
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		copyCtx, cancelCopy := context.WithCancel(ctx)
		defer cancelCopy()

		buildID := uuid.New()
		peer := orchestratormocks.NewMockChunkServiceClient(t)
		provider := peerclient.NewCheckpointProvider(copyCtx, nil, peer, buildID.String(), peerclient.NewCheckpointBandwidth())
		store, err := build.NewDiffStore(cfg.Config{}, flags, t.TempDir(), time.Hour, 0)
		require.NoError(t, err)
		metrics, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
		require.NoError(t, err)
		complete := make(chan struct{})
		r := &postCopyRestore{
			server: &Server{info: &service.ServiceInfo{}, shutdownCtx: ctx}, buildID: buildID, source: peer,
			cancelCopy: cancelCopy, copyDone: make(chan struct{}),
			complete: func() { close(complete) }, state: restoreServed,
		}
		r.runCopy = func() { r.copy(copyCtx) }
		allocate := func(fileType build.DiffType, size int64) *sbxtemplate.Storage {
			t.Helper()
			peer.EXPECT().GetBuildFileSize(mock.Anything, &orchestrator.GetBuildFileSizeRequest{BuildId: buildID.String(), Name: string(fileType)}).
				Return(&orchestrator.GetBuildFileSizeResponse{TotalSize: size}, nil).Once()
			h, err := header.NewHeader(&header.Metadata{
				Version: header.MetadataVersionV5, BuildId: buildID, BaseBuildId: buildID,
				Size: uint64(size), BlockSize: uint64(header.PageSize), Generation: 1,
			}, nil)
			require.NoError(t, err)
			device, err := sbxtemplate.NewStorage(ctx, store, buildID.String(), fileType, h, provider, metrics)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, device.Close()) })
			require.NoError(t, r.allocate(ctx, string(fileType), size, device, false))
			path, err := r.payloads[len(r.payloads)-1].diff.CachePath(ctx)
			require.NoError(t, err)
			var stat unix.Stat_t
			require.NoError(t, unix.Stat(path, &stat))
			assert.GreaterOrEqual(t, stat.Blocks*512, size, "the payload's file is allocated whole before the guest runs")

			return device
		}
		rangeStream := func(data []byte) orchestrator.ChunkService_ReadAtBuildSeekableClient {
			stream := orchestratormocks.NewMockChunkService_ReadAtBuildSeekableClient(t)
			stream.EXPECT().Recv().Return(&orchestrator.ReadAtBuildSeekableResponse{Data: data}, nil).Once()
			stream.EXPECT().Recv().Return(nil, io.EOF).Once()

			return stream
		}
		assertBytes := func(device *sbxtemplate.Storage, want []byte) {
			t.Helper()
			got := make([]byte, len(want))
			n, err := device.ReadAt(ctx, got, 0)
			require.NoError(t, err)
			require.Equal(t, len(want), n)
			assert.Equal(t, want, got)
		}

		require.NoError(t, r.allocate(ctx, storage.RootfsName, 0, nil, false))
		require.Empty(t, r.payloads, "an empty payload has no diff to copy")
		ramBytes := bytes.Repeat([]byte{0xa1}, header.PageSize)
		diskBytes := append(bytes.Repeat([]byte{0xb2}, header.PageSize), bytes.Repeat([]byte{0xc3}, header.PageSize)...)
		ram := allocate(build.Memfile, int64(len(ramBytes)))
		disk := allocate(build.Rootfs, int64(len(diskBytes)))
		peer.EXPECT().ReadAtBuildSeekable(mock.Anything, &orchestrator.ReadAtBuildSeekableRequest{
			BuildId: buildID.String(), Name: storage.MemfileName, Length: int64(len(ramBytes)),
		}).Return(rangeStream(ramBytes), nil).Once()
		assertBytes(ram, ramBytes) // The guest fetched RAM before the background scan.

		diskRead := &orchestrator.ReadAtBuildSeekableRequest{
			BuildId: buildID.String(), Name: storage.RootfsName, Length: int64(len(diskBytes)), Background: true,
		}
		peer.EXPECT().ReadAtBuildSeekable(mock.Anything, diskRead).
			Return(rangeStream(diskBytes[:header.PageSize]), nil).Once()
		retry := make(chan struct{})
		serveDisk := make(chan struct{})
		peer.EXPECT().ReadAtBuildSeekable(mock.Anything, diskRead).
			Run(func(ctx context.Context, _ *orchestrator.ReadAtBuildSeekableRequest, _ ...grpc.CallOption) {
				close(retry)
				select {
				case <-serveDisk:
				case <-ctx.Done():
				}
			}).Return(rangeStream(diskBytes), nil).Once()
		received := make(chan struct{})
		peer.EXPECT().ConfirmCheckpointCopied(mock.Anything, &orchestrator.ConfirmCheckpointCopiedRequest{BuildId: buildID.String()}).
			Run(func(context.Context, *orchestrator.ConfirmCheckpointCopiedRequest, ...grpc.CallOption) {
				close(received)
			}).
			Return(&orchestrator.ConfirmCheckpointCopiedResponse{}, nil).Once()
		r.start()
		select {
		case <-r.copyDone:
			require.Fail(t, "copy finished without retrying the short disk read")
		case <-retry:
		}
		synctest.Wait()
		assert.False(t, ram.NodeLocalDiffPending())
		assert.True(t, disk.NodeLocalDiffPending(), "a short read must leave disk dependent on the source")
		select {
		case <-received:
			assert.Fail(t, "source received a successful copy receipt before disk arrived")
		default:
		}
		close(serveDisk)
		<-r.copyDone
		<-received
		<-complete
		assert.False(t, disk.NodeLocalDiffPending())
		assertBytes(ram, ramBytes)
		assertBytes(disk, diskBytes) // Every allowed peer read already ran.
	})
}

// The hugepage fetch flag decides once, for the copy, both how this node
// caches a memfile backed by hugepages and how it asks the source for it.
// Off, a guest's read takes the 4 MiB chunk it falls in, and the copy reads
// the rest in 256 KiB background streams. On, a guest's read takes its own
// page, and the copy reads every other page in one background stream.
func TestCheckpointHugepageFetchFollowsItsFlag(t *testing.T) {
	t.Parallel()
	const page = int64(header.HugepageSize)
	type request struct {
		offset, length int64
		background     bool
	}
	var segments []request
	for off := 2 * page; off < 3*page; off += 256 << 10 {
		segments = append(segments, request{off, 256 << 10, true})
	}
	payload := make([]byte, 3*page)
	for i := range payload {
		payload[i] = byte(i*7 + i>>12 + i>>21)
	}
	for name, tc := range map[string]struct {
		on   bool
		want []request
	}{
		"off": {want: append([]request{{0, 2 * page, false}}, segments...)},
		"on":  {on: true, want: []request{{page, page, false}, {0, page, true}, {2 * page, page, true}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := ldtestdata.DataSource()
			source.Update(source.Flag(featureflags.MigrationCheckpointHugepageFetch.Key()).VariationForAll(tc.on))
			flags, err := featureflags.NewClientWithDatasource(source)
			require.NoError(t, err)
			t.Cleanup(func() { _ = flags.Close(t.Context()) })
			ctx := t.Context()

			buildID := uuid.New()
			var askedMu sync.Mutex
			var asked []request
			peer := orchestratormocks.NewMockChunkServiceClient(t)
			peer.EXPECT().GetBuildFileSize(mock.Anything, &orchestrator.GetBuildFileSizeRequest{BuildId: buildID.String(), Name: storage.MemfileName}).
				Return(&orchestrator.GetBuildFileSizeResponse{TotalSize: 3 * page}, nil).Once()
			peer.EXPECT().ReadAtBuildSeekable(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, req *orchestrator.ReadAtBuildSeekableRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[orchestrator.ReadAtBuildSeekableResponse], error) {
					askedMu.Lock()
					asked = append(asked, request{req.GetOffset(), req.GetLength(), req.GetBackground()})
					askedMu.Unlock()
					stream := orchestratormocks.NewMockChunkService_ReadAtBuildSeekableClient(t)
					stream.EXPECT().Recv().Return(&orchestrator.ReadAtBuildSeekableResponse{Data: payload[req.GetOffset() : req.GetOffset()+req.GetLength()]}, nil).Once()
					stream.EXPECT().Recv().Return(nil, io.EOF).Once()

					return stream, nil
				})
			provider := peerclient.NewCheckpointProvider(ctx, nil, peer, buildID.String(), peerclient.NewCheckpointBandwidth())
			h, err := header.NewHeader(&header.Metadata{
				Version: header.MetadataVersionV5, BuildId: buildID, BaseBuildId: buildID,
				Size: uint64(len(payload)), BlockSize: uint64(page), Generation: 1,
			}, nil)
			require.NoError(t, err)
			hugepageChunks := (&Server{featureFlags: flags}).useHugepageFetch(ctx, provider, h)
			assert.Equal(t, tc.on, hugepageChunks)

			store, err := build.NewDiffStore(cfg.Config{}, flags, t.TempDir(), time.Hour, 0)
			require.NoError(t, err)
			metrics, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
			require.NoError(t, err)
			device, err := sbxtemplate.NewStorage(ctx, store, buildID.String(), build.Memfile, h, provider, metrics)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, device.Close()) })
			r := &postCopyRestore{buildID: buildID}
			require.NoError(t, r.allocate(ctx, storage.MemfileName, int64(len(payload)), device, hugepageChunks))

			// A guest reads in the second page before the copy starts.
			_, err = device.ReadAt(ctx, make([]byte, header.PageSize), page+header.PageSize)
			require.NoError(t, err)
			require.True(t, r.copyPayload(ctx, r.payloads[0]))
			got := make([]byte, len(payload))
			_, err = device.ReadAt(ctx, got, 0)
			require.NoError(t, err)
			assert.Equal(t, payload, got)
			assert.Equal(t, tc.want, asked, "each byte of the payload was asked for once")
		})
	}
}

func TestRestoreWaitsForCapacityUntilItsDeadline(t *testing.T) {
	t.Parallel()
	short := error(&buildDiskShortError{})
	for name, tc := range map[string]struct {
		failure  error // of every attempt in the first three seconds
		timeout  time.Duration
		cancel   time.Duration
		attempts int
		wantErr  error
	}{
		// Attempts at 0, 0.1, 0.3, 0.7, 1.5 and 3.1 s.
		"a shortage that passes":        {failure: short, timeout: 10 * time.Second, attempts: 6},
		"a shortage that outlasts it":   {failure: short, timeout: 350 * time.Millisecond, attempts: 3, wantErr: context.DeadlineExceeded},
		"an attempt that is cancelled":  {failure: short, timeout: time.Second, cancel: 50 * time.Millisecond, attempts: 1, wantErr: context.Canceled},
		"a failure that is no shortage": {failure: unix.EACCES, timeout: time.Second, attempts: 1, wantErr: unix.EACCES},
		"a context with no deadline":    {failure: short, attempts: 1, wantErr: short},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.timeout > 0 {
					ctx, cancel = context.WithTimeout(ctx, tc.timeout)
					defer cancel()
				}
				if tc.cancel > 0 {
					time.AfterFunc(tc.cancel, cancel)
				}
				restored, attempts, freeAt := &postCopyRestore{}, 0, time.Now().Add(3*time.Second)
				got, err := waitForCapacity(ctx, isCheckpointAllocationShortage, func() (*postCopyRestore, error) {
					attempts++
					if time.Now().Before(freeAt) {
						return nil, tc.failure
					}

					return restored, nil
				})
				assert.Equal(t, tc.attempts, attempts)
				if tc.wantErr == nil {
					require.NoError(t, err)
					require.Same(t, restored, got)

					return
				}
				require.ErrorIs(t, err, tc.wantErr)
				require.ErrorIs(t, err, tc.failure, "the error names what the node was short of")
			})
		})
	}
}

func TestCapacityShortages(t *testing.T) {
	t.Parallel()
	hugePages := retryableHugePageError{status.Error(codes.ResourceExhausted, "a sandbox is still stopping")}
	for name, tc := range map[string]struct {
		err             error
		disk, hugePages bool
	}{
		"a refused disk reservation":           {err: fmt.Errorf("reserve: %w", &buildDiskShortError{}), disk: true},
		"a write to a full disk":               {err: fmt.Errorf("fallocate: %w", unix.ENOSPC), disk: true},
		"hugepages a stopping sandbox returns": {err: fmt.Errorf("restore: %w", hugePages), hugePages: true},
		"another refusal with the same code":   {err: status.Error(codes.ResourceExhausted, "a different start constraint")},
		"another write failure":                {err: fmt.Errorf("fallocate: %w", unix.EACCES)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.disk, isCheckpointAllocationShortage(tc.err))
			assert.Equal(t, tc.hugePages, isRetryableHugePageRefusal(tc.err))
		})
	}
}

func TestCheckpointDiskAdmissionHoldsNothing(t *testing.T) {
	t.Parallel()
	const mib = 1 << 20
	server := &Server{featureFlags: &featureflags.Client{}, buildDisk: &buildDisk{available: func() (int64, error) { return 500 * mib, nil }}}
	require.ErrorIs(t, server.AdmitCheckpointDisk(t.Context(), 460*mib), ErrCheckpointDiskShort)
	require.NoError(t, server.AdmitCheckpointDisk(t.Context(), 300*mib))
	require.Zero(t, server.buildDisk.reserved.Load(), "an advisory estimate leaves no reservation")

	// A filesystem whose free space cannot be read is no shortage.
	unreadable := &Server{featureFlags: &featureflags.Client{}, buildDisk: &buildDisk{available: func() (int64, error) { return 0, errors.New("statfs failed") }}}
	err := unreadable.AdmitCheckpointDisk(t.Context(), 300*mib)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrCheckpointDiskShort)
}

// The worker's receive budget follows its flag from startup and at each
// refresh: a paced read asks for less than its range, an unpaced one for all.
// A value it cannot read keeps the last rate.
func TestCheckpointReceiveBudgetFollowsItsFlag(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		source := ldtestdata.DataSource()
		flag := source.Flag(featureflags.MigrationCheckpointReceiveMiBps.Key())
		source.Update(flag.ValueForAll(ldvalue.Int(1)))
		server, _ := newSandboxLimitTestServer(t, t.Context(), source)

		const length = 1 << 20
		var asked []int64
		peer := orchestratormocks.NewMockChunkServiceClient(t)
		peer.EXPECT().ReadAtBuildSeekable(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *orchestrator.ReadAtBuildSeekableRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[orchestrator.ReadAtBuildSeekableResponse], error) {
				asked = append(asked, req.GetLength())
				stream := orchestratormocks.NewMockChunkService_ReadAtBuildSeekableClient(t)
				stream.EXPECT().Recv().Return(&orchestrator.ReadAtBuildSeekableResponse{Data: []byte{0}}, nil).Once()

				return stream, nil
			})
		seekable, err := peerclient.NewCheckpointProvider(t.Context(), nil, peer, "build-1", server.checkpointReceiveBandwidth).
			OpenSeekable(t.Context(), "build-1/"+storage.MemfileName)
		require.NoError(t, err)
		openRange := func() {
			t.Helper()
			reader, _, err := seekable.OpenRangeReader(t.Context(), 0, length, nil)
			require.NoError(t, err)
			_, err = reader.Close(t.Context())
			require.NoError(t, err)
		}

		refresh := func(value ldvalue.Value) {
			source.Update(flag.ValueForAll(value))
			time.Sleep(nodeLimitsRefreshInterval)
			synctest.Wait()
		}

		openRange()
		refresh(ldvalue.String("fast"))
		openRange()
		refresh(ldvalue.Int(0))
		openRange()
		require.Len(t, asked, 3)
		assert.Less(t, asked[0], int64(length), "the flag's budget paces the read")
		assert.Less(t, asked[1], int64(length), "a value of the wrong type keeps the last rate")
		assert.Equal(t, int64(length), asked[2], "the refresh turned the budget off")
	})
}
