//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/retry"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	// copyChunkSize is what the background copy fetches at once: one chunk
	// of an uncompressed payload, the unit a guest's read fetches too, or two
	// pages of a memfile fetched a hugepage at a time, one after the other.
	copyChunkSize = storage.MemoryChunkSize
	// copyRetryMax caps the wait between retries for capacity, a missing
	// chunk, or delivery of a confirmation.
	copyRetryMax = 5 * time.Second
	// Give a stopping sandbox time to free disk space or huge pages
	// without keeping the source paused for the whole restore attempt.
	capacityWait = 10 * time.Second
)

// confirmRetryPolicy bounds the delivery of a confirmation to the source,
// which answers for a checkpoint it released for receiptRetention.
var confirmRetryPolicy = retry.Policy{
	TotalBudget:    receiptRetention,
	AttemptTimeout: 10 * time.Second,
	InitialBackoff: 100 * time.Millisecond,
	MaxBackoff:     copyRetryMax,
	Multiplier:     2,
}

// copyDurationBuckets reach ten minutes: the source's bandwidth limit paces
// a copy, so it lasts far longer than the default buckets cover.
var copyDurationBuckets = metric.WithExplicitBucketBoundaries(1, 10, 100, 500, 1000, 5000, 10000, 30000, 60000, 300000, 600000)

var (
	checkpointCopyDuration = utils.Must(harvestMeter.Int64Histogram("orchestrator.migration.checkpoint.copy_duration",
		metric.WithDescription("Time from the start of a post-copy checkpoint's copy until it was copied whole, or the copy ended without it"),
		metric.WithUnit("ms"), copyDurationBuckets))
	checkpointPayloadCopyDuration = utils.Must(harvestMeter.Int64Histogram("orchestrator.migration.checkpoint.payload_copy_duration",
		metric.WithDescription("Time copying one payload of a post-copy checkpoint, including retries and waits for reads shared with the guest"),
		metric.WithUnit("ms"), copyDurationBuckets))
)

// ErrPostCopyNotRestored says no target VM was started and the same
// authorized operation may retry reading or allocating the checkpoint.
var ErrPostCopyNotRestored = errors.New("the post-copy checkpoint was not installed")

// ErrCheckpointDiskShort says the build filesystem's free space, less what
// is reserved and the headroom, cannot take a checkpoint now. A filesystem
// whose free space could not be read is another error.
var ErrCheckpointDiskShort = errors.New("the build filesystem is short of space for the checkpoint")

// AdmitCheckpointDisk refuses a checkpoint of about estimate bytes that the
// build filesystem could not take now, with ErrCheckpointDiskShort when it
// lacks the space. It holds nothing: the restore reserves the checkpoint's
// real size.
func (s *Server) AdmitCheckpointDisk(ctx context.Context, estimate int64) error {
	reservation, err := s.reserveBuildDisk(ctx, estimate+pauseSnapfileAllowance)
	if _, short := errors.AsType[*buildDiskShortError](err); short {
		return fmt.Errorf("%w: %w", ErrCheckpointDiskShort, err)
	}
	if err != nil {
		return fmt.Errorf("the build filesystem cannot take a checkpoint: %w", err)
	}
	reservation.Release()

	return nil
}

// checkpointPayload is one of the two payloads of a checkpoint restored
// here: the device a guest reads, and its diff, which the copy fills.
type checkpointPayload struct {
	name   string
	size   int64
	device *sbxtemplate.Storage
	diff   build.Diff
}

// restoreState is how far a post-copy restore got. It moves forward only,
// and close can end it from any state.
type restoreState uint8

const (
	// restoreInstalled: the checkpoint's files are here, and no restore
	// received the template. The source is owed nothing.
	restoreInstalled restoreState = iota
	// restoreServed: a restore received the template, whether a VM ran from
	// it or not. From here on the source is owed one confirmation.
	restoreServed
	// restoreCopying: the copy runs, with the restored VM.
	restoreCopying
	// restoreCopied: the copy held both payloads whole, and confirmed it.
	restoreCopied
	// restoreClosed: close ran. Nothing starts any more.
	restoreClosed
)

// postCopyRestore is a migration checkpoint restored here before this node
// held all of it. It owns the template that reads the checkpoint, the two
// payload diffs that hold what arrived, which no cache eviction removes,
// and the copy that fetches the rest from the source. The sandbox's
// lifecycle releases it once its process ended (close).
type postCopyRestore struct {
	server     *Server
	buildID    uuid.UUID
	source     orchestrator.ChunkServiceClient
	checkpoint *peerclient.CheckpointProvider
	template   sbxtemplate.Template
	payloads   []checkpointPayload

	// runCopy runs the copy under its own context, which only cancelCopy
	// ends: no request, attempt or migration deadline bounds it. complete
	// marks the sandbox as no longer depending on its source.
	runCopy    func()
	cancelCopy context.CancelFunc
	copyDone   chan struct{}
	complete   func()

	mu    sync.Mutex
	state restoreState
}

// advance moves the restore from one state to the next, and reports whether
// it was in from. Each step is taken once, by whoever finds the restore
// there: the copy or close, never both.
func (r *postCopyRestore) advance(from, to restoreState) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != from {
		return false
	}
	r.state = to

	return true
}

// RestorePostCopy restores the migration checkpoint buildID into one VM,
// paused, as RestorePaused does, reading the checkpoint from the peer that
// registered it and nothing else. Before the VM exists it reads the
// checkpoint's four files, reserves the payloads' space on the build
// filesystem and allocates it, and checks it can read every other layer.
// The restored sandbox is marked as depending on its source until a copy
// holds every byte of both payloads. The returned function starts that copy,
// which the sandbox owns and which then confirms to the source that it may
// let go. The copy and the files go with the sandbox's process: a sandbox
// stopped before the copy finished tells the source once its reads were
// joined.
//
// A failure before a VM received the template wraps ErrPostCopyNotRestored:
// the caller may try the restore again.
func (s *Server) RestorePostCopy(ctx context.Context, api *orchestrator.SandboxConfig, buildID, lifecycleID string, startedAt, endAt time.Time) (*sandbox.Sandbox, func(), error) {
	id, err := uuid.Parse(buildID)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: parse build id: %w", ErrPostCopyNotRestored, err)
	}
	if s.checkpointPeers == nil {
		return nil, nil, fmt.Errorf("%w: this node has no peer registry", ErrPostCopyNotRestored)
	}
	// As restorePaused does for its template: the flags that choose the
	// provider and the disk headroom see the sandbox and its team.
	ctx = featureflags.AddToContext(ctx, startFlagContexts(api)...)
	r, err := waitForCapacity(ctx, isCheckpointAllocationShortage, func() (*postCopyRestore, error) {
		return s.installCheckpoint(ctx, id)
	})
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrPostCopyNotRestored, err)
	}
	trace.SpanFromContext(ctx).AddEvent("checkpoint installed")
	release := func() { r.close(ctx) }
	pin := func(ctx context.Context) (sbxtemplate.Template, metadata.Template, guest.Profile, func(), error) {
		meta, profile, err := s.templateProfile(ctx, r.template)
		if err != nil {
			return nil, metadata.Template{}, nil, nil, err
		}
		r.advance(restoreInstalled, restoreServed)

		return r.template, meta, profile, release, nil
	}
	sbx, err := waitForCapacity(ctx, isRetryableHugePageRefusal, func() (*sandbox.Sandbox, error) {
		return s.restorePaused(ctx, api, buildID, lifecycleID, startedAt, endAt, pin, sandbox.WithPostCopyRestore(r.checkpoint))
	})
	if err != nil {
		// restorePaused released the template, or never pinned it.
		if r.close(ctx) == restoreInstalled {
			err = fmt.Errorf("%w: %w", ErrPostCopyNotRestored, err)
		}

		return nil, nil, err
	}
	r.complete = sbx.SetNodeLocalParent(id)

	return sbx, r.start, nil
}

// waitForCapacity retries a shortage while the next retry fits within
// capacityWait and ctx is live. The source's guest stays paused meanwhile,
// so it waits only for what is expected to free up, and never under a
// context without a deadline. Both shortages are found before the restore
// receives the template, so a repeated attempt starts from the same place.
func waitForCapacity[T any](ctx context.Context, shortage func(error) bool, attempt func() (T, error)) (T, error) {
	_, bounded := ctx.Deadline()
	retryUntil := time.Now().Add(capacityWait)
	backoff := retry.Backoff{Initial: 100 * time.Millisecond, Max: copyRetryMax, Multiplier: 2}
	for {
		value, err := attempt()
		if !bounded || !shortage(err) {
			return value, err
		}
		delay := backoff.Next()
		if delay >= time.Until(retryUntil) && ctx.Err() == nil {
			return value, errors.Join(err, context.DeadlineExceeded)
		}
		logger.L().Warn(ctx, "post-copy restore waits for capacity on this node", zap.Error(err))
		if !sleepCtx(ctx, delay) {
			return value, errors.Join(err, ctx.Err())
		}
	}
}

// isCheckpointAllocationShortage reports a build filesystem too full for the
// checkpoint: refused by the reservation, or by a write.
func isCheckpointAllocationShortage(err error) bool {
	_, short := errors.AsType[*buildDiskShortError](err)

	return short || errors.Is(err, unix.ENOSPC)
}

// isRetryableHugePageRefusal reports the hugepage refusal that clears on
// this node. A pool that cannot back the guest with nothing stopping is not
// waited for: the attempt fails, and the source's guest runs again.
func isRetryableHugePageRefusal(err error) bool {
	_, retryable := errors.AsType[retryableHugePageError](err)

	return retryable
}

// installCheckpoint reads and allocates the checkpoint, and returns it ready
// to restore. A failure removes everything it created.
func (s *Server) installCheckpoint(ctx context.Context, buildID uuid.UUID) (_ *postCopyRestore, e error) {
	source, err := s.checkpointPeers.Checkpoint(ctx, buildID.String())
	if err != nil {
		return nil, fmt.Errorf("find the checkpoint's source: %w", err)
	}
	copyCtx, cancelCopy := context.WithCancel(context.WithoutCancel(ctx))
	defer func() {
		if e != nil {
			cancelCopy()
		}
	}()
	checkpoint := peerclient.NewCheckpointProvider(copyCtx, s.templateCache.SnapshotProvider(ctx), source, buildID.String(), s.checkpointReceiveBandwidth)
	paths := storage.Paths{BuildID: buildID.String()}

	memfileHeader, memfileSize, err := readCheckpointPayload(ctx, checkpoint, paths.MemfileHeader(), paths.DataFile(storage.MemfileName, storage.CompressionNone))
	if err != nil {
		return nil, fmt.Errorf("memfile: %w", err)
	}
	hugepageChunks := s.useHugepageFetch(ctx, checkpoint, memfileHeader)
	rootfsHeader, rootfsSize, err := readCheckpointPayload(ctx, checkpoint, paths.RootfsHeader(), paths.DataFile(storage.RootfsName, storage.CompressionNone))
	if err != nil {
		return nil, fmt.Errorf("rootfs: %w", err)
	}
	if err := s.checkDurableParents(ctx, buildID, memfileHeader, rootfsHeader); err != nil {
		return nil, err
	}
	// Held through the pause admission's accounting, so concurrent captures
	// and restores cannot count the same free space, until both payloads
	// are allocated.
	reservation, err := s.reserveBuildDisk(ctx, memfileSize+rootfsSize+pauseSnapfileAllowance)
	if err != nil {
		return nil, err
	}
	defer reservation.Release()

	template, err := s.templateCache.FetchNodeLocal(ctx, buildID.String(), checkpoint, memfileHeader, rootfsHeader)
	if err != nil {
		return nil, err
	}
	r := &postCopyRestore{
		server: s, buildID: buildID, source: source, template: template, checkpoint: checkpoint,
		cancelCopy: cancelCopy, copyDone: make(chan struct{}),
	}
	r.runCopy = func() { r.copy(copyCtx) }
	defer func() {
		if e != nil {
			r.close(ctx)
		}
	}()

	// The restore reads the snapfile only once it holds the template, when a
	// failure can no longer be retried.
	if _, err := template.Snapfile(); err != nil {
		return nil, fmt.Errorf("snapfile: %w", err)
	}
	memfile, err := template.Memfile(ctx)
	if err != nil {
		return nil, fmt.Errorf("memfile: %w", err)
	}
	if err := r.allocate(ctx, storage.MemfileName, memfileSize, memfile, hugepageChunks); err != nil {
		return nil, fmt.Errorf("memfile: %w", err)
	}
	rootfs, err := template.Rootfs(ctx)
	if err != nil {
		return nil, fmt.Errorf("rootfs: %w", err)
	}
	if err := r.allocate(ctx, storage.RootfsName, rootfsSize, rootfs, false); err != nil {
		return nil, fmt.Errorf("rootfs: %w", err)
	}

	return r, nil
}

// readCheckpointPayload reads a payload's header and size from the source.
// A payload may be empty, and a header may map nothing to the checkpoint.
func readCheckpointPayload(ctx context.Context, checkpoint storage.StorageProvider, headerPath, dataPath string) (*header.Header, int64, error) {
	h, _, err := header.LoadHeader(ctx, checkpoint, headerPath)
	if err != nil {
		return nil, 0, fmt.Errorf("read the header: %w", err)
	}
	payload, err := checkpoint.OpenSeekable(ctx, dataPath)
	if err != nil {
		return nil, 0, err
	}
	size, err := payload.Size(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("read the payload size: %w", err)
	}

	return h, size, nil
}

// useHugepageFetch reports whether this copy fetches the checkpoint's
// memfile a hugepage at a time, and if so has the checkpoint's background
// reads of it ask for a whole page. It decides once, before any read.
func (s *Server) useHugepageFetch(ctx context.Context, checkpoint *peerclient.CheckpointProvider, memfileHeader *header.Header) bool {
	if memfileHeader.Metadata.BlockSize != header.HugepageSize || !s.featureFlags.BoolFlag(ctx, featureflags.MigrationCheckpointHugepageFetch) {
		return false
	}
	checkpoint.UseHugepageMemfile()

	return true
}

// allocate creates the diff of the named payload, which no eviction removes
// until close, and allocates its file whole, so a copy never runs out of
// space once the guest runs. An empty payload has no diff. With
// hugepageChunks the diff is fetched a hugepage at a time.
func (r *postCopyRestore) allocate(ctx context.Context, name string, size int64, device block.ReadonlyDevice, hugepageChunks bool) error {
	if size == 0 {
		return nil
	}
	storageDevice, ok := device.(*sbxtemplate.Storage)
	if !ok {
		return errors.New("the device reads no layers")
	}
	diff, err := storageDevice.CreateNodeLocalDiff(ctx, hugepageChunks)
	if err != nil {
		return err
	}
	r.payloads = append(r.payloads, checkpointPayload{name: name, size: size, device: storageDevice, diff: diff})
	path, err := diff.CachePath(ctx)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := unix.Fallocate(int(f.Fd()), 0, 0, size); err != nil {
		return fmt.Errorf("fallocate %d bytes: %w", size, err)
	}

	return nil
}

// start starts the copy, once, unless close ran, which a VM that ended at
// once may have done.
func (r *postCopyRestore) start() {
	if r.advance(restoreServed, restoreCopying) {
		go r.runCopy()
	}
}

// copy fetches both payloads whole, unless close ends it first. A guest's
// read of a chunk shares the copy's fetch of it. Once both are whole the
// sandbox no longer depends on its source, and the source is told it may
// let go of the checkpoint.
func (r *postCopyRestore) copy(ctx context.Context) {
	defer close(r.copyDone)
	started, copied := time.Now(), false
	defer func() {
		checkpointCopyDuration.Record(ctx, time.Since(started).Milliseconds(), metric.WithAttributes(attribute.Bool("copied", copied)))
	}()
	for _, p := range r.payloads {
		if !r.copyPayload(ctx, p) {
			return
		}
		p.device.FinishNodeLocalDiff()
	}
	// A close that ran first tells the source the execution stopped.
	if copied = r.advance(restoreCopying, restoreCopied); !copied {
		return
	}
	r.confirm(ctx, false)
	r.complete()
}

// copyPayload fetches p whole, a chunk at a time, and reports whether it did
// before ctx ended. A chunk a guest's read already fetched is held locally
// and costs nothing. One whose fetch failed is fetched again.
func (r *postCopyRestore) copyPayload(ctx context.Context, p checkpointPayload) (copied bool) {
	fileType := attribute.String(storage.AttrFileType, p.name)
	ctx, span := tracer.Start(ctx, "copy checkpoint payload", trace.WithAttributes(
		fileType, telemetry.WithBuildID(r.buildID.String()), attribute.Int64("checkpoint.payload.size", p.size)))
	started := time.Now()
	defer func() {
		outcome := attribute.Bool("copied", copied)
		checkpointPayloadCopyDuration.Record(ctx, time.Since(started).Milliseconds(), metric.WithAttributes(fileType, outcome))
		span.SetAttributes(outcome)
		span.End()
	}()

	background, _ := storage.WithBackgroundRead(ctx)
	backoff := retry.Backoff{Initial: 100 * time.Millisecond, Max: copyRetryMax, Multiplier: 2}
	for off := int64(0); off < p.size; {
		if ctx.Err() != nil {
			return false
		}
		if _, err := p.diff.Slice(background, off, min(copyChunkSize, p.size-off), nil); err != nil {
			logger.L().Warn(ctx, "migration checkpoint chunk not copied, retrying", logger.WithBuildID(r.buildID.String()),
				zap.String("file_name", p.name), zap.Int64("offset", off), zap.Error(err))
			if !sleepCtx(ctx, backoff.Next()) {
				return false
			}

			continue
		}
		backoff.Reset()
		off += copyChunkSize
	}

	return true
}

// confirm tells the source the checkpoint was copied, or that the execution
// stopped before it was, until the source answers, confirmRetryPolicy gives
// up or the worker shuts down. A source that does not hold the checkpoint
// any more needs nothing. The delivery is worker work, independent of the
// sandbox and of the copy, and is registered before the sandbox can release
// its own lifecycle work.
func (r *postCopyRestore) confirm(ctx context.Context, stopped bool) {
	releaseWork := r.server.info.TrackWork()
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(r.server.shutdownCtx, cancel) //nolint:contextcheck // the delivery also ends with the worker
	request := &orchestrator.ConfirmCheckpointCopiedRequest{
		BuildId: r.buildID.String(), ExecutionStopped: stopped,
	}
	go func() {
		defer releaseWork()
		defer cancel()
		defer stop()
		err := retry.Do(ctx, confirmRetryPolicy,
			func(err error) bool { return status.Code(err) != codes.FailedPrecondition },
			func(ctx context.Context) error {
				_, err := r.source.ConfirmCheckpointCopied(ctx, request)

				return err
			},
			func(_ int, _ time.Duration, err error) {
				logger.L().Warn(ctx, "migration checkpoint confirmation not delivered, retrying", logger.WithBuildID(r.buildID.String()), zap.Error(err))
			})
		if err != nil {
			logger.L().Error(ctx, "migration checkpoint confirmation not delivered", logger.WithBuildID(r.buildID.String()), zap.Error(err))
		}
	}()
}

// close ends the copy and waits for it, then removes the payloads' files
// and closes the template. The sandbox's lifecycle calls it once the VM's
// process ended and its readers closed, so nothing reads the files any
// more. A restore that received the template and did not copy the
// checkpoint whole tells the source its execution stopped, past ctx's end.
// It returns the state it found the restore in, which is restoreClosed for
// a repeated call, and that call does nothing.
func (r *postCopyRestore) close(ctx context.Context) restoreState {
	ctx = context.WithoutCancel(ctx)
	r.mu.Lock()
	found := r.state
	r.state = restoreClosed
	r.mu.Unlock()
	if found == restoreClosed {
		return found
	}
	r.cancelCopy()
	if found == restoreCopying || found == restoreCopied {
		<-r.copyDone
	}
	if err := r.template.Close(ctx); err != nil {
		logger.L().Warn(ctx, "failed to close the migration checkpoint's template", logger.WithBuildID(r.buildID.String()), zap.Error(err))
	}
	if found == restoreServed || found == restoreCopying {
		r.confirm(ctx, true)
	}

	return found
}

// sleepCtx waits d, and reports false when ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
