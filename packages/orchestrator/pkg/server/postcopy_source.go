//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerserver"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

const (
	// receiptRetention is how long a released checkpoint still answers a
	// repeated confirmation from its target, which retries a lost reply.
	receiptRetention = time.Hour
	// checkpointPeerKeyTTL is how long the routing entry that tells the
	// target where the checkpoint is lasts. The target reads it once, at the
	// restore, which follows the capture within the operation's deadline.
	checkpointPeerKeyTTL = time.Hour
)

var errCheckpointNotHeld = errors.New("this node holds no such migration checkpoint")

// checkpointReceipt is what the target reported about the checkpoint.
type checkpointReceipt uint8

const (
	receiptNone checkpointReceipt = iota
	// receiptCopied: the target holds every byte of it.
	receiptCopied
	// receiptStopped: the target's execution of it ended before that.
	receiptStopped
)

// checkpointOffer is a migration checkpoint this node holds for one target,
// in its own files, which no storage holds. It is not in the template cache:
// no cache eviction, age or pressure removes it. A chunk read of its build
// reaches it before the cache. It keeps the node's shutdown waiting until it
// is released.
type checkpointOffer struct {
	buildID     string
	files       peerserver.Checkpoint
	releaseWork func()

	mu        sync.Mutex
	withdrawn bool
	readers   int
	drained   chan struct{}
	receipt   checkpointReceipt
	received  chan struct{}
}

// read admits one read, until the offer is withdrawn. The caller calls the
// returned done once it stopped reading.
func (o *checkpointOffer) read() (done func(), ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.withdrawn {
		return nil, false
	}
	o.readers++

	return sync.OnceFunc(func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.readers--
		if o.withdrawn && o.readers == 0 {
			close(o.drained)
		}
	}), true
}

// withdraw admits no new read, and reports whether it was the first call.
func (o *checkpointOffer) withdraw() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.withdrawn {
		return false
	}
	o.withdrawn = true
	if o.readers == 0 {
		close(o.drained)
	}

	return true
}

func (o *checkpointOffer) record(r checkpointReceipt) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.receipt == receiptNone {
		o.receipt = r
		close(o.received)
	}
}

// checkpointOffers are the checkpoints this node holds, by build, and until
// when those it released recently still confirm a repeat.
type checkpointOffers struct {
	mu       sync.Mutex
	held     map[string]*checkpointOffer
	released map[string]time.Time
}

func newCheckpointOffers() *checkpointOffers {
	return &checkpointOffers{held: map[string]*checkpointOffer{}, released: map[string]time.Time{}}
}

func (c *checkpointOffers) add(o *checkpointOffer) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.held[o.buildID]; ok {
		return fmt.Errorf("build %s already holds a checkpoint", o.buildID)
	}
	c.held[o.buildID] = o

	return nil
}

// lookup returns the held offer of buildID.
func (c *checkpointOffers) lookup(buildID string) (*checkpointOffer, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	o, ok := c.held[buildID]

	return o, ok
}

// confirm records the target's receipt for the offer of buildID, or accepts
// it again for one released recently.
func (c *checkpointOffers) confirm(buildID string, r checkpointReceipt) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if o, ok := c.held[buildID]; ok {
		o.record(r)

		return nil
	}
	if until, ok := c.released[buildID]; ok && time.Now().Before(until) {
		return nil
	}

	return errCheckpointNotHeld
}

func (c *checkpointOffers) remove(o *checkpointOffer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.held[o.buildID] == o {
		delete(c.held, o.buildID)
		now := time.Now()
		for id, until := range c.released {
			if !now.Before(until) {
				delete(c.released, id)
			}
		}
		c.released[o.buildID] = now.Add(receiptRetention)
	}
}

// PostCopyCheckpoint is the source's hold on a migration checkpoint it
// captured for one target (CapturePostCopy).
type PostCopyCheckpoint struct {
	offer  *checkpointOffer
	offers *checkpointOffers
	peers  interface {
		Unregister(ctx context.Context, buildID string) error
	}
	release sync.Once
}

// Received closes once the target confirmed it copied the whole checkpoint,
// or that its execution of the checkpoint stopped before it did.
func (c *PostCopyCheckpoint) Received() <-chan struct{} {
	return c.offer.received
}

// TargetStopped reports how the target released its dependency on the source.
func (c *PostCopyCheckpoint) TargetStopped() bool {
	c.offer.mu.Lock()
	defer c.offer.mu.Unlock()

	return c.offer.receipt == receiptStopped
}

// Release withdraws the checkpoint, so no new read starts, waits within ctx
// for the reads in flight to end, then deletes its files and lets the
// node's shutdown go on. A Release that ran out of ctx can be called again,
// and one that finished does nothing.
func (c *PostCopyCheckpoint) Release(ctx context.Context) error {
	o := c.offer
	if o.withdraw() {
		if err := c.peers.Unregister(context.WithoutCancel(ctx), o.buildID); err != nil {
			logger.L().Warn(ctx, "failed to unregister the migration checkpoint's peer address", logger.WithBuildID(o.buildID), zap.Error(err))
		}
	}
	select {
	case <-o.drained:
	case <-ctx.Done():
		return fmt.Errorf("reads of the checkpoint still run: %w", ctx.Err())
	}
	var err error
	c.release.Do(func() {
		c.offers.remove(o)
		err = o.files.Close()
		o.releaseWork()
	})

	return err
}

// CapturePostCopy snapshots the memory and rootfs of sbx into buildID, as
// CaptureRetained does, for the migration's target. The checkpoint stays in
// this node's own files, outside the template cache, and nothing uploads
// it: chunk reads of buildID are served from it until Release.
func (s *Server) CapturePostCopy(ctx context.Context, sbx *sandbox.Sandbox, buildID string) (*PostCopyCheckpoint, error) {
	if !sbx.MigrationInFlight() {
		return nil, errCaptureNotMigrating
	}
	ctx = featureflags.AddToContext(ctx, sandboxFlagContexts(sbx)...)
	if err := s.admitRetainedCapture(ctx, sbx); err != nil {
		return nil, guestRuns(err)
	}
	diskReservation, err := s.admitPauseDisk(ctx, sbx, false)
	if err != nil {
		return nil, guestRuns(err)
	}
	defer diskReservation.Release()

	meta, err := sbx.Template.Metadata()
	if err != nil {
		return nil, guestRuns(fmt.Errorf("no metadata found in template: %w", err))
	}
	meta = meta.SameVersionTemplate(metadata.TemplateMetadata{
		BuildID:            buildID,
		KernelVersion:      sbx.Config.FirecrackerConfig.KernelVersion,
		FirecrackerVersion: sbx.Config.FirecrackerConfig.FirecrackerVersion,
	})
	// A retained pause exports synchronously, the memory as the rootfs: the
	// files are complete and immutable once Pause returns.
	snapshot, err := sbx.Pause(ctx, meta, sandbox.SnapshotUseCasePause, sandbox.WithRetainedPause())
	if err != nil {
		return nil, guestRuns(fmt.Errorf("error snapshotting sandbox: %w", err))
	}
	checkpoint, err := s.offerCheckpoint(ctx, snapshot, buildID)
	if err != nil {
		files := checkpointFiles(snapshot, nil, nil)
		err = errors.Join(err, files.Close())

		return nil, guestRuns(errors.Join(errRetainedPaused, err, s.resumeRetained(ctx, sbx)))
	}
	diskReservation.Written()

	return checkpoint, nil
}

// checkpointFiles are the files of a retained pause's snapshot. The offer
// owns them and closes them, rather than the snapshot's own cleanup, which
// also undoes the pause's effects on the sandbox.
func checkpointFiles(snapshot *sandbox.Snapshot, memfileHeader, rootfsHeader *header.Header) peerserver.Checkpoint {
	return peerserver.Checkpoint{
		Snapfile: snapshot.Snapfile, Metafile: snapshot.Metafile,
		MemfileHeader: memfileHeader, RootfsHeader: rootfsHeader,
		Memfile: snapshot.MemorySnapshot.Diff, Rootfs: snapshot.RootfsDiff,
		Dir: snapshot.CacheDir,
	}
}

// admitRetainedCapture refuses what Pause refuses before pausing, and folds
// a node-local parent while the guest still runs.
func (s *Server) admitRetainedCapture(ctx context.Context, sbx *sandbox.Sandbox) error {
	if sbx.SourceDependent() {
		return sandbox.ErrSourceDependent
	}
	if err := sbx.EnsurePausable(); err != nil {
		return err
	}
	if graceMs := s.featureFlags.IntFlag(ctx, featureflags.PauseAdmissionGraceMs); graceMs >= 0 {
		if _, _, err := sbx.AwaitSnapshotAdmission(ctx, time.Duration(graceMs)*time.Millisecond, true); err != nil {
			return err
		}
	}
	if healthMs := s.featureFlags.IntFlag(ctx, featureflags.PauseEnvdHealthTimeoutMs); healthMs > 0 {
		if _, _, err := sbx.AwaitEnvdAdmission(ctx, time.Duration(healthMs)*time.Millisecond); err != nil {
			return err
		}
	}
	// Fold a node-local parent here, as Pause does before it commits: with
	// the fold's own disk check (reserveFoldDisk), and before the capture's
	// disk check, which then counts the folded blocks once.
	if _, err := sbx.FoldNodeLocalParent(ctx, true, s.reserveFoldDisk); err != nil {
		return fmt.Errorf("fold the node-local parent: %w", err)
	}

	return nil
}

// offerCheckpoint registers snapshot as the checkpoint of buildID, once its
// headers resolved, and has the peer registry name this node for it.
func (s *Server) offerCheckpoint(ctx context.Context, snapshot *sandbox.Snapshot, buildID string) (*PostCopyCheckpoint, error) {
	if err := snapshot.WaitMemorySealed(ctx); err != nil {
		return nil, fmt.Errorf("memory export: %w", err)
	}
	memfileHeader, err := snapshot.MemorySnapshot.DiffHeader.WaitWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("memfile header: %w", err)
	}
	rootfsHeader, err := snapshot.RootfsDiffHeader.WaitWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("rootfs header: %w", err)
	}
	offer := &checkpointOffer{
		buildID:  buildID,
		files:    checkpointFiles(snapshot, memfileHeader, rootfsHeader),
		drained:  make(chan struct{}),
		received: make(chan struct{}),
	}
	if err := s.checkpointOffers.add(offer); err != nil {
		return nil, err
	}
	if err := s.peerRegistry.Register(ctx, buildID, checkpointPeerKeyTTL); err != nil {
		// A peer can already be reading by build ID. Finish those reads
		// before the caller closes the backing and resumes the guest.
		offer.withdraw()
		s.checkpointOffers.remove(offer)
		<-offer.drained

		return nil, fmt.Errorf("register the checkpoint's peer address: %w", err)
	}
	offer.releaseWork = s.info.TrackWork()

	return &PostCopyCheckpoint{offer: offer, offers: s.checkpointOffers, peers: s.peerRegistry}, nil
}

// checkpointRead admits a read of the checkpoint of buildID, when this node
// holds one and has not withdrawn it. Any other read goes on as a read of
// the template cache.
func (s *Server) checkpointRead(buildID string) (*checkpointOffer, func(), bool) {
	offer, ok := s.checkpointOffers.lookup(buildID)
	if !ok {
		return nil, nil, false
	}
	done, ok := offer.read()
	if !ok {
		return nil, nil, false
	}

	return offer, done, true
}

// ConfirmCheckpointCopied records that the target copied the checkpoint of
// the build, or stopped its execution of it.
func (s *Server) ConfirmCheckpointCopied(ctx context.Context, req *orchestrator.ConfirmCheckpointCopiedRequest) (*orchestrator.ConfirmCheckpointCopiedResponse, error) {
	receipt := receiptCopied
	if req.GetExecutionStopped() {
		receipt = receiptStopped
	}
	if err := s.checkpointOffers.confirm(req.GetBuildId(), receipt); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	logger.L().Info(ctx, "migration checkpoint receipt confirmed by its target",
		logger.WithBuildID(req.GetBuildId()), zap.Bool("execution_stopped", req.GetExecutionStopped()))

	return &orchestrator.ConfirmCheckpointCopiedResponse{}, nil
}
