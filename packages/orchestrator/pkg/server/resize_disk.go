//go:build linux

package server

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/events"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

var (
	// ErrDiskGrowNeedsRestart is DiskGrower.GrowLive's refusal of a disk whose
	// filesystem cannot grow while mounted. Nothing was changed.
	ErrDiskGrowNeedsRestart = errors.New("the disk cannot grow while the sandbox runs")
	// ErrDiskBusy refuses a grow while a snapshot of the disk is taken.
	ErrDiskBusy = errors.New("a snapshot of the disk is in progress")
	// ErrDiskNoSpace refuses a grow the node cannot hold.
	ErrDiskNoSpace = errors.New("the node cannot hold the larger disk")
)

// DiskGrower grows the root disk of a running sandbox to sizeBytes in total.
type DiskGrower interface {
	// GrowLive takes the sandbox's update lock itself, so the caller must not
	// hold it. It refuses a sandbox that is stopping with
	// sandbox.ErrSandboxUpdateClosed and one that is migrating with
	// sandbox.ErrSandboxMigrating, and finishes what an earlier failed call began.
	GrowLive(ctx context.Context, sbx *sandbox.Sandbox, sizeBytes int64) error
	// CurrentDiskSizeMB is the total size the sandbox's disk has on the host,
	// whether or not the guest's filesystem fills it yet, and false when the
	// node does not know. It answers from memory, without the update lock, and
	// still does so for a sandbox that has just stopped.
	CurrentDiskSizeMB(sbx *sandbox.Sandbox) (int64, bool)
}

type unimplementedDiskGrower struct{}

func (unimplementedDiskGrower) GrowLive(context.Context, *sandbox.Sandbox, int64) error {
	return status.Error(codes.Unimplemented, "this node cannot resize a sandbox's disk")
}

func (unimplementedDiskGrower) CurrentDiskSizeMB(*sandbox.Sandbox) (int64, bool) {
	return 0, false
}

func (s *Server) grower() DiskGrower {
	if s.diskGrower == nil {
		return unimplementedDiskGrower{}
	}

	return s.diskGrower
}

// diskSizeMB is the disk's size as the replies carry it: nil when unknown.
func (s *Server) diskSizeMB(sbx *sandbox.Sandbox) *int64 {
	if sizeMB, ok := s.grower().CurrentDiskSizeMB(sbx); ok && sizeMB > 0 {
		return &sizeMB
	}

	return nil
}

// diskResizes counts the resizes running for each execution. A disk whose
// resize has not ended is listed without a size: a caller that lost the answer
// would take the old one as proof that nothing grew.
type diskResizes struct {
	mu      sync.Mutex
	running map[string]*executionResizes
}

type executionResizes struct {
	count int
	// turn has one place, for the resize that is not waiting.
	turn chan struct{}
}

// begin waits for the resizes of the execution that came before. The next one
// starts only when they have read the size for their answers, or they would read
// its size.
func (r *diskResizes) begin(ctx context.Context, executionID string) (end func(), err error) {
	r.mu.Lock()
	if r.running == nil {
		r.running = make(map[string]*executionResizes)
	}
	e := r.running[executionID]
	if e == nil {
		e = &executionResizes{turn: make(chan struct{}, 1)}
		r.running[executionID] = e
	}
	e.count++
	r.mu.Unlock()

	leave := func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if e.count--; e.count == 0 {
			delete(r.running, executionID)
		}
	}
	select {
	case e.turn <- struct{}{}:
		return func() {
			<-e.turn
			leave()
		}, nil
	case <-ctx.Done():
		leave()

		return nil, ctx.Err()
	}
}

func (r *diskResizes) active(executionID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.running[executionID] != nil
}

// settledDiskSizeMB is diskSizeMB, or nil while the disk is being resized.
func (s *Server) settledDiskSizeMB(sbx *sandbox.Sandbox) *int64 {
	// Checked before the size is read, so a resize that ends in between is read
	// with the size it left.
	if s.diskResizes.active(sbx.Runtime.ExecutionID) {
		return nil
	}

	return s.diskSizeMB(sbx)
}

// endedDiskSizeLifetime outlasts the listing of an ended sandbox, which starts
// only once its lifecycle has closed.
const endedDiskSizeLifetime = 2 * sandbox.EndedLifetime

// endedDiskSizes keeps the size each disk had when its sandbox ended, for the
// sandboxes that are not listed as ended.
type endedDiskSizes struct {
	mu    sync.Mutex
	sizes map[string]endedDiskSize
}

type endedDiskSize struct {
	sizeMB  int64
	endedAt time.Time
}

func (e *endedDiskSizes) add(executionID string, sizeMB int64, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sizes == nil {
		e.sizes = make(map[string]endedDiskSize)
	}
	for id, size := range e.sizes {
		if now.Sub(size.endedAt) > endedDiskSizeLifetime {
			delete(e.sizes, id)
		}
	}
	e.sizes[executionID] = endedDiskSize{sizeMB: sizeMB, endedAt: now}
}

func (e *endedDiskSizes) remove(executionID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.sizes, executionID)
}

func (e *endedDiskSizes) get(executionID string, now time.Time) *int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if size, ok := e.sizes[executionID]; ok && now.Sub(size.endedAt) <= endedDiskSizeLifetime {
		return &size.sizeMB
	}

	return nil
}

// keepEndedDiskSize keeps the final size of sbx. A checkpoint resumes a sandbox
// under the execution ID it had, so a size kept when the paused one ended is
// dropped if the final one is not known.
func (s *Server) keepEndedDiskSize(sbx *sandbox.Sandbox, now time.Time) {
	if sizeMB := s.settledDiskSizeMB(sbx); sizeMB != nil {
		s.endedDiskSizes.add(sbx.Runtime.ExecutionID, *sizeMB, now)
	} else {
		s.endedDiskSizes.remove(sbx.Runtime.ExecutionID)
	}
}

// DiskSize answers for one execution of a sandbox: a caller that lost a resize's
// answer asks about that disk alone.
func (s *Server) DiskSize(_ context.Context, req *orchestrator.SandboxDiskSizeRequest) (*orchestrator.SandboxDiskSizeResponse, error) {
	if req.GetExecutionId() == "" {
		return nil, status.Error(codes.NotFound, "sandbox not found")
	}
	sbx, ok := s.sandboxFactory.Sandboxes.Get(req.GetSandboxId())
	if ok && sbx.Runtime.ExecutionID == req.GetExecutionId() {
		return &orchestrator.SandboxDiskSizeResponse{DiskSizeMb: s.settledDiskSizeMB(sbx)}, nil
	}
	if sizeMB, found := s.endedDiskSizeMB(req.GetExecutionId()); found {
		return &orchestrator.SandboxDiskSizeResponse{DiskSizeMb: sizeMB}, nil
	}

	return nil, status.Error(codes.NotFound, "sandbox not found")
}

const maxDiskSizeMB = math.MaxInt64 >> 20

func (s *Server) ResizeDisk(ctx context.Context, req *orchestrator.SandboxResizeDiskRequest) (*orchestrator.SandboxResizeDiskResponse, error) {
	releaseWork := s.info.TrackWork()
	defer releaseWork()

	ctx, childSpan := tracer.Start(ctx, "sandbox-resize-disk")
	defer childSpan.End()

	childSpan.SetAttributes(
		telemetry.WithSandboxID(req.GetSandboxId()),
		attribute.Int64("disk_size_mb", req.GetDiskSizeMb()),
		attribute.Int64("previous_disk_size_mb", req.GetPreviousDiskSizeMb()),
	)

	if req.GetDiskSizeMb() <= 0 || req.GetDiskSizeMb() > maxDiskSizeMB {
		return nil, status.Errorf(codes.InvalidArgument, "disk size %d MiB is out of range", req.GetDiskSizeMb())
	}

	sbx, ok, awaitErr := s.sandboxFactory.Sandboxes.AwaitBoot(ctx, req.GetSandboxId())
	if awaitErr != nil {
		return nil, status.FromContextError(awaitErr).Err()
	}
	// A request can arrive after the run it is for: its caller no longer holds the
	// record, and the run found here has no resize on record.
	if !ok || req.GetExecutionId() == "" || sbx.Runtime.ExecutionID != req.GetExecutionId() {
		telemetry.ReportError(ctx, "sandbox to resize not found", nil)

		return nil, status.Error(codes.NotFound, "sandbox not found")
	}

	ctx = featureflags.AddToContext(ctx, sandboxFlagContexts(sbx)...)
	childSpan.SetAttributes(
		telemetry.WithTeamID(sbx.Runtime.TeamID),
		telemetry.WithTemplateID(sbx.Runtime.TemplateID),
		telemetry.WithBuildID(sbx.Runtime.BuildID),
	)

	endResize, err := s.diskResizes.begin(ctx, sbx.Runtime.ExecutionID)
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	defer endResize()
	// A caller that gave up may already have asked for the size, so a resize it
	// no longer waits for must not begin.
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	if err := s.grower().GrowLive(ctx, sbx, req.GetDiskSizeMb()<<20); err != nil {
		telemetry.ReportError(ctx, "failed to resize sandbox disk", err)

		return nil, mapDiskGrowError(req.GetSandboxId(), err)
	}

	sizeMB := s.diskSizeMB(sbx)
	s.publishDiskResized(ctx, sbx, req, sizeMB)

	return &orchestrator.SandboxResizeDiskResponse{DiskSizeMb: sizeMB}, nil
}

// publishDiskResized records the size the disk has, which is larger than the one
// asked for if the disk was larger already.
func (s *Server) publishDiskResized(ctx context.Context, sbx *sandbox.Sandbox, req *orchestrator.SandboxResizeDiskRequest, sizeMB *int64) {
	newSizeMB := req.GetDiskSizeMb()
	if sizeMB != nil {
		newSizeMB = *sizeMB
	}
	teamID, buildID, eventsTTLDays, eventData := s.prepareSandboxEventData(ctx, sbx)
	eventData["disk_resize"] = map[string]any{
		"old_size_mb": req.GetPreviousDiskSizeMb(),
		"new_size_mb": newSizeMB,
	}

	s.publishEventAsync(ctx, teamID, events.SandboxEvent{
		Version:   events.StructureVersionV2,
		ID:        uuid.New(),
		Type:      events.SandboxUpdatedEventPair.Type,
		Timestamp: time.Now().UTC(),

		EventData:          eventData,
		SandboxID:          sbx.Runtime.SandboxID,
		SandboxExecutionID: sbx.Runtime.ExecutionID,
		SandboxTemplateID:  sbx.Config.BaseTemplateID,
		SandboxBuildID:     buildID,
		SandboxTeamID:      teamID,
		EventsTTLDays:      eventsTTLDays,
		WorkloadType:       sbx.Runtime.Workload.Type,
		WorkloadID:         sbx.Runtime.Workload.ID,
		WorkloadRevision:   sbx.Runtime.Workload.Revision,
	})
}

func mapDiskGrowError(sandboxID string, err error) error {
	switch {
	case errors.Is(err, ErrDiskGrowNeedsRestart):
		return diskResizeRestartRequiredStatus(sandboxID).Err()
	case errors.Is(err, sandbox.ErrSandboxUpdateClosed):
		return mapSandboxUpdateError(err)
	case errors.Is(err, sandbox.ErrSandboxMigrating):
		return migratingRetryStatus(sandboxID)
	case errors.Is(err, ErrDiskBusy):
		return checkpointInProgressStatus(codes.ResourceExhausted, "sandbox '%s' is being snapshotted, please retry", sandboxID).Err()
	case errors.Is(err, ErrDiskNoSpace):
		return status.Errorf(codes.ResourceExhausted, "this node cannot hold the larger disk of sandbox '%s'", sandboxID)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}

	return status.Errorf(codes.Internal, "failed to resize the disk: %s", err)
}

func diskResizeRestartRequiredStatus(sandboxID string) *status.Status {
	st := status.Newf(codes.FailedPrecondition, "the disk of sandbox '%s' cannot grow while it runs", sandboxID)
	withDetails, err := st.WithDetails(&orchestrator.UserError{
		Code:       orchestrator.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED,
		Message:    st.Message(),
		HttpStatus: http.StatusConflict,
	})
	if err != nil {
		return st
	}

	return withDetails
}
