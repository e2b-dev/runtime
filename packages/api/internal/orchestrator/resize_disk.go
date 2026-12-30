package orchestrator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/team"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	teamtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	// ErrCodeSandboxNotRunning marks an operation on a sandbox that is paused,
	// or on its way out of running.
	ErrCodeSandboxNotRunning = "sandbox_not_running"

	// ErrCodeDiskResizeRestartRequired marks a disk that cannot grow while its
	// sandbox runs. Nothing was changed.
	ErrCodeDiskResizeRestartRequired = "disk_resize_restart_required"

	errCodeDiskSizeNotLarger = "disk_size_not_larger"
)

// DiskResizeRestartRequiredError is a node's refusal to grow the disk of a run
// while it runs, with ErrCodeDiskResizeRestartRequired. Permission to restart is
// for that run alone.
type DiskResizeRestartRequiredError struct {
	ExecutionID string
	err         error
}

func (e *DiskResizeRestartRequiredError) Error() string { return e.err.Error() }

func (e *DiskResizeRestartRequiredError) Unwrap() error { return e.err }

const (
	// diskResizeTimeout bounds a resize that outlives its caller, waits for the
	// store's lock included. With the repair of a failed one it stays within
	// what the drain waits for.
	diskResizeTimeout = pauseTimeout

	// diskResizeNodeTimeout bounds the node call made under the sandbox's store
	// lock. The lock expires after a minute, and the new size has to be stored
	// before it does.
	diskResizeNodeTimeout = 45 * time.Second

	// diskResizeStoreMargin is kept after the node call to store its outcome.
	diskResizeStoreMargin = 5 * time.Second

	// diskSizeReadTimeout bounds asking the node for a disk's size.
	diskSizeReadTimeout = 5 * time.Second

	// diskResizeLockTimeout is the time a resize gives the store to hand over the
	// sandbox's lock. The lock may have been taken at the start of that time, and
	// with the node call and the store margin it must not outlive its minute.
	diskResizeLockTimeout = 10 * time.Second

	// diskResizeAttempts is how often a resize is put on record again after
	// another request cleared it before the node was called.
	diskResizeAttempts = 3

	// maxUnsettledDiskResizes bounds the resizes a record carries while their
	// outcomes are unknown.
	maxUnsettledDiskResizes = 16
)

// ResizeSandboxDisk grows the disk of the team's running sandbox to sizeMB in
// total, without a restart, and returns the size it has then. A disk already of
// that size is left alone.
//
// The node holds the disk's real size and the record a copy. The resize is put
// on record before the node is called, so whatever happens to the answer, a
// pause, a stop or the next node sync knows to ask the node for the size.
func (o *Orchestrator) ResizeSandboxDisk(
	ctx context.Context,
	teamID uuid.UUID,
	limits *teamtypes.TeamLimits,
	sandboxID string,
	sizeMB int64,
) (int64, *api.APIError) {
	// Tracked from the start, like a pause: a resize outlives its caller, and a
	// drain that already stopped waiting must not admit one.
	releaseWork, ok := o.TrackWork()
	if !ok {
		return 0, &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ClientMsg: fmt.Sprintf("The disk of sandbox '%s' cannot be resized right now because the server is shutting down, please retry", sandboxID),
			Err:       ErrDraining,
		}
	}
	defer releaseWork()

	// A grown disk cannot be taken back, so once the node began, a caller that
	// disconnects must not keep the new size from being stored.
	workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), diskResizeTimeout)
	defer cancel()

	current, err := o.sandboxStore.Get(ctx, teamID, sandboxID)
	if err != nil {
		return 0, diskResizeStoreError(sandboxID, err)
	}
	if apiErr := checkDiskResize(current, limits, sizeMB); apiErr != nil {
		return 0, apiErr
	}
	if diskResizeDone(current, sizeMB) {
		return sizeMB, nil
	}
	// Discovery can take its own budget, which the store lock must not wait for.
	node := o.getOrConnectNode(ctx, current.ClusterID, current.NodeID)
	if node == nil {
		return 0, &api.APIError{
			Code:      http.StatusInternalServerError,
			ClientMsg: fmt.Sprintf("Node hosting sandbox '%s' not found", sandboxID),
			Err:       fmt.Errorf("node '%s' not found for cluster '%s'", current.NodeID, current.ClusterID),
		}
	}

	// Resizes that ended before the node was asked can fill the record. The size
	// the node reports settles them.
	if len(current.DiskResizes) >= maxUnsettledDiskResizes {
		o.repairDiskSizeAfterResize(ctx, node, teamID, sandboxID, current.ExecutionID)
	}

	for range diskResizeAttempts {
		r := &diskResize{o: o, id: uuid.NewString(), limits: limits, sizeMB: sizeMB}

		_, err := o.sandboxStore.Update(workCtx, teamID, sandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
			// The caller may have left while the lock was awaited.
			if err := ctx.Err(); err != nil {
				return sbx, err
			}

			return r.record(sbx)
		})
		if err != nil {
			return 0, diskResizeStoreError(sandboxID, err)
		}
		if r.done {
			return sizeMB, nil
		}

		sbx, err := r.applyUnderFreshLock(workCtx, teamID, sandboxID)
		if errors.Is(err, errDiskResizeNotRecorded) {
			continue
		}
		if r.sentTo != nil && (err != nil || r.unsettled) {
			o.repairDiskSizeAfterResize(ctx, r.sentTo, teamID, sandboxID, r.executionID)
		}
		switch {
		case r.refused != nil:
			return 0, r.refused
		case err != nil && r.sentTo != nil:
			logger.L().Error(ctx, "disk resize applied on the node but not stored", zap.Error(err), logger.WithSandboxID(sandboxID))

			return 0, &api.APIError{
				Code:      http.StatusInternalServerError,
				ClientMsg: "The disk was resized but its new size could not be saved; send the resize again",
				Err:       fmt.Errorf("disk resize applied on the node but not stored: %w", err),
			}
		case err != nil:
			return 0, diskResizeStoreError(sandboxID, err)
		}
		telemetry.SetAttributes(ctx, attribute.Int64("disk_size_mb", sbx.TotalDiskSizeMB))

		return sbx.TotalDiskSizeMB, nil
	}

	return 0, diskResizeBusy(sandboxID, errDiskResizeNotRecorded)
}

// errDiskResizeNotRecorded is a resize finding its record without one, because
// another request settled the disk's size in between.
var errDiskResizeNotRecorded = errors.New("disk resize is no longer on record")

// diskResize is one attempt at a resize: record puts it on the sandbox's
// record, apply sends it to the node and stores the outcome. Each runs under
// the record's lock, in an update of its own.
type diskResize struct {
	o      *Orchestrator
	id     string
	limits *teamtypes.TeamLimits
	sizeMB int64

	done bool
	// sentTo is the node the resize was sent to, nil before that.
	sentTo      *nodemanager.Node
	executionID string
	refused     *api.APIError
	// unsettled: the disk's size is open, and no other request will settle it.
	unsettled bool
}

func (r *diskResize) record(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
	if apiErr := checkDiskResize(sbx, r.limits, r.sizeMB); apiErr != nil {
		return sbx, apiErr
	}
	if diskResizeDone(sbx, r.sizeMB) {
		r.done = true

		return sbx, nil
	}
	if len(sbx.DiskResizes) >= maxUnsettledDiskResizes {
		return sbx, diskResizeBusy(sbx.SandboxID, errors.New("too many disk resizes with an unknown outcome"))
	}

	sbx.DiskResizes = append(slices.Clone(sbx.DiskResizes), sandbox.DiskResize{ID: r.id, SizeMB: r.sizeMB})
	// A record that predates the field was never resized, so its size is what
	// the sandbox started with.
	sbx.DiskContentMB = cmp.Or(sbx.DiskContentMB, sbx.TotalDiskSizeMB)

	return sbx, nil
}

// errDiskResizeLockOld is a lock that may expire before the node's answer is
// stored. Nothing was sent.
var errDiskResizeLockOld = errors.New("the sandbox's lock may expire during the disk resize")

// applyUnderFreshLock runs apply under a lock that outlasts it, taking it again
// when the store was slow to hand it over. apply ends that once ctx has no time
// left for the node.
func (r *diskResize) applyUnderFreshLock(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandbox.Sandbox, error) {
	for {
		lockedAfter := time.Now()
		sbx, err := r.o.sandboxStore.Update(ctx, teamID, sandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
			return r.apply(ctx, sbx, lockedAfter)
		})
		if !errors.Is(err, errDiskResizeLockOld) {
			return sbx, err
		}
	}
}

// apply runs under the record's lock, which was taken after lockedAfter.
func (r *diskResize) apply(ctx context.Context, sbx sandbox.Sandbox, lockedAfter time.Time) (sandbox.Sandbox, error) {
	own := func(resize sandbox.DiskResize) bool { return resize.ID == r.id }
	if apiErr := checkDiskResize(sbx, r.limits, r.sizeMB); apiErr != nil {
		r.refused = apiErr

		return sbx.WithoutDiskResizes(own), nil
	}
	if diskResizeDone(sbx, r.sizeMB) {
		return sbx, nil
	}
	if !slices.ContainsFunc(sbx.DiskResizes, own) {
		return sbx, errDiskResizeNotRecorded
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < diskResizeNodeTimeout+diskResizeStoreMargin {
		r.refused = diskResizeBusy(sbx.SandboxID, errors.New("the sandbox's lock was obtained too late"))

		return sbx.WithoutDiskResizes(own), nil
	}
	if time.Since(lockedAfter) > diskResizeLockTimeout {
		return sbx, errDiskResizeLockOld
	}

	node := r.o.GetNode(sbx.ClusterID, sbx.NodeID)
	if node == nil {
		r.refused = &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ClientMsg: fmt.Sprintf("Node hosting sandbox '%s' is not available, try again later", sbx.SandboxID),
			Err:       fmt.Errorf("node '%s' not in cache for cluster '%s'", sbx.NodeID, sbx.ClusterID),
		}

		return sbx.WithoutDiskResizes(own), nil
	}
	r.sentTo, r.executionID = node, sbx.ExecutionID

	nodeCtx, cancel := context.WithTimeout(ctx, diskResizeNodeTimeout)
	defer cancel()
	grownMB, err := r.o.resizeSandboxDiskOnNode(nodeCtx, node, sbx, r.sizeMB)
	var grown sandbox.Sandbox
	if err == nil {
		if grown, err = grownSandbox(sbx, r.sizeMB, grownMB); err == nil {
			return grown, nil
		}
	}

	r.refused = diskResizeNodeError(sbx, err)
	ReportDiskResizeError(ctx, "failed to resize sandbox disk on node", r.refused)
	if diskUnchangedBy(err) {
		sbx = sbx.WithoutDiskResizes(own)
	} else {
		sbx = abandonDiskResize(sbx, r.id)
	}
	r.unsettled = slices.ContainsFunc(sbx.DiskResizes, abandoned)

	return sbx, nil
}

// ReportDiskResizeError reports a resize that failed or was refused. A node without
// the feature or without room, or a disk that needs a restart to grow, is an expected
// state, whatever its HTTP status.
func ReportDiskResizeError(ctx context.Context, message string, apiErr *api.APIError) {
	_, needsRestart := errors.AsType[*DiskResizeRestartRequiredError](apiErr.Err)
	if needsRestart || apiErr.ErrorCode == errCodeFeatureUnsupported || apiErr.ErrorCode == errCodeCapacityUnavailable {
		telemetry.ReportError(ctx, message, apiErr.Err)

		return
	}
	telemetry.ReportErrorByCode(ctx, apiErr.Code, message, apiErr.Err)
}

// grownSandbox is the record after its node grew the disk to askedMB. Every
// resize to no more than that is finished with it, the guest's part included. A
// larger one is still open, even if the disk turns out to have its size.
func grownSandbox(sbx sandbox.Sandbox, askedMB int64, reportedMB *int64) (sandbox.Sandbox, error) {
	sizeMB := askedMB
	if reportedMB != nil {
		sizeMB = *reportedMB
	}
	if sizeMB < askedMB {
		return sbx, fmt.Errorf("%w: %d MiB after a grow to %d MiB", sandbox.ErrDiskSizeRefused, sizeMB, askedMB)
	}
	if _, err := sbx.WithDiskSize(sizeMB); err != nil {
		return sbx, err
	}
	sbx.TotalDiskSizeMB = sizeMB

	return sbx.WithoutDiskResizes(func(resize sandbox.DiskResize) bool { return resize.SizeMB <= askedMB }), nil
}

// DiskGrownTo reports whether the disk has at least sizeMB and no resize up to
// the disk's size is left to finish.
func DiskGrownTo(sbx sandbox.Sandbox, sizeMB int64) bool {
	return sbx.TotalDiskSizeMB >= sizeMB && !slices.ContainsFunc(sbx.DiskResizes, func(resize sandbox.DiskResize) bool { return resize.SizeMB <= sbx.TotalDiskSizeMB })
}

// startedWithGrownDisk is the record of a sandbox started with a disk to grow to
// askedMB. A node that predates the field reports no size and grew neither the
// disk nor the guest's filesystem. An impossible answer leaves the size open.
func startedWithGrownDisk(ctx context.Context, sbx sandbox.Sandbox, askedMB int64, started *orchestratorgrpc.SandboxCreateResponse) sandbox.Sandbox {
	stillOpen := openDiskResizes(append(diskResizeSizesMB(sbx), askedMB))
	if started == nil || started.DiskSizeMb == nil {
		if askedMB <= sbx.TotalDiskSizeMB {
			sbx.DiskResizes = stillOpen
		}

		return sbx
	}
	grown, err := grownSandbox(sbx, askedMB, started.DiskSizeMb)
	if err != nil {
		logger.L().Error(ctx, "Node reported an impossible disk size for a start", zap.Error(err), logger.WithSandboxID(sbx.SandboxID), logger.WithNodeID(sbx.NodeID))
		sbx.DiskResizes = stillOpen

		return sbx
	}

	return grown
}

// abandonDiskResize keeps the resize named id on record without its ID, so that
// no later refusal is taken for its outcome. One of each size is enough.
func abandonDiskResize(sbx sandbox.Sandbox, id string) sandbox.Sandbox {
	resizes := slices.Clone(sbx.DiskResizes)
	for i := range resizes {
		if resizes[i].ID == id {
			resizes[i].ID = ""
		}
	}
	sbx.DiskResizes = resizes
	seen := make(map[int64]bool)

	return sbx.WithoutDiskResizes(func(resize sandbox.DiskResize) bool {
		if !abandoned(resize) {
			return false
		}
		repeated := seen[resize.SizeMB]
		seen[resize.SizeMB] = true

		return repeated
	})
}

func abandoned(resize sandbox.DiskResize) bool { return resize.ID == "" }

// diskResizeDone reports whether the disk is known to have the size and nothing
// of an earlier resize is left to finish.
func diskResizeDone(sbx sandbox.Sandbox, sizeMB int64) bool {
	return sbx.TotalDiskSizeMB == sizeMB && len(sbx.DiskResizes) == 0
}

// diskUnchangedBy reports whether the node's error says the resize changed
// nothing. Any other error, a lost answer above all, leaves that open.
func diskUnchangedBy(err error) bool {
	if hasUserErrorCode(err, orchestratorgrpc.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED) || isCheckpointInProgress(err) {
		return true
	}
	code := status.Code(err)

	return code == codes.Unimplemented || code == codes.InvalidArgument
}

// repairDiskSizeAfterResize settles the record of a resize whose outcome was
// lost. If the node cannot be asked now, its next sync or the sandbox's end does.
func (o *Orchestrator) repairDiskSizeAfterResize(ctx context.Context, node *nodemanager.Node, teamID uuid.UUID, sandboxID, executionID string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), diskSizeReadTimeout)
	defer cancel()

	if err := node.RepairDiskSize(ctx, o.sandboxStore, teamID, sandboxID, executionID); err != nil {
		logger.L().Warn(ctx, "Disk size left to be repaired after a failed resize", zap.Error(err), logger.WithSandboxID(sandboxID), logger.WithNodeID(node.ID))
	}
}

// confirmDiskSize puts the disk's real size in sbx when a resize left the
// recorded one in doubt. It is for a sandbox already leaving the running state,
// whose record no resize can change any more. A size it cannot confirm stays in
// doubt (DiskSizeInDoubt).
//
// The size is for what ends or captures the sandbox, and is not stored on its record.
// Before the record is back at running the write could keep its lock, and after that a
// resize can have begun, which the size says nothing about. The node's next sync asks
// again.
func (o *Orchestrator) confirmDiskSize(ctx context.Context, node *nodemanager.Node, sbx *sandbox.Sandbox) {
	if !sbx.DiskSizeInDoubt() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, diskSizeReadTimeout)
	defer cancel()

	sizeMB, err := node.DiskSizeMB(ctx, sbx.TeamID, sbx.SandboxID, sbx.ExecutionID)
	if err != nil {
		logger.L().Error(ctx, "Disk size could not be confirmed after an unfinished resize",
			zap.Error(err),
			logger.WithSandboxID(sbx.SandboxID),
			logger.WithNodeID(node.ID),
			zap.Int64("recorded_size_mb", sbx.TotalDiskSizeMB),
			zap.Any("disk_resizes", sbx.DiskResizes),
		)

		return
	}

	takeReportedDiskSize(ctx, sbx, &sizeMB)
}

// takeReportedDiskSize puts the size a node reported in sbx and tells whether it
// did: not when the node named none, or one that cannot be the disk's.
func takeReportedDiskSize(ctx context.Context, sbx *sandbox.Sandbox, sizeMB *int64) bool {
	if sizeMB == nil {
		return false
	}
	sized, err := sbx.WithDiskSize(*sizeMB)
	if err != nil {
		logger.L().Error(ctx, "Node reported an impossible disk size", zap.Error(err), logger.WithSandboxID(sbx.SandboxID), logger.WithNodeID(sbx.NodeID))

		return false
	}
	*sbx = sized

	return true
}

// checkDiskResize refuses a resize the sandbox's record rules out. A disk that
// already has the size passes, even above a ceiling lowered since.
func checkDiskResize(sbx sandbox.Sandbox, limits *teamtypes.TeamLimits, sizeMB int64) *api.APIError {
	if sbx.State != sandbox.StateRunning {
		return diskResizeNotRunning(sbx.SandboxID, sbx.State)
	}
	if sizeMB == sbx.TotalDiskSizeMB {
		return nil
	}
	if sizeMB < sbx.TotalDiskSizeMB {
		return &api.APIError{
			Code:      http.StatusBadRequest,
			ErrorCode: errCodeDiskSizeNotLarger,
			ClientMsg: fmt.Sprintf("Disk size %d MiB is not larger than the sandbox's current %d MiB: a disk can only grow", sizeMB, sbx.TotalDiskSizeMB),
			Err:       fmt.Errorf("disk resize from %d to %d MiB", sbx.TotalDiskSizeMB, sizeMB),
			Retryable: apierrors.NoRetry,
		}
	}

	return team.LimitDiskSize(limits, cmp.Or(sbx.DiskContentMB, sbx.TotalDiskSizeMB), sizeMB)
}

func diskResizeNotRunning(sandboxID string, state sandbox.State) *api.APIError {
	return &api.APIError{
		Code:      http.StatusConflict,
		ErrorCode: ErrCodeSandboxNotRunning,
		ClientMsg: utils.SandboxChangingStateMsg(sandboxID, state),
		Err:       &sandbox.NotRunningError{SandboxID: sandboxID, State: state},
	}
}

func diskResizeBusy(sandboxID string, err error) *api.APIError {
	return &api.APIError{
		Code:      http.StatusServiceUnavailable,
		ClientMsg: fmt.Sprintf("Sandbox '%s' is busy with another operation, please retry", sandboxID),
		Err:       err,
	}
}

func diskResizeStoreError(sandboxID string, err error) *api.APIError {
	var apiErr *api.APIError
	switch {
	case errors.As(err, &apiErr):
		return apiErr
	case errors.Is(err, sandbox.ErrLifecycleHeld):
		return &api.APIError{Code: http.StatusConflict, ClientMsg: utils.SandboxLifecycleHeldMsg(sandboxID), Err: err}
	case errors.Is(err, sandbox.ErrNotFound):
		return &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(sandboxID), Err: err}
	default:
		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error resizing sandbox disk", Err: err}
	}
}

// resizeSandboxDiskOnNode returns the size the node reports for the grown disk,
// nil when it does not say.
func (o *Orchestrator) resizeSandboxDiskOnNode(ctx context.Context, node *nodemanager.Node, sbx sandbox.Sandbox, sizeMB int64) (*int64, error) {
	ctx, span := tracer.Start(ctx, "resize-sandbox-disk-on-node",
		trace.WithAttributes(
			telemetry.WithSandboxID(sbx.SandboxID),
			attribute.Int64("disk_size_mb", sizeMB),
			attribute.Int64("previous_disk_size_mb", sbx.TotalDiskSizeMB),
		),
	)
	defer span.End()

	client, ctx := node.GetSandboxClient(ctx, sbx.TeamID.String())
	resp, err := client.Sandbox.ResizeDisk(ctx, &orchestratorgrpc.SandboxResizeDiskRequest{
		SandboxId:          sbx.SandboxID,
		DiskSizeMb:         sizeMB,
		PreviousDiskSizeMb: sbx.TotalDiskSizeMB,
		ExecutionId:        sbx.ExecutionID,
	})
	if err != nil {
		return nil, err
	}

	return resp.DiskSizeMb, nil //nolint:protogetter // nil tells an unknown size from an impossible one.
}

func diskResizeNodeError(sbx sandbox.Sandbox, err error) *api.APIError {
	wrapped := fmt.Errorf("failed to resize sandbox disk on node '%s': %w", sbx.NodeID, utils.UnwrapGRPCError(err))
	switch {
	case hasUserErrorCode(err, orchestratorgrpc.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED):
		return &api.APIError{
			Code:      http.StatusConflict,
			ErrorCode: ErrCodeDiskResizeRestartRequired,
			ClientMsg: fmt.Sprintf("Sandbox '%s' cannot grow its disk while running. Set allowRestart to true to grow it with a restart: files are kept, running processes are stopped", sbx.SandboxID),
			Err:       &DiskResizeRestartRequiredError{ExecutionID: sbx.ExecutionID, err: wrapped},
			Retryable: apierrors.NoRetry,
		}
	case isCheckpointInProgress(err):
		return &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ClientMsg: fmt.Sprintf("The disk of sandbox '%s' cannot be resized right now because the sandbox is being snapshotted, please retry", sbx.SandboxID),
			Err:       wrapped,
		}
	}

	switch status.Code(err) {
	// The record says running, so a node without the sandbox is ending it.
	case codes.NotFound:
		return &api.APIError{
			Code:      http.StatusConflict,
			ErrorCode: ErrCodeSandboxNotRunning,
			ClientMsg: fmt.Sprintf("Sandbox '%s' is not running", sbx.SandboxID),
			Err:       wrapped,
		}
	case codes.Unimplemented:
		return &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ErrorCode: errCodeFeatureUnsupported,
			ClientMsg: fmt.Sprintf("Sandbox '%s' runs on a node that does not support resizing its disk", sbx.SandboxID),
			Err:       wrapped,
			Retryable: apierrors.NoRetry,
		}
	case codes.ResourceExhausted:
		return &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ErrorCode: errCodeCapacityUnavailable,
			ClientMsg: fmt.Sprintf("The node of sandbox '%s' cannot hold the larger disk right now, please retry later", sbx.SandboxID),
			Err:       wrapped,
		}
	default:
		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error resizing sandbox disk", Err: wrapped}
	}
}
