package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/pause"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// Defined in the sandbox package so the evictor can classify them without an
// import cycle.
type (
	PauseQueueExhaustedError              = sandbox.PauseQueueExhaustedError
	PauseRefusedCheckpointInProgressError = sandbox.PauseRefusedCheckpointInProgressError
	PauseRefusedEnvdUnresponsiveError     = sandbox.PauseRefusedEnvdUnresponsiveError
	PauseRefusedGuestPoweredOffError      = sandbox.PauseRefusedGuestPoweredOffError
	PauseRefusedDiskWritesLostError       = sandbox.PauseRefusedDiskWritesLostError
	PauseUnsupportedError                 = sandbox.PauseUnsupportedError
)

// pauseRefusal classifies a node's answer to Pause as a refusal that left the
// sandbox running: ResourceExhausted is a disk that could not store every
// write, a checkpoint in flight or an unresponsive guest agent by its typed
// detail, and a busy node otherwise. A FailedPrecondition carrying the
// orchestrator's unsupported-pause detail is the permanent one. A
// FailedPrecondition without the detail, and every other answer, is nil: the
// failure is handled as before.
func pauseRefusal(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return nil
	}

	switch st.Code() {
	case codes.ResourceExhausted:
		if pauseRefusedFor(st, sandboxtypes.PauseRefusedDiskWritesLostReason) {
			return PauseRefusedDiskWritesLostError{}
		}
		if isCheckpointInProgress(err) {
			return PauseRefusedCheckpointInProgressError{}
		}
		if isGuestPoweredOff(err) {
			return PauseRefusedGuestPoweredOffError{}
		}
		if isEnvdUnresponsive(err) {
			return PauseRefusedEnvdUnresponsiveError{}
		}

		return PauseQueueExhaustedError{}
	case codes.FailedPrecondition:
		if unsupportedPauseRefusal(st) {
			return PauseUnsupportedError{}
		}
	}

	return nil
}

// pauseRefusalOf returns the refusal an error wraps, unwrapped and narrowed
// to its own type, or nil.
func pauseRefusalOf(err error) error {
	switch {
	case errors.Is(err, PauseRefusedCheckpointInProgressError{}):
		return PauseRefusedCheckpointInProgressError{}
	case errors.Is(err, PauseRefusedGuestPoweredOffError{}):
		return PauseRefusedGuestPoweredOffError{}
	case errors.Is(err, PauseRefusedEnvdUnresponsiveError{}):
		return PauseRefusedEnvdUnresponsiveError{}
	case errors.Is(err, PauseQueueExhaustedError{}):
		return PauseQueueExhaustedError{}
	case errors.Is(err, PauseUnsupportedError{}):
		return PauseUnsupportedError{}
	case errors.Is(err, PauseRefusedDiskWritesLostError{}):
		return PauseRefusedDiskWritesLostError{}
	default:
		return nil
	}
}

// waitedForSandboxDeleted reports whether err is the failure of a transition
// its starter ended with ErrSandboxDeleted. A request that waited for the
// transition reads the failure back from the store, which keeps only its text.
func waitedForSandboxDeleted(err error) bool {
	failed, ok := errors.AsType[*sandbox.TransitionFailedError](err)

	return ok && strings.Contains(failed.Message, ErrSandboxDeleted.Error())
}

// pauseSandbox takes the snapshot opts asks for: its kind, and whether the
// node must refuse it when the guest agent does not answer. It returns the
// snapshot's build and leaves the size of the captured disk in sbx.
func (o *Orchestrator) pauseSandbox(ctx context.Context, node *nodemanager.Node, sbx *sandbox.Sandbox, opts sandbox.RemoveOpts) (uuid.UUID, error) {
	ctx, span := tracer.Start(ctx, "pause-sandbox")
	defer span.End()

	filesystemOnly := opts.FilesystemOnly

	result, err := o.beginSnapshotBuild(ctx, *sbx, node, filesystemOnly)
	if err != nil {
		if !errors.Is(err, ErrSandboxDeleted) {
			telemetry.ReportCriticalError(ctx, "error inserting snapshot for env", err)
		}

		return uuid.Nil, fmt.Errorf("%w: %w", errPauseNotSent, err)
	}

	// The snapshot's CPU info is pinned to the source build (see
	// buildUpsertSnapshotParams), so the node the pause physically ran on is not
	// persisted. Log it for debugging cross-generation pools.
	originNodeCPU := node.MachineInfo()
	logger.L().Info(ctx, "Snapshotting sandbox",
		logger.WithSandboxID(sbx.SandboxID),
		zap.String("origin_node_id", node.ID),
		zap.String("origin_node_cpu_architecture", originNodeCPU.CPUArchitecture),
		zap.String("origin_node_cpu_family", originNodeCPU.CPUFamily),
		zap.String("origin_node_cpu_model", originNodeCPU.CPUModel),
		zap.String("origin_node_cpu_model_name", originNodeCPU.CPUModelName),
		zap.Strings("origin_node_cpu_flags", originNodeCPU.CPUFlags),
		zap.String("source_build_id", sbx.BuildID.String()),
	)

	if err := checkRestartPauseTime(ctx); err != nil {
		o.failSnapshotBuild(ctx, result.BuildID, err)

		return uuid.Nil, fmt.Errorf("%w: %w", errPauseNotSent, err)
	}

	// The node is strict unless told it may proceed, so an API that cannot
	// persist its answer never gets an unmarked snapshot of a hung guest.
	captured, envdUnresponsive, capturedDiskSizeMB, err := snapshotInstance(ctx, node, *sbx, result.TemplateID, result.BuildID.String(), filesystemOnly, !opts.RequireEnvdHealthy && !filesystemOnly)
	if err != nil {
		// The build is already committed, and nothing reaps one left non-terminal.
		o.failSnapshotBuild(ctx, result.BuildID, err)

		if refusal := pauseRefusalOf(err); refusal != nil {
			telemetry.ReportEvent(ctx, "pause refused by the node", telemetry.WithSandboxID(sbx.SandboxID))

			return uuid.Nil, refusal
		}

		telemetry.ReportCriticalError(ctx, "error pausing sandbox", err)

		return uuid.Nil, fmt.Errorf("error pausing sandbox: %w", err)
	}

	if takeReportedDiskSize(ctx, sbx, capturedDiskSizeMB) {
		result.diskSizeMB, result.diskResizesMB = sbx.TotalDiskSizeMB, diskResizeSizesMB(*sbx)
	}

	// A disk-only capture has no memory for the mark to describe, whatever
	// the node answered.
	marked := envdUnresponsive && !captured
	if marked {
		reason := pause.ReasonRequest
		if opts.Eviction {
			reason = pause.ReasonTimeout
		}
		pause.LogGuestAgentUnresponsive(ctx, sbx.SandboxID, sbx.TeamID.String(), reason, filesystemOnly)
	}

	// The node may capture a full pause as disk-only (a powered-off guest);
	// both records carry the kind it took.
	result.params.Config.PausedExecutionID = sbx.ExecutionID
	if err := o.finishSnapshotBuild(ctx, result, captured, marked); err != nil {
		telemetry.ReportCriticalError(ctx, "error pausing sandbox", err)

		return uuid.Nil, fmt.Errorf("error pausing sandbox: %w: %w", errCaptured, err)
	}

	return result.BuildID, nil
}

// snapshotInstance pauses the sandbox on its node and reports whether the
// snapshot it took is disk-only, and whether the node took it while the
// guest agent did not answer its health probe, which allowEnvdUnresponsive
// lets it do. diskSizeMB is the size of the captured disk, nil when the node does
// not say.
func snapshotInstance(ctx context.Context, node *nodemanager.Node, sbx sandbox.Sandbox, templateID, buildID string, filesystemOnly, allowEnvdUnresponsive bool) (captured, envdUnresponsive bool, diskSizeMB *int64, err error) {
	childCtx, childSpan := tracer.Start(ctx, "snapshot-instance")
	defer childSpan.End()

	client, childCtx := node.GetSandboxClient(childCtx, sbx.TeamID.String())
	resp, err := client.Sandbox.Pause(
		childCtx, &orchestrator.SandboxPauseRequest{
			SandboxId:             sbx.SandboxID,
			TemplateId:            templateID,
			BuildId:               buildID,
			FilesystemOnly:        filesystemOnly,
			AllowEnvdUnresponsive: allowEnvdUnresponsive,
			ConfirmEndWithinMs:    confirmPauseEndWithin(childCtx).Milliseconds(),
		},
	)

	if err == nil {
		telemetry.ReportEvent(ctx, "Paused sandbox")

		// A node without the field answers false: it took what was asked.
		return filesystemOnly || resp.GetFilesystemOnly(), resp.GetEnvdUnresponsive(), resp.DiskSizeMb, nil //nolint:protogetter // nil tells an unknown size from an impossible one.
	}

	if refusal := pauseRefusal(err); refusal != nil {
		logger.L().Warn(ctx, "Pause refused by the node", logger.WithSandboxID(sbx.SandboxID), zap.String("refusal", refusal.Error()), zap.String("node_message", status.Convert(err).Message()))

		return false, false, nil, refusal
	}

	return false, false, nil, fmt.Errorf("failed to pause sandbox '%s': %w", sbx.SandboxID, err)
}

func (o *Orchestrator) WaitForStateChange(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	return o.sandboxStore.WaitForStateChange(ctx, teamID, sandboxID)
}

func buildUpsertSnapshotParams(sbx sandbox.Sandbox, node *nodemanager.Node, filesystemOnly bool) queries.UpsertSnapshotParams {
	metadata := types.JSONBStringMap(sbx.Metadata)
	if metadata == nil {
		metadata = types.JSONBStringMap{}
	}

	var clusterID *uuid.UUID
	if sbx.ClusterID != consts.LocalClusterID {
		clusterID = &sbx.ClusterID
	}

	pausedTTL := PausedTTLSeconds(sbx.PausedTTL)

	return queries.UpsertSnapshotParams{
		// Used if there's no snapshot for this sandbox yet
		TemplateID:     id.Generate(),
		TeamID:         sbx.TeamID,
		ClusterID:      clusterID,
		BaseTemplateID: sbx.BaseTemplateID,
		SandboxID:      sbx.SandboxID,
		StartedAt:      pgtype.Timestamptz{Time: sbx.StartTime, Valid: true},
		Vcpu:           sbx.VCpu,
		RamMb:          sbx.RamMB,
		// What the allowance of free disk has been used for, so a start from
		// this build derives the content it was made from. 0 when unknown.
		FreeDiskSizeMb:      snapshotFreeDiskSizeMB(sbx),
		TotalDiskSizeMb:     &sbx.TotalDiskSizeMB,
		Metadata:            metadata,
		KernelVersion:       sbx.KernelVersion,
		FirecrackerVersion:  sbx.FirecrackerVersion,
		EnvdVersion:         &sbx.EnvdVersion,
		Secure:              sbx.EnvdAccessToken != nil,
		AllowInternetAccess: sbx.AllowInternetAccess,
		AutoPause:           sbx.AutoPause,
		Config: &types.PausedSandboxConfig{
			Version:                 types.PausedSandboxConfigVersion,
			Network:                 sbx.Network,
			AutoResume:              sbx.AutoResume,
			VolumeMounts:            sbx.VolumeMounts,
			FilesystemOnly:          filesystemOnly,
			AutoPauseFilesystemOnly: sbx.AutoPauseFilesystemOnly,
			Iam:                     sbx.Iam,
			WorkloadType:            sbx.WorkloadType,
			WorkloadID:              sbx.WorkloadID,
			WorkloadRevision:        sbx.WorkloadRevision,
			PausedTTL:               pausedTTL,
		},
		OriginNodeID: node.ID,
		StatusGroup:  types.BuildStatusGroupInProgress,
		// Pin the snapshot's CPU info to the source build instead of the executing
		// node, so a pause/resume across CPU generations stays compatible.
		SourceBuildID:       sbx.BuildID,
		BuildFilesystemOnly: filesystemOnly,
		StartMemoryMb:       snapshotStartMemoryMB(sbx),
		DiskResizesMb:       diskResizeSizesMB(sbx),
	}
}

// snapshotStartMemoryMB is the size a snapshot build records for its starts: the
// memory the sandbox ran with, when its record knows it. It lives on the new
// build, so it becomes the sandbox's size only when that build is ready; a pause
// that fails leaves the size of the last ready build in force.
func snapshotStartMemoryMB(sbx sandbox.Sandbox) *int64 {
	if sbx.MemoryMB <= 0 {
		return nil
	}
	memoryMB := sbx.MemoryMB

	return &memoryMB
}

// pendingSnapshot keeps the sandbox settings that belong to this capture
// until the node reports success. A resume still uses the previous build.
type pendingSnapshot struct {
	queries.UpsertSnapshotRow

	params queries.UpsertSnapshotParams
	// diskSizeMB is the captured disk's size as the node reported it, 0 when it
	// did not. The build's row may have been begun with an older one.
	diskSizeMB int64
	// diskResizesMB are the resizes still open at that size.
	diskResizesMB []int64
}

func (o *Orchestrator) beginSnapshotBuild(ctx context.Context, sbx sandbox.Sandbox, node *nodemanager.Node, filesystemOnly bool) (pendingSnapshot, error) {
	if err := o.snapshotUpsertSem.Acquire(ctx, 1); err != nil {
		return pendingSnapshot{}, err
	}
	defer o.snapshotUpsertSem.Release(1)

	params := buildUpsertSnapshotParams(sbx, node, filesystemOnly)
	params.RefuseDeleted = slices.Contains(o.sandboxDataDeletionClusters, sbx.ClusterID)
	row, err := o.sqlcDB.UpsertSnapshot(ctx, params)
	if err != nil {
		// With RefuseDeleted the statement returns no row only when it refused.
		if params.RefuseDeleted && dberrors.IsNotFoundError(err) {
			return pendingSnapshot{}, ErrSandboxDeleted
		}

		return pendingSnapshot{}, fmt.Errorf("error upserting snapshot: %w", err)
	}

	if row.MaxRamMb != nil && params.StartMemoryMb == nil {
		reportMemorySizeUnknown(ctx, "pause", params.RamMb, *row.MaxRamMb,
			logger.WithSandboxID(params.SandboxID),
			logger.WithBuildID(row.BuildID.String()),
		)
	}

	return pendingSnapshot{UpsertSnapshotRow: row, params: params}, nil
}
