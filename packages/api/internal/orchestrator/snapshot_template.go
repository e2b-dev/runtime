package orchestrator

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

type SnapshotTemplateResult struct {
	TemplateID string
	BuildID    uuid.UUID
}

type SnapshotTemplateOpts struct {
	// ExistingTemplateID is set when the alias resolved to an existing template owned by the team.
	ExistingTemplateID *string
	// Alias is the parsed alias name (without namespace). Set when a name was provided.
	Alias *string
	// Namespace is the team slug used for alias scoping. Set when a name was provided.
	Namespace *string
	// Tag is the build tag parsed from the name, defaults to "default".
	Tag string
	// FilesystemOnly persists the rootfs without a memory snapshot; sandboxes
	// created from the template cold-boot. The source sandbox keeps running.
	FilesystemOnly bool
}

// CreateSnapshotTemplate captures a reusable snapshot with the requested name and tag.
func (o *Orchestrator) CreateSnapshotTemplate(ctx context.Context, teamID uuid.UUID, sandboxID string, opts SnapshotTemplateOpts) (SnapshotTemplateResult, error) {
	ctx, span := tracer.Start(ctx, "create-snapshot-template")
	defer span.End()

	var result SnapshotTemplateResult
	err := o.withCheckpoint(ctx, teamID, sandboxID, func(cp checkpointSession) error {
		sbx := cp.transition.Sandbox
		// EnsureSnapshotSupport answers the handler first. Both of its checks
		// run again here, before anything is written: for every caller, and
		// against the node the sandbox runs on now, which a pause and a
		// resume since that answer can have changed.
		if o.snapshotNameRefused(sbx.ClusterID, opts) {
			return ErrSnapshotNameUnsupported
		}
		if err := checkSnapshotSupport(cp.node, opts); err != nil {
			return err
		}

		build, err := o.beginSnapshotBuild(ctx, sbx, cp.node, opts.FilesystemOnly)
		if err != nil {
			return err
		}

		templateID, err := o.resolveOrCreateSnapshotTemplate(ctx, sandboxID, teamID, build.BuildID, sbx.NodeID, sbx.ClusterID, opts)
		if err != nil {
			o.failSnapshotBuild(ctx, build.BuildID, err)

			return err
		}

		if err := o.captureCheckpoint(ctx, cp, checkpointBuild{
			id:             build.BuildID,
			envID:          templateID,
			filesystemOnly: opts.FilesystemOnly,
			publish: func(disk capturedDisk) error {
				build.diskSizeMB, build.diskResizesMB = disk.sizeMB, disk.resizesMB

				return o.finishSnapshotBuild(ctx, build, opts.FilesystemOnly, false)
			},
		}); err != nil {
			return err
		}

		result = SnapshotTemplateResult{TemplateID: templateID, BuildID: build.BuildID}

		return nil
	})

	return result, err
}

// The pool sets no statement timeout, so a detached write blocked on a lock has
// nothing else to stop it.
const buildStatusWriteTimeout = 10 * time.Second

func detachedBuildStatusCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), buildStatusWriteTimeout)
}

// finishSnapshotBuild publishes the build and its resume settings atomically.
// The node can capture a powered-off guest as disk-only even when asked for
// memory. Use the actual kind for both the build and the sandbox.
func (o *Orchestrator) finishSnapshotBuild(ctx context.Context, build pendingSnapshot, filesystemOnly, envdUnresponsive bool) error {
	writeCtx, cancel := detachedBuildStatusCtx(ctx)
	defer cancel()

	params := build.params
	// The database may have committed even if the reply and the follow-up
	// status check both failed. A cached miss would then hide the capture.
	defer o.snapshotCache.Invalidate(context.WithoutCancel(ctx), params.SandboxID)

	config := *params.Config
	config.FilesystemOnly = filesystemOnly

	totalDiskSizeMB, freeDiskSizeMB := publishedDiskSizeMB(build.diskSizeMB, *params.TotalDiskSizeMb, params.FreeDiskSizeMb)

	return o.sqlcDB.PublishSnapshotBuild(writeCtx, queries.FinishSnapshotBuildParams{
		BuildID:             build.BuildID,
		SandboxID:           params.SandboxID,
		Metadata:            params.Metadata,
		StartedAt:           params.StartedAt,
		AllowInternetAccess: params.AllowInternetAccess,
		OriginNodeID:        params.OriginNodeID,
		AutoPause:           params.AutoPause,
		Config:              &config,
		FilesystemOnly:      filesystemOnly,
		EnvdUnresponsive:    envdUnresponsive,
		TotalDiskSizeMb:     totalDiskSizeMB,
		FreeDiskSizeMb:      freeDiskSizeMB,
		DiskResizesMb:       build.diskResizesMB,
	})
}

// failSnapshotBuild marks a snapshot build failed, detached for the same reason
// as finishSnapshotBuild.
func (o *Orchestrator) failSnapshotBuild(ctx context.Context, buildID uuid.UUID, cause error) {
	writeCtx, cancel := detachedBuildStatusCtx(ctx)
	defer cancel()

	err := o.sqlcDB.UpdateEnvBuildStatus(writeCtx, queries.UpdateEnvBuildStatusParams{
		StatusGroup: types.BuildStatusGroupFailed,
		FinishedAt:  new(time.Now()),
		Reason:      types.BuildReason{Message: cause.Error()},
		BuildID:     buildID,
	})
	if err != nil {
		telemetry.ReportError(ctx, "error failing build", err)
	}
}

func (o *Orchestrator) resolveOrCreateSnapshotTemplate(
	ctx context.Context,
	sandboxID string,
	teamID uuid.UUID,
	buildID uuid.UUID,
	originNodeID string,
	clusterID uuid.UUID,
	opts SnapshotTemplateOpts,
) (string, error) {
	// Existing template — just assign the build
	if opts.ExistingTemplateID != nil {
		rows, err := o.sqlcDB.CreateTemplateBuildAssignment(ctx, queries.CreateTemplateBuildAssignmentParams{
			TemplateID: *opts.ExistingTemplateID,
			BuildID:    buildID,
			Tag:        opts.Tag,
		})
		if err != nil {
			return "", fmt.Errorf("error assigning build to existing template: %w", err)
		}
		if rows == 0 {
			return "", fmt.Errorf("template '%s' not found", *opts.ExistingTemplateID)
		}

		return *opts.ExistingTemplateID, nil
	}

	var clusterIDPtr *uuid.UUID
	if clusterID != consts.LocalClusterID {
		clusterIDPtr = &clusterID
	}

	// Create new snapshot template env
	refuseDeleted := slices.Contains(o.sandboxDataDeletionClusters, clusterID)
	envID, err := o.sqlcDB.CreateSnapshotTemplateEnv(ctx, queries.CreateSnapshotTemplateEnvParams{
		SnapshotID:    id.Generate(),
		TeamID:        teamID,
		ClusterID:     clusterIDPtr,
		SandboxID:     sandboxID,
		OriginNodeID:  &originNodeID,
		BuildID:       &buildID,
		Tag:           opts.Tag,
		RefuseDeleted: refuseDeleted,
	})
	if err != nil {
		// With RefuseDeleted the statement returns no row when the project
		// was deleted after the build was recorded.
		if refuseDeleted && dberrors.IsNotFoundError(err) {
			return "", ErrSandboxDeleted
		}

		return "", fmt.Errorf("error creating snapshot template env: %w", err)
	}

	// Create alias if a name was provided
	if opts.Alias != nil && opts.Namespace != nil {
		err = o.sqlcDB.CreateTemplateAlias(ctx, queries.CreateTemplateAliasParams{
			Alias:      *opts.Alias,
			TemplateID: envID,
			Namespace:  opts.Namespace,
		})
		if err != nil {
			return "", fmt.Errorf("error creating alias '%s': %w", *opts.Alias, err)
		}
	}

	return envID, nil
}

// NodeFeatureMissingError reports a snapshot option the sandbox's orchestrator
// predates. The sandbox cannot move to a newer one short of a pause and
// resume, so the caller must change the request.
type NodeFeatureMissingError struct {
	NodeID      string
	NodeVersion string
	Feature     string
	MinVersion  string
}

func (e NodeFeatureMissingError) Error() string {
	return fmt.Sprintf("node '%s' runs orchestrator %q, below %s required for %s", e.NodeID, e.NodeVersion, e.MinVersion, e.Feature)
}

// snapshotNameRefused reports whether a snapshot of a sandbox on clusterID
// cannot take the name opts asks for. A snapshot saved under a name that
// already has one gets no record of its own to tie it to its sandbox, so a
// cluster listed in cfg.Config.SandboxDataDeletionClusters takes no names.
func (o *Orchestrator) snapshotNameRefused(clusterID uuid.UUID, opts SnapshotTemplateOpts) bool {
	return (opts.Alias != nil || opts.ExistingTemplateID != nil) && slices.Contains(o.sandboxDataDeletionClusters, clusterID)
}

// EnsureSnapshotSupport refuses a name on a cluster that takes none, and a
// snapshot option the sandbox's orchestrator release does not implement. It
// needs no state transition, so the handler runs it before the sandbox leaves
// Running: a node that predates the request field would take a memory
// checkpoint and answer as if it had not. The name is tested first: its
// refusal is final, and the node's can invite a retry.
func (o *Orchestrator) EnsureSnapshotSupport(ctx context.Context, sbx sandbox.Sandbox, opts SnapshotTemplateOpts) error {
	if o.snapshotNameRefused(sbx.ClusterID, opts) {
		return ErrSnapshotNameUnsupported
	}

	if !opts.FilesystemOnly {
		return nil
	}

	node := o.getOrConnectNode(ctx, sbx.ClusterID, sbx.NodeID)
	if node == nil {
		return fmt.Errorf("node '%s' not found", sbx.NodeID)
	}

	return checkSnapshotSupport(node, opts)
}

func checkSnapshotSupport(node *nodemanager.Node, opts SnapshotTemplateOpts) error {
	if !opts.FilesystemOnly {
		return nil
	}

	requirement := placement.Require(placement.FilesystemOnlyCheckpoint)
	if placement.NodeSatisfiesFeatures(node, requirement) {
		return nil
	}

	return NodeFeatureMissingError{
		NodeID:      node.ID,
		NodeVersion: node.Metadata().Version,
		Feature:     placement.FilesystemOnlyCheckpoint.Name(),
		MinVersion:  requirement.MinVersion(),
	}
}

// FilesystemOnlyDisabledError is the orchestrator refusing a filesystem-only
// checkpoint because its flag is off there, after the API's own pre-flight let
// the request through (the two evaluations can briefly disagree).
type FilesystemOnlyDisabledError struct{}

func (FilesystemOnlyDisabledError) Error() string {
	return "filesystem-only checkpoint disabled on the sandbox's node"
}

// Read through the gRPC status package: the gogo one used for codes
// cannot decode this detail type.
func isFilesystemOnlyDisabled(err error) bool {
	return hasUserErrorCode(err, orchestrator.UserErrorCode_FILESYSTEM_ONLY_CHECKPOINT_DISABLED)
}

// isCheckpointInProgress reports a node's refusal to snapshot while another
// checkpoint of the same sandbox is in flight, by its typed detail: the Pause
// and Checkpoint RPCs answer it with different codes and messages.
func isCheckpointInProgress(err error) bool {
	return hasUserErrorCode(err, orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS)
}

// isEnvdUnresponsive reports a node's refusal of a memory pause because the
// sandbox's guest agent did not answer its health probe, by its typed detail.
func isEnvdUnresponsive(err error) bool {
	return hasUserErrorCode(err, orchestrator.UserErrorCode_ENVD_UNRESPONSIVE)
}

// isGuestPoweredOff reports an envd refusal whose guest powered off while
// the probe waited.
func isGuestPoweredOff(err error) bool {
	return hasUserErrorCode(err, orchestrator.UserErrorCode_GUEST_POWERED_OFF)
}

func hasUserErrorCode(err error, code orchestrator.UserErrorCode) bool {
	st, ok := grpcstatus.FromError(err)
	if !ok {
		return false
	}
	for _, detail := range st.Details() {
		if userErr, ok := detail.(*orchestrator.UserError); ok && userErr.GetCode() == code {
			return true
		}
	}

	return false
}
