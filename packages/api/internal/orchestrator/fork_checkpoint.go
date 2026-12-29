package orchestrator

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
)

// ForkCheckpoint pins the private environment and ready build shared by
// all children of a single fork request.
type ForkCheckpoint struct {
	EnvID     string
	BuildID   uuid.UUID
	Build     *queries.EnvBuild
	ClusterID uuid.UUID
	Config    ForkConfig
}

// ForkConfig contains only the settings that follow a fork. The child gets
// its own identity, credentials and placement.
type ForkConfig struct {
	Metadata                map[string]string
	AllowInternetAccess     *bool
	Network                 *types.SandboxNetworkConfig
	AutoPause               bool
	AutoPauseFilesystemOnly bool
	AutoResume              *types.SandboxAutoResumeConfig
	PausedTTL               *time.Duration
	VolumeMounts            []*types.SandboxVolumeMountConfig
	Iam                     *types.SandboxIam
}

// beginForkBuild creates the private environment, build and assignment
// together. A fork never advances the parent's resume point.
func (o *Orchestrator) beginForkBuild(ctx context.Context, cp checkpointSession) (queries.GetForkBuildParams, error) {
	if err := o.snapshotUpsertSem.Acquire(ctx, 1); err != nil {
		return queries.GetForkBuildParams{}, err
	}
	defer o.snapshotUpsertSem.Release(1)

	sbx := cp.transition.Sandbox
	key := queries.GetForkBuildParams{
		ForkEnvID: id.Generate(),
		BuildID:   uuid.New(),
		SandboxID: sbx.SandboxID,
		TeamID:    sbx.TeamID,
	}
	if sbx.ClusterID != consts.LocalClusterID {
		key.ClusterID = &sbx.ClusterID
	}

	memory := snapshotStartMemoryMB(sbx)
	params := queries.CreateForkBuildParams{
		ForkEnvID:          key.ForkEnvID,
		BuildID:            key.BuildID,
		SandboxID:          key.SandboxID,
		TeamID:             key.TeamID,
		ClusterID:          key.ClusterID,
		SourceBuildID:      sbx.BuildID,
		OriginNodeID:       &cp.node.ID,
		Vcpu:               sbx.VCpu,
		MaxVcpu:            sbx.MaxVCpu,
		RamMb:              sbx.RamMB,
		MaxRamMb:           sbx.MaxMemoryMB,
		StartMemoryMb:      memory,
		FreeDiskSizeMb:     snapshotFreeDiskSizeMB(sbx),
		TotalDiskSizeMb:    &sbx.TotalDiskSizeMB,
		DiskResizesMb:      diskResizeSizesMB(sbx),
		KernelVersion:      sbx.KernelVersion,
		FirecrackerVersion: sbx.FirecrackerVersion,
		EnvdVersion:        &sbx.EnvdVersion,
		RefuseDeleted:      slices.Contains(o.sandboxDataDeletionClusters, sbx.ClusterID),
	}
	row, err := o.sqlcDB.CreateForkBuild(ctx, params)
	// No row is a refusal, or a repeat of the statement that overlapped its
	// first attempt. That attempt has committed by then, so a second run
	// returns its fork, and only a refusal returns no row twice. The second
	// run decides nothing else: a fork that was not refused fails on the
	// first run's answer.
	if params.RefuseDeleted && dberrors.IsNotFoundError(err) {
		if _, secondErr := o.sqlcDB.CreateForkBuild(ctx, params); dberrors.IsNotFoundError(secondErr) {
			return queries.GetForkBuildParams{}, ErrSandboxDeleted
		}
	}
	if err != nil {
		return queries.GetForkBuildParams{}, fmt.Errorf("create fork build: %w", err)
	}
	if row.MaxRamMb != nil && memory == nil {
		reportMemorySizeUnknown(ctx, "fork", sbx.RamMB, *row.MaxRamMb,
			logger.WithSandboxID(sbx.SandboxID), logger.WithBuildID(row.BuildID.String()))
	}

	return key, nil
}

// CreateForkCheckpoint records one private memory checkpoint per request.
func (o *Orchestrator) CreateForkCheckpoint(ctx context.Context, teamID uuid.UUID, sandboxID string) (ForkCheckpoint, error) {
	ctx, span := tracer.Start(ctx, "create-fork-checkpoint")
	defer span.End()

	var result ForkCheckpoint
	err := o.withCheckpoint(ctx, teamID, sandboxID, func(cp checkpointSession) error {
		sbx := cp.transition.Sandbox
		key, err := o.beginForkBuild(ctx, cp)
		if err != nil {
			return err
		}

		if err := o.captureCheckpoint(ctx, cp, checkpointBuild{
			id:    key.BuildID,
			envID: key.ForkEnvID,
			publish: func(disk capturedDisk) error {
				writeCtx, cancel := detachedBuildStatusCtx(ctx)
				defer cancel()
				totalDiskSizeMB, freeDiskSizeMB := publishedDiskSizeMB(disk.sizeMB, sbx.TotalDiskSizeMB, snapshotFreeDiskSizeMB(sbx))

				return o.sqlcDB.FinishForkBuild(writeCtx, queries.FinishForkBuildParams{
					ForkEnvID: key.ForkEnvID, BuildID: key.BuildID,
					TotalDiskSizeMb: totalDiskSizeMB, FreeDiskSizeMb: freeDiskSizeMB, DiskResizesMb: disk.resizesMB,
				})
			},
		}); err != nil {
			return err
		}

		// Boot every sibling from the exact verified build, independent of tags.
		ready, err := o.sqlcDB.GetForkBuild(ctx, key)
		if err != nil {
			return fmt.Errorf("read ready fork checkpoint: %w", err)
		}

		result = ForkCheckpoint{
			EnvID:     key.ForkEnvID,
			BuildID:   ready.ID,
			Build:     &ready,
			ClusterID: sbx.ClusterID,
			// A later lookup could see another execution or network policy.
			Config: ForkConfig{
				Metadata:                sbx.Metadata,
				AllowInternetAccess:     sbx.AllowInternetAccess,
				Network:                 sbx.Network,
				AutoPause:               sbx.AutoPause,
				AutoPauseFilesystemOnly: sbx.AutoPauseFilesystemOnly,
				AutoResume:              sbx.AutoResume,
				PausedTTL:               sbx.PausedTTL,
				VolumeMounts:            sbx.VolumeMounts,
				Iam:                     sbx.Iam,
			},
		}

		return nil
	})

	return result, err
}
