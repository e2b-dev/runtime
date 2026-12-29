package orchestrator

import (
	"context"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const (
	// diskSizeReadTimeout bounds asking the node for a disk's size.
	diskSizeReadTimeout = 5 * time.Second
)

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
