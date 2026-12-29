package nodemanager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const (
	// diskRepairTimeout bounds what the repair of disk sizes adds to a node's sync.
	diskRepairTimeout = 10 * time.Second

	// diskSizeRecheck is how long a record compared with its node's report is not
	// read again while the report stays the same. A resize whose API instance died
	// before it asked the node leaves the reported size as it was, and only the
	// record shows it.
	diskSizeRecheck = 10 * time.Minute
)

var (
	// ErrDiskSizeUnknown is the node not saying how large a sandbox's disk is.
	ErrDiskSizeUnknown = errors.New("the node does not report the disk's size")

	errSandboxOnAnotherNode = errors.New("the sandbox's record names another node")
)

// comparedDiskSize is a reported size its sandbox's record was compared with.
type comparedDiskSize struct {
	sizeMB int64
	at     time.Time
}

// DiskSizeMB asks the node for the total size of the disk of one execution of a
// sandbox, running or ended a short while ago.
func (n *Node) DiskSizeMB(ctx context.Context, teamID uuid.UUID, sandboxID, executionID string) (int64, error) {
	client, ctx := n.GetSandboxClient(ctx, teamID.String())
	resp, err := client.Sandbox.DiskSize(ctx, &orchestrator.SandboxDiskSizeRequest{SandboxId: sandboxID, ExecutionId: executionID})
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrDiskSizeUnknown, err)
	}
	if resp.DiskSizeMb == nil { //nolint:protogetter // nil tells an unknown size from an impossible one.
		return 0, ErrDiskSizeUnknown
	}

	return resp.GetDiskSizeMb(), nil
}

// RepairDiskSize writes the size the node reports into the sandbox's record. It
// asks the node under the record's lock: no resize is being sent then, so the
// answer cannot be older than a size the record already holds. A migration keeps
// the execution, so only the node the record names is believed.
func (n *Node) RepairDiskSize(ctx context.Context, store *sandbox.Store, teamID uuid.UUID, sandboxID, executionID string) error {
	_, err := store.Update(ctx, teamID, sandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
		if sbx.ExecutionID != executionID {
			return sbx, sandbox.ErrExecutionMismatch
		}
		if sbx.State != sandbox.StateRunning {
			return sbx, &sandbox.NotRunningError{SandboxID: sandboxID, State: sbx.State}
		}
		if !n.hosts(sbx) {
			return sbx, errSandboxOnAnotherNode
		}
		sizeMB, err := n.DiskSizeMB(ctx, teamID, sandboxID, executionID)
		if err != nil {
			return sbx, err
		}

		return sbx.WithDiskSize(sizeMB)
	})
	if err != nil {
		return fmt.Errorf("repair disk size: %w", err)
	}

	return nil
}

func (n *Node) hosts(sbx sandbox.Sandbox) bool {
	return sbx.NodeID == n.ID && sbx.ClusterID == n.ClusterID
}

// repairDiskSizes repairs the records of this node's sandboxes that hold another
// disk size than the node reports, or a resize that never reached it.
func (n *Node) repairDiskSizes(ctx context.Context, store *sandbox.Store, reported []sandbox.NodeSandbox) {
	if !n.comparedDiskSizesMu.TryLock() {
		return
	}
	defer n.comparedDiskSizesMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, diskRepairTimeout)
	defer cancel()

	compared := make(map[string]comparedDiskSize)
	for _, sbx := range reported {
		if sbx.DiskSizeMB == 0 || sbx.EndedOnNode() {
			continue
		}
		if last, ok := n.comparedDiskSizes[sbx.ExecutionID]; ok && last.sizeMB == sbx.DiskSizeMB && time.Since(last.at) < diskSizeRecheck {
			compared[sbx.ExecutionID] = last

			continue
		}
		if ctx.Err() != nil {
			continue
		}

		record, err := store.Get(ctx, sbx.TeamID, sbx.SandboxID)
		if err != nil || record.ExecutionID != sbx.ExecutionID || record.State != sandbox.StateRunning || !n.hosts(record) {
			continue
		}
		if record.TotalDiskSizeMB != sbx.DiskSizeMB || record.DiskSizeInDoubt() {
			err = n.RepairDiskSize(ctx, store, sbx.TeamID, sbx.SandboxID, sbx.ExecutionID)
		}
		if err != nil {
			logger.L().Warn(ctx, "Failed to repair a sandbox's disk size",
				zap.Error(err),
				logger.WithSandboxID(sbx.SandboxID),
				logger.WithNodeID(n.ID),
				zap.Int64("recorded_size_mb", record.TotalDiskSizeMB),
				zap.Int64("reported_size_mb", sbx.DiskSizeMB),
			)
		}
		// A report that cannot be true is not asked about again at every sync.
		if err == nil || errors.Is(err, sandbox.ErrDiskSizeRefused) {
			compared[sbx.ExecutionID] = comparedDiskSize{sizeMB: sbx.DiskSizeMB, at: time.Now()}
		}
	}
	n.comparedDiskSizes = compared
}
