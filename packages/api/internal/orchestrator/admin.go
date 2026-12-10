package orchestrator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	catalog "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-catalog"
)

func (o *Orchestrator) TeamRunningSandboxCounts(ctx context.Context) (map[uuid.UUID]int64, error) {
	return o.sandboxStore.TeamsWithSandboxes(ctx)
}

func (o *Orchestrator) AdminNodes(clusterID uuid.UUID) ([]*api.Node, error) {
	var result []*api.Node

	for _, n := range o.nodes.Items() {
		if n.ClusterID != clusterID {
			continue
		}

		result = append(result, nodemanager.APINode(n.ID, n.ClusterID, n.View(), n.CreateCounts()))
	}

	slices.SortFunc(result, func(i, j *api.Node) int {
		return cmp.Compare(i.Id, j.Id)
	})

	return result, nil
}

func (o *Orchestrator) AdminNodeDetail(clusterID uuid.UUID, nodeID string) (*api.NodeDetail, error) {
	n := o.GetNode(clusterID, nodeID)
	if n == nil {
		return nil, ErrNodeNotFound
	}

	return nodemanager.APINodeDetail(n.ID, n.ClusterID, n.View(), n.CreateCounts()), nil
}

// AdminNodeSandboxes lists the sandboxes nodeExecutions finds on the node.
func (o *Orchestrator) AdminNodeSandboxes(ctx context.Context, clusterID uuid.UUID, nodeID string) (*api.NodeSandboxes, error) {
	records, err := o.nodeExecutions(ctx, clusterID, nodeID)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	items := make([]api.NodeSandbox, 0, len(records))
	for _, sbx := range records {
		executionID, err := uuid.Parse(sbx.ExecutionID)
		if err != nil {
			return nil, fmt.Errorf("sandbox %q execution ID: %w", sbx.SandboxID, err)
		}
		networkMode := string(catalog.NetworkModeLegacy)
		if sbx.NetworkPlacement != nil {
			networkMode = sbx.NetworkPlacement.GetNetworkMode()
		}
		item := api.NodeSandbox{
			TeamID:          sbx.TeamID,
			SandboxID:       sbx.SandboxID,
			ExecutionID:     executionID,
			NetworkMode:     networkMode,
			VolumesAttached: len(sbx.VolumeMounts) > 0,
		}
		if sbx.Held(now) {
			until := time.UnixMilli(sbx.LifecycleHoldUntil)
			item.LifecycleHoldUntil = &until
		}
		items = append(items, item)
	}

	return &api.NodeSandboxes{NodeID: nodeID, ObservedAt: now, Items: items}, nil
}

// nodeExecutions lists the records of the sandboxes the node runs that the
// store records as running on it with the same execution: a guest the node
// runs for an execution recorded elsewhere, such as the source's copy during
// a move, or not recorded at all, is left out, as is one the node reports
// ended. A node or store read that fails fails the list, so a worker outage
// never reads as an empty node.
func (o *Orchestrator) nodeExecutions(ctx context.Context, clusterID uuid.UUID, nodeID string) ([]sandbox.Sandbox, error) {
	node := o.GetNode(clusterID, nodeID)
	if node == nil {
		return nil, ErrNodeNotFound
	}
	observed, err := node.GetOrphanCandidates(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the node's sandboxes: %w", err)
	}
	records := make([]sandbox.Sandbox, 0, len(observed))
	for _, onNode := range observed {
		if onNode.Ended {
			continue
		}
		sbx, err := o.sandboxStore.Get(ctx, onNode.TeamID, onNode.SandboxID)
		if errors.Is(err, sandbox.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read sandbox %q: %w", onNode.SandboxID, err)
		}
		if sbx.ClusterID != clusterID || sbx.State != sandbox.StateRunning || sbx.NodeID != node.ID || sbx.ExecutionID != onNode.ExecutionID {
			continue
		}
		records = append(records, sbx)
	}

	return records, nil
}
