package orchestrator

import (
	"cmp"
	"context"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

// AdminNodesFromService lists the cluster's orchestrator nodes as the node
// service reports them.
func (o *Orchestrator) AdminNodesFromService(ctx context.Context, client nodepb.NodeServiceClient, clusterID uuid.UUID) ([]*api.Node, error) {
	response, err := client.ListNodes(ctx, nodepb.ListNodesRequest_builder{ClusterId: new(clusterID.String())}.Build())
	if err != nil {
		return nil, nodeServiceError(err)
	}

	var result []*api.Node
	for _, node := range response.GetNodes() {
		if !slices.Contains(node.GetServiceInfo().GetServiceRoles(), orchestratorinfo.ServiceInfoRole_Orchestrator) {
			continue
		}

		result = append(result, nodemanager.APINode(node.GetNodeId(), clusterID, serviceNodeView(ctx, node), o.createCounts(clusterID, node.GetNodeId())))
	}

	slices.SortFunc(result, func(i, j *api.Node) int {
		return cmp.Compare(i.Id, j.Id)
	})

	return result, nil
}

func (o *Orchestrator) AdminNodeDetailFromService(ctx context.Context, client nodepb.NodeServiceClient, clusterID uuid.UUID, nodeID string) (*api.NodeDetail, error) {
	response, err := client.GetNode(ctx, nodepb.GetNodeRequest_builder{ClusterId: clusterID.String(), NodeId: nodeID}.Build())
	if err != nil {
		return nil, nodeServiceError(err)
	}

	node := response.GetNode()

	return nodemanager.APINodeDetail(node.GetNodeId(), clusterID, serviceNodeView(ctx, node), o.createCounts(clusterID, node.GetNodeId())), nil
}

func (o *Orchestrator) SetNodeStatusFromService(ctx context.Context, client nodepb.NodeServiceClient, clusterID uuid.UUID, nodeID string, change nodemanager.StatusChange) error {
	nodeStatus, err := nodemanager.OverrideStatus(ctx, nodeID, change.Status)
	if err != nil {
		return err
	}

	_, err = client.SetNodeStatus(ctx, nodepb.SetNodeStatusRequest_builder{
		ClusterId: clusterID.String(),
		NodeId:    nodeID,
		Status:    &nodeStatus,
		Owner:     change.Owner,
		Force:     change.Force,
	}.Build())
	if err != nil {
		return nodeServiceError(err)
	}

	if n := o.GetNode(clusterID, nodeID); n != nil {
		n.ShowStatusChange(ctx, change)
	}

	return nil
}

func serviceNodeView(ctx context.Context, node *nodepb.Node) nodemanager.View {
	return nodemanager.ViewFromServiceInfo(ctx, node.GetNodeId(), node.GetServiceInfo(), node.GetStatus(), node.GetStatusChangedAt())
}

// createCounts are kept by each API replica, so they come from this
// replica's node with the same ID, or are zero.
func (o *Orchestrator) createCounts(clusterID uuid.UUID, nodeID string) nodemanager.CreateCounts {
	n := o.GetNode(clusterID, nodeID)
	if n == nil {
		return nodemanager.CreateCounts{}
	}

	return n.CreateCounts()
}

func nodeServiceError(err error) error {
	if status.Code(err) == codes.NotFound {
		return ErrNodeNotFound
	}

	return err
}
