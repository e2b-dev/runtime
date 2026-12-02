package nodes

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

type Cluster interface {
	Nodes() []clusters.Node
}

type Pool[C Cluster] interface {
	Clusters() []C
	Get(id uuid.UUID) (C, bool)
}

type Server[C Cluster] struct {
	nodepb.UnimplementedNodeServiceServer

	pool Pool[C]
}

var (
	_ Pool[*clusters.Cluster]  = (*clusters.Pool)(nil)
	_ nodepb.NodeServiceServer = (*Server[*clusters.Cluster])(nil)
)

func NewServer[C Cluster](pool Pool[C]) *Server[C] {
	return &Server[C]{pool: pool}
}

func (s *Server[C]) ListNodes(_ context.Context, req *nodepb.ListNodesRequest) (*nodepb.ListNodesResponse, error) {
	listed := s.pool.Clusters()
	if req.HasClusterId() {
		id, err := parseClusterID(req.GetClusterId())
		if err != nil {
			return nil, err
		}
		listed = nil
		if cluster, ok := s.pool.Get(id); ok {
			listed = []C{cluster}
		}
	}

	var nodes []*nodepb.Node
	for _, cluster := range listed {
		for _, node := range cluster.Nodes() {
			nodes = append(nodes, toProto(node))
		}
	}

	return nodepb.ListNodesResponse_builder{Nodes: nodes}.Build(), nil
}

func (s *Server[C]) GetNode(_ context.Context, req *nodepb.GetNodeRequest) (*nodepb.GetNodeResponse, error) {
	node, err := s.find(req.GetClusterId(), req.GetNodeId())
	if err != nil {
		return nil, err
	}

	return nodepb.GetNodeResponse_builder{Node: toProto(node)}.Build(), nil
}

func (s *Server[C]) SetNodeStatus(ctx context.Context, req *nodepb.SetNodeStatusRequest) (*nodepb.SetNodeStatusResponse, error) {
	node, err := s.find(req.GetClusterId(), req.GetNodeId())
	if err != nil {
		return nil, err
	}

	_, err = node.InfoClient.ServiceStatusOverride(ctx, &infogrpc.ServiceStatusChangeRequest{
		ServiceStatus: req.GetStatus(),
		Owner:         req.GetOwner(),
		Force:         req.GetForce(),
	})
	if err != nil {
		return nil, err
	}

	return nodepb.SetNodeStatusResponse_builder{}.Build(), nil
}

func (s *Server[C]) find(clusterID, nodeID string) (clusters.Node, error) {
	id, err := parseClusterID(clusterID)
	if err != nil {
		return clusters.Node{}, err
	}
	if nodeID == "" {
		return clusters.Node{}, status.Error(codes.InvalidArgument, "node_id: must not be empty")
	}

	cluster, ok := s.pool.Get(id)
	if !ok {
		return clusters.Node{}, status.Error(codes.NotFound, "cluster not found")
	}
	var matched []clusters.Node
	for _, node := range cluster.Nodes() {
		if node.IsOrchestrator && node.ServiceInfo.GetNodeId() == nodeID {
			matched = append(matched, node)
		}
	}

	switch len(matched) {
	case 0:
		return clusters.Node{}, status.Error(codes.NotFound, "node not found")
	case 1:
		return matched[0], nil
	default:
		return clusters.Node{}, status.Error(codes.FailedPrecondition, "node ID matches more than one node")
	}
}

func parseClusterID(clusterID string) (uuid.UUID, error) {
	id, err := uuid.Parse(clusterID)
	if err != nil {
		return uuid.Nil, status.Error(codes.InvalidArgument, "cluster_id: must be a valid UUID")
	}

	return id, nil
}

func toProto(node clusters.Node) *nodepb.Node {
	var statusChangedAt *timestamppb.Timestamp
	if !node.StatusChangedAt.IsZero() {
		statusChangedAt = timestamppb.New(node.StatusChangedAt)
	}

	return nodepb.Node_builder{
		ClusterId:       node.ClusterID.String(),
		WorkloadId:      node.WorkloadID,
		NodeId:          node.ServiceInfo.GetNodeId(),
		DiscoveryNodeId: node.NodeID,
		Status:          node.Status,
		StatusChangedAt: statusChangedAt,
		ServiceInfo:     node.ServiceInfo,
	}.Build()
}
