package nodemanager

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/machineinfo"
)

// View is what the admin routes show of a node's report.
type View struct {
	Metadata     NodeMetadata
	MachineInfo  machineinfo.MachineInfo
	Capabilities []string
	Metrics      Metrics
	Status       StatusInfo
}

// CreateCounts are the sandbox creates this API replica placed on a node.
type CreateCounts struct {
	Successes uint64
	Fails     uint64
	Starting  int
}

func (n *Node) View() View {
	return View{
		Metadata:     n.Metadata(),
		MachineInfo:  n.MachineInfo(),
		Capabilities: n.Capabilities(),
		Metrics:      n.Metrics(),
		Status:       n.StatusInfo(),
	}
}

func (n *Node) CreateCounts() CreateCounts {
	return CreateCounts{
		Successes: n.PlacementMetrics.SuccessCount(),
		Fails:     n.PlacementMetrics.FailsCount(),
		Starting:  int(n.PlacementMetrics.InProgressCount()),
	}
}

// ViewFromServiceInfo builds the view from a node's report as a sync stores
// it, with the status and change time given separately. The owner is the
// report's.
func ViewFromServiceInfo(ctx context.Context, nodeID string, info *orchestratorinfo.ServiceInfoResponse, status orchestratorinfo.ServiceInfoStatus, changedAt *timestamppb.Timestamp) View {
	return View{
		Metadata:     metadataFromServiceInfo(info),
		MachineInfo:  machineinfo.FromGRPCInfo(info.GetMachineInfo()),
		Capabilities: info.GetCapabilities(),
		Metrics:      metricsFromServiceInfo(info),
		Status:       statusFromReport(ctx, nodeID, status, changedAt, info.GetStatusOwner()),
	}
}

func APINode(id string, clusterID uuid.UUID, view View, counts CreateCounts) *api.Node {
	return &api.Node{
		Id:                id,
		ServiceInstanceID: view.Metadata.ServiceInstanceID,
		ClusterID:         clusterID.String(),
		MachineInfo: api.MachineInfo{
			CpuArchitecture: view.MachineInfo.CPUArchitecture,
			CpuFamily:       view.MachineInfo.CPUFamily,
			CpuModel:        view.MachineInfo.CPUModel,
			CpuModelName:    view.MachineInfo.CPUModelName,
		},
		Status:               view.Status.Status,
		StatusOwner:          optionalOwner(view.Status.Owner),
		StatusChangedAt:      view.Status.ChangedAt,
		Capabilities:         optionalCapabilities(view.Capabilities),
		CreateSuccesses:      counts.Successes,
		CreateFails:          counts.Fails,
		SandboxStartingCount: counts.Starting,
		SandboxCount:         view.Metrics.SandboxCount,
		MaxSandboxes:         view.Metrics.MaxSandboxes,
		OutstandingWork:      view.Metrics.OutstandingWork,
		Version:              view.Metadata.Version,
		Commit:               view.Metadata.Commit,
		Metrics:              apiMetrics(view.Metrics),
	}
}

func APINodeDetail(id string, clusterID uuid.UUID, view View, counts CreateCounts) *api.NodeDetail {
	node := APINode(id, clusterID, view, counts)

	return &api.NodeDetail{
		Id:                node.Id,
		ClusterID:         node.ClusterID,
		ServiceInstanceID: node.ServiceInstanceID,
		MachineInfo:       node.MachineInfo,
		Status:            node.Status,
		StatusOwner:       node.StatusOwner,
		StatusChangedAt:   node.StatusChangedAt,
		Capabilities:      node.Capabilities,
		CreateSuccesses:   node.CreateSuccesses,
		CreateFails:       node.CreateFails,
		SandboxCount:      node.SandboxCount,
		MaxSandboxes:      node.MaxSandboxes,
		OutstandingWork:   node.OutstandingWork,
		Version:           node.Version,
		Commit:            node.Commit,
		Metrics:           node.Metrics,
	}
}

// An empty owner or capability list is left out of the JSON.
func optionalOwner(owner string) *string {
	if owner == "" {
		return nil
	}

	return &owner
}

func optionalCapabilities(capabilities []string) *[]string {
	if len(capabilities) == 0 {
		return nil
	}

	return &capabilities
}
