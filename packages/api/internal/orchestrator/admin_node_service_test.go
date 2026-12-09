package orchestrator

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node/clienttests"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

func TestAdminNodeSameFromLocalNodeAndNodeService(t *testing.T) {
	t.Parallel()

	baseSize := uint64(512)
	for _, reported := range []struct {
		status    orchestratorinfo.ServiceInfoStatus
		owner     string
		changedAt *timestamppb.Timestamp
	}{
		{status: orchestratorinfo.ServiceInfoStatus_Healthy, changedAt: timestamppb.New(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))},
		{status: orchestratorinfo.ServiceInfoStatus_Standby, owner: "x", changedAt: timestamppb.New(time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC))},
		{status: orchestratorinfo.ServiceInfoStatus_Draining},
		{status: orchestratorinfo.ServiceInfoStatus_Unhealthy},
		{status: orchestratorinfo.ServiceInfoStatus_ShuttingDown},
		{status: orchestratorinfo.ServiceInfoStatus_NotReady},
		{status: orchestratorinfo.ServiceInfoStatus(42)},
	} {
		t.Run(reported.status.String(), func(t *testing.T) {
			t.Parallel()

			info := &orchestratorinfo.ServiceInfoResponse{
				NodeId:                     "node-1",
				ServiceId:                  "instance-1",
				ServiceCommit:              "abc123",
				ServiceVersion:             "1.2.3",
				ServiceStatus:              reported.status,
				ServiceStatusChangedAt:     reported.changedAt,
				StatusOwner:                reported.owner,
				ServiceRoles:               []orchestratorinfo.ServiceInfoRole{orchestratorinfo.ServiceInfoRole_Orchestrator},
				Capabilities:               []string{"park-owner"},
				MachineInfo:                &orchestratorinfo.MachineInfo{CpuArchitecture: "amd64", CpuFamily: "25", CpuModel: "1", CpuModelName: "EPYC", CpuFlags: []string{"avx2"}},
				MetricCpuPercent:           37,
				MetricCpuCount:             8,
				MetricCpuAllocated:         2,
				MetricMemoryUsedBytes:      1 << 30,
				MetricMemoryTotalBytes:     8 << 30,
				MetricMemoryAllocatedBytes: 2 << 30,
				MetricSandboxesRunning:     3,
				MaxSandboxes:               10,
				OutstandingWork:            4,
				MetricHugepagesTotal:       100,
				MetricHugepagesUsed:        10,
				MetricHugepagesReserved:    5,
				MetricHugepageSizeBytes:    2 << 20,
				MetricHugepagesCapacity:    200,
				MetricHugepagesBase:        &baseSize,
				MetricDisks:                []*orchestratorinfo.DiskMetrics{{MountPoint: "/", Device: "sda", FilesystemType: "ext4", UsedBytes: 1, TotalBytes: 2}},
			}

			n := nodemanager.NewTestNode("node-1", api.NodeStatusReady, 0, 1)
			client, _ := n.GetClient(t.Context())
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			n.ApplyReport(t.Context(), info)
			n.PlacementMetrics.Success("sbx-1")
			n.PlacementMetrics.Fail("sbx-2")
			o := NewTestOrchestrator(n)

			serviceNode := nodepb.Node_builder{
				ClusterId:       n.ClusterID.String(),
				NodeId:          "node-1",
				DiscoveryNodeId: "discovered-1",
				Status:          reported.status,
				StatusChangedAt: reported.changedAt,
				ServiceInfo:     info,
			}.Build()
			service := clienttests.NewMockNodeServiceClient(t)
			service.EXPECT().ListNodes(mock.Anything, mock.Anything).Return(nodepb.ListNodesResponse_builder{Nodes: []*nodepb.Node{serviceNode}}.Build(), nil).Once()
			service.EXPECT().GetNode(mock.Anything, mock.Anything).Return(nodepb.GetNodeResponse_builder{Node: serviceNode}.Build(), nil).Once()

			local, err := o.AdminNodes(n.ClusterID)
			require.NoError(t, err)
			remote, err := o.AdminNodesFromService(t.Context(), service, n.ClusterID)
			require.NoError(t, err)
			require.Equal(t, local, remote)

			localDetail, err := o.AdminNodeDetail(n.ClusterID, n.ID)
			require.NoError(t, err)
			remoteDetail, err := o.AdminNodeDetailFromService(t.Context(), service, n.ClusterID, n.ID)
			require.NoError(t, err)
			require.Equal(t, localDetail, remoteDetail)

			wantStatus, known := nodemanager.OrchestratorToApiNodeStateMapper[reported.status]
			if !known {
				wantStatus = api.NodeStatusUnhealthy
			}
			require.Equal(t, wantStatus, local[0].Status)
			require.Equal(t, uint64(1), local[0].CreateSuccesses)
			require.Equal(t, uint64(1), local[0].CreateFails)
		})
	}
}
