package handlers

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node/clienttests"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

var serviceNodeChangedAt = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func nodeServiceFlags(t *testing.T, clusterID uuid.UUID) *featureflags.Client {
	t.Helper()

	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.NodesSchedulingAPIFlag.Key()).VariationForAll(false).VariationForKey(featureflags.ClusterKind, clusterID.String(), true))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(t.Context())) })

	return flags
}

func serviceNode(clusterID uuid.UUID, nodeID string, roles ...orchestratorinfo.ServiceInfoRole) *nodepb.Node {
	return nodepb.Node_builder{
		ClusterId:       clusterID.String(),
		WorkloadId:      "workload-" + nodeID,
		NodeId:          nodeID,
		DiscoveryNodeId: "discovered-" + nodeID,
		Status:          orchestratorinfo.ServiceInfoStatus_Standby,
		StatusChangedAt: timestamppb.New(serviceNodeChangedAt),
		ServiceInfo: &orchestratorinfo.ServiceInfoResponse{
			NodeId:                 nodeID,
			ServiceId:              "instance-" + nodeID,
			ServiceCommit:          "abc123",
			ServiceVersion:         "1.2.3",
			ServiceStatus:          orchestratorinfo.ServiceInfoStatus_Healthy,
			StatusOwner:            "x",
			ServiceRoles:           roles,
			Capabilities:           []string{"park-owner"},
			MachineInfo:            &orchestratorinfo.MachineInfo{CpuArchitecture: "amd64", CpuFamily: "25", CpuModel: "1", CpuModelName: "EPYC"},
			MetricCpuCount:         8,
			MetricCpuAllocated:     2,
			MetricSandboxesRunning: 3,
			MaxSandboxes:           10,
			OutstandingWork:        4,
			MetricDisks:            []*orchestratorinfo.DiskMetrics{{MountPoint: "/", Device: "sda", FilesystemType: "ext4", UsedBytes: 1, TotalBytes: 2}},
		},
	}.Build()
}

func requireServiceNode(t *testing.T, node api.NodeDetail, clusterID uuid.UUID, nodeID string) {
	t.Helper()

	require.Equal(t, nodeID, node.Id)
	require.Equal(t, clusterID.String(), node.ClusterID)
	require.Equal(t, "instance-"+nodeID, node.ServiceInstanceID)
	require.Equal(t, "1.2.3", node.Version)
	require.Equal(t, "abc123", node.Commit)
	require.Equal(t, api.NodeStatusStandby, node.Status)
	require.Equal(t, "x", *node.StatusOwner)
	require.True(t, serviceNodeChangedAt.Equal(node.StatusChangedAt))
	require.Equal(t, []string{"park-owner"}, *node.Capabilities)
	require.Equal(t, api.MachineInfo{CpuArchitecture: "amd64", CpuFamily: "25", CpuModel: "1", CpuModelName: "EPYC"}, node.MachineInfo)
	require.Equal(t, uint32(3), node.SandboxCount)
	require.Equal(t, int64(10), node.MaxSandboxes)
	require.Equal(t, uint64(4), node.OutstandingWork)
	require.Equal(t, uint32(8), node.Metrics.CpuCount)
	require.Equal(t, uint32(2), node.Metrics.AllocatedCPU)
	require.Equal(t, []api.DiskMetrics{{MountPoint: "/", Device: "sda", FilesystemType: "ext4", UsedBytes: 1, TotalBytes: 2}}, node.Metrics.Disks)
}

func localNodeWithCreates(t *testing.T, id string) *nodemanager.TestNode {
	t.Helper()

	node := nodemanager.NewTestNode(id, api.NodeStatusReady, 0, 1)
	client, _ := node.GetClient(t.Context())
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	node.PlacementMetrics.Success("sbx-1")
	node.PlacementMetrics.Success("sbx-2")
	node.PlacementMetrics.Fail("sbx-3")
	require.True(t, node.PlacementMetrics.StartPlacingIf("sbx-4", nodemanager.SandboxResources{}, func() bool { return true }))

	return node
}

func TestAdminNodeRoutesWithoutFlagUseLocalNodes(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"flag off", "no scheduling-api"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			node := localNodeWithCreates(t, "node-1")
			info := &nodemanager.RecordingInfoClient{}
			node.SetInfoClient(info)
			store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(node)}
			if name == "flag off" {
				store.featureFlags = nodeServiceFlags(t, uuid.New())
				store.nodeService = clienttests.NewMockNodeServiceClient(t)
			} else {
				store.featureFlags = nodeServiceFlags(t, node.ClusterID)
			}
			clusterID := node.ClusterID

			response := callAdmin(t, store, http.MethodGet, "/nodes?clusterID="+clusterID.String(), "")
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			var nodes []api.Node
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &nodes))
			require.Len(t, nodes, 1)
			require.Equal(t, "node-1", nodes[0].Id)
			require.Equal(t, api.NodeStatusReady, nodes[0].Status)
			require.Equal(t, 1, nodes[0].SandboxStartingCount)

			response = callAdmin(t, store, http.MethodGet, "/nodes/node-1?clusterID="+clusterID.String(), "")
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			var detail api.NodeDetail
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &detail))
			require.Equal(t, "node-1", detail.Id)
			require.Equal(t, uint64(2), detail.CreateSuccesses)

			response = callAdmin(t, store, http.MethodGet, "/nodes/missing?clusterID="+clusterID.String(), "")
			require.Equal(t, http.StatusNotFound, response.Code, response.Body.String())

			response = callAdmin(t, store, http.MethodPost, "/nodes/node-1", mustJSON(t, api.NodeStatusChange{ClusterID: &clusterID, Status: api.NodeStatusDraining}))
			require.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
			require.Len(t, info.Requests, 1)
			require.Equal(t, orchestratorinfo.ServiceInfoStatus_Draining, info.Requests[0].GetServiceStatus())
		})
	}
}

func TestGetNodesFromNodeService(t *testing.T) {
	t.Parallel()

	local := localNodeWithCreates(t, "node-a")
	clusterID := local.ClusterID
	service := clienttests.NewMockNodeServiceClient(t)
	service.EXPECT().ListNodes(mock.Anything, mock.MatchedBy(func(req *nodepb.ListNodesRequest) bool {
		return req.HasClusterId() && req.GetClusterId() == clusterID.String()
	})).Return(nodepb.ListNodesResponse_builder{Nodes: []*nodepb.Node{
		serviceNode(clusterID, "node-b", orchestratorinfo.ServiceInfoRole_Orchestrator),
		serviceNode(clusterID, "builder", orchestratorinfo.ServiceInfoRole_TemplateBuilder),
		serviceNode(clusterID, "node-a", orchestratorinfo.ServiceInfoRole_TemplateBuilder, orchestratorinfo.ServiceInfoRole_Orchestrator),
	}}.Build(), nil).Once()
	store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(local), featureFlags: nodeServiceFlags(t, clusterID), nodeService: service}

	response := callAdmin(t, store, http.MethodGet, "/nodes?clusterID="+clusterID.String(), "")
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var nodes []api.Node
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &nodes))
	require.Len(t, nodes, 2)

	require.Equal(t, "node-a", nodes[0].Id)
	require.Equal(t, uint64(2), nodes[0].CreateSuccesses)
	require.Equal(t, uint64(1), nodes[0].CreateFails)
	require.Equal(t, 1, nodes[0].SandboxStartingCount)
	require.Equal(t, "node-b", nodes[1].Id)
	require.Zero(t, nodes[1].CreateSuccesses)
	require.Zero(t, nodes[1].CreateFails)
	require.Zero(t, nodes[1].SandboxStartingCount)

	for _, node := range nodes {
		var detail api.NodeDetail
		data, err := json.Marshal(node)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(data, &detail))
		requireServiceNode(t, detail, clusterID, node.Id)
	}
}

func TestGetNodesFromNodeServiceErrors(t *testing.T) {
	t.Parallel()

	for code, want := range map[codes.Code]int{
		codes.NotFound:           http.StatusNotFound,
		codes.FailedPrecondition: http.StatusConflict,
		codes.InvalidArgument:    http.StatusBadRequest,
		codes.Unavailable:        http.StatusInternalServerError,
	} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()

			clusterID := uuid.New()
			service := clienttests.NewMockNodeServiceClient(t)
			service.EXPECT().ListNodes(mock.Anything, mock.Anything).Return(nil, status.Error(code, "refused")).Once()
			store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(), featureFlags: nodeServiceFlags(t, clusterID), nodeService: service}

			response := callAdmin(t, store, http.MethodGet, "/nodes?clusterID="+clusterID.String(), "")
			require.Equal(t, want, response.Code, response.Body.String())
		})
	}
}

func TestGetNodesNodeIDFromNodeService(t *testing.T) {
	t.Parallel()

	local := localNodeWithCreates(t, "node-a")
	clusterID := local.ClusterID
	service := clienttests.NewMockNodeServiceClient(t)
	for _, id := range []string{"node-a", "node-b"} {
		service.EXPECT().GetNode(mock.Anything, mock.MatchedBy(func(req *nodepb.GetNodeRequest) bool {
			return req.GetClusterId() == clusterID.String() && req.GetNodeId() == id
		})).Return(nodepb.GetNodeResponse_builder{Node: serviceNode(clusterID, id, orchestratorinfo.ServiceInfoRole_Orchestrator)}.Build(), nil).Once()
	}
	store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(local), featureFlags: nodeServiceFlags(t, clusterID), nodeService: service}

	response := callAdmin(t, store, http.MethodGet, "/nodes/node-a?clusterID="+clusterID.String(), "")
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var detail api.NodeDetail
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &detail))
	requireServiceNode(t, detail, clusterID, "node-a")
	require.Equal(t, uint64(2), detail.CreateSuccesses)
	require.Equal(t, uint64(1), detail.CreateFails)

	response = callAdmin(t, store, http.MethodGet, "/nodes/node-b?clusterID="+clusterID.String(), "")
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	detail = api.NodeDetail{}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &detail))
	requireServiceNode(t, detail, clusterID, "node-b")
	require.Zero(t, detail.CreateSuccesses)
	require.Zero(t, detail.CreateFails)
}

func TestGetNodesNodeIDFromNodeServiceErrors(t *testing.T) {
	t.Parallel()

	for code, want := range map[codes.Code]int{
		codes.NotFound:           http.StatusNotFound,
		codes.FailedPrecondition: http.StatusConflict,
		codes.InvalidArgument:    http.StatusBadRequest,
		codes.Internal:           http.StatusInternalServerError,
	} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()

			clusterID := uuid.New()
			service := clienttests.NewMockNodeServiceClient(t)
			service.EXPECT().GetNode(mock.Anything, mock.Anything).Return(nil, status.Error(code, "node ID matches more than one node")).Once()
			store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(), featureFlags: nodeServiceFlags(t, clusterID), nodeService: service}

			response := callAdmin(t, store, http.MethodGet, "/nodes/node-a?clusterID="+clusterID.String(), "")
			require.Equal(t, want, response.Code, response.Body.String())
			if want == http.StatusConflict {
				require.Contains(t, response.Body.String(), "node ID matches more than one node")
			}
		})
	}
}

func TestPostNodesNodeIDFromNodeService(t *testing.T) {
	t.Parallel()

	local := nodemanager.NewTestNode("node-a", api.NodeStatusReady, 0, 1)
	info := &nodemanager.RecordingInfoClient{}
	local.SetInfoClient(info)
	clusterID := local.ClusterID
	service := clienttests.NewMockNodeServiceClient(t)
	for _, id := range []string{"node-a", "node-b"} {
		service.EXPECT().SetNodeStatus(mock.Anything, mock.MatchedBy(func(req *nodepb.SetNodeStatusRequest) bool {
			return req.GetClusterId() == clusterID.String() && req.GetNodeId() == id &&
				req.HasStatus() && req.GetStatus() == orchestratorinfo.ServiceInfoStatus_Standby &&
				req.GetOwner() == "x" && req.GetForce()
		})).Return(nodepb.SetNodeStatusResponse_builder{}.Build(), nil).Once()
	}
	store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(local), featureFlags: nodeServiceFlags(t, clusterID), nodeService: service}
	owner, force := "x", true

	response := callAdmin(t, store, http.MethodPost, "/nodes/node-b", mustJSON(t, api.NodeStatusChange{
		ClusterID: &clusterID, Status: api.NodeStatusStandby, Owner: &owner, Force: &force,
	}))
	require.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
	require.Equal(t, api.NodeStatusReady, local.StatusInfo().Status)

	response = callAdmin(t, store, http.MethodPost, "/nodes/node-a", mustJSON(t, api.NodeStatusChange{
		ClusterID: &clusterID, Status: api.NodeStatusStandby, Owner: &owner, Force: &force,
	}))
	require.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
	require.Equal(t, api.NodeStatusStandby, local.StatusInfo().Status)
	require.Equal(t, "x", local.StatusInfo().Owner)
	require.Empty(t, info.Requests)
}

func TestPostNodesNodeIDFromNodeServiceRefusesNodeOnlyStatuses(t *testing.T) {
	t.Parallel()

	clusterID := uuid.New()
	store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(), featureFlags: nodeServiceFlags(t, clusterID), nodeService: clienttests.NewMockNodeServiceClient(t)}

	for _, nodeStatus := range []api.NodeStatus{api.NodeStatusShuttingDown, api.NodeStatusNotReady} {
		response := callAdmin(t, store, http.MethodPost, "/nodes/node-a", mustJSON(t, api.NodeStatusChange{ClusterID: &clusterID, Status: nodeStatus}))
		require.Equal(t, http.StatusConflict, response.Code, response.Body.String())
		require.Contains(t, response.Body.String(), string(nodeStatus)+" can only be entered")
	}
}

func TestPostNodesNodeIDFromNodeServiceErrors(t *testing.T) {
	t.Parallel()

	for code, want := range map[codes.Code]int{
		codes.NotFound:           http.StatusNotFound,
		codes.FailedPrecondition: http.StatusConflict,
		codes.InvalidArgument:    http.StatusBadRequest,
		codes.Unavailable:        http.StatusInternalServerError,
	} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()

			local := nodemanager.NewTestNode("node-a", api.NodeStatusStandby, 0, 1, nodemanager.WithStatusOwner("x"))
			before := local.StatusInfo()
			clusterID := local.ClusterID
			service := clienttests.NewMockNodeServiceClient(t)
			service.EXPECT().SetNodeStatus(mock.Anything, mock.Anything).Return(nil, status.Error(code, "standby owned by x")).Once()
			store := &APIStore{orchestrator: orchestrator.NewTestOrchestrator(local), featureFlags: nodeServiceFlags(t, clusterID), nodeService: service}

			response := callAdmin(t, store, http.MethodPost, "/nodes/node-a", mustJSON(t, api.NodeStatusChange{ClusterID: &clusterID, Status: api.NodeStatusReady}))
			require.Equal(t, want, response.Code, response.Body.String())
			require.Equal(t, before, local.StatusInfo())
			if want == http.StatusConflict || want == http.StatusBadRequest {
				require.Contains(t, response.Body.String(), "standby owned by x")
			}
		})
	}
}
