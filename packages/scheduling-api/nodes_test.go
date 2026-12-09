package main

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/clusters"
	"github.com/e2b-dev/infra/packages/scheduling-api/internal/config"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls/servicetest"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func TestNewNodeDiscoveryOff(t *testing.T) {
	t.Parallel()

	nodes, err := newNodeDiscovery(t.Context(), config.Config{}, nil, nil, nil)
	require.NoError(t, err)
	require.Nil(t, nodes)
}

func TestNewNodeDiscoveryInvalidConfiguration(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		cfg config.Config
		err string
	}{
		"orchestrator hop on without expected servers": {
			cfg: config.Config{K8sNamespace: "e2b-orchestrator", K8sOrchestratorPodLabelSelector: "app=orchestrator", Orchestrator: mtls.HopSettings{Mode: "on"}},
			err: "E2B_TLS_ORCHESTRATOR_EXPECT",
		},
		"cluster service hop off for a remote address": {
			cfg: config.Config{ClusterServiceGrpcAddress: "cluster-registry:5010", ClusterService: mtls.HopSettings{Mode: "off"}},
			err: "E2B_TLS_CLUSTER_SERVICE_CLIENT_MODE may be off only",
		},
		"cluster service hop with an invalid mode": {
			cfg: config.Config{ClusterServiceGrpcAddress: "127.0.0.1:5010", ClusterService: mtls.HopSettings{Mode: "permissive"}},
			err: "E2B_TLS_CLUSTER_SERVICE_CLIENT_MODE",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			proc, _ := servicetest.NewProcess(t, nil)
			nodes, err := newNodeDiscovery(t.Context(), tc.cfg, telemetry.NewNoopClient(), nil, proc)
			require.ErrorContains(t, err, tc.err)
			require.Nil(t, nodes)
		})
	}
}

func TestNewNodeDiscoveryClusterServiceOnLoopback(t *testing.T) {
	t.Parallel()

	proc, _ := servicetest.NewProcess(t, nil)
	cfg := config.Config{ClusterServiceGrpcAddress: "127.0.0.1:5010", ClusterService: mtls.HopSettings{Mode: "off"}}
	nodes, err := newNodeDiscovery(t.Context(), cfg, telemetry.NewNoopClient(), nil, proc)
	require.NoError(t, err)
	require.NotNil(t, nodes)
	require.NoError(t, nodes.start(t.Context()))
	require.Empty(t, nodes.pool.Clusters())
	nodes.close(t.Context())
}

func TestNodeSummariesLogChanges(t *testing.T) {
	t.Parallel()

	core, logs := observer.New(zapcore.InfoLevel)
	summaries := newNodeSummaries(logger.NewTracedLoggerFromCore(core))
	remoteID := uuid.New()
	node := func(status infogrpc.ServiceInfoStatus) clusters.Node {
		return clusters.Node{Info: instances.Info{Status: status, IsOrchestrator: true}}
	}

	summaries.observe(t.Context(), map[uuid.UUID][]clusters.Node{
		consts.LocalClusterID: {node(infogrpc.ServiceInfoStatus_Healthy)},
		remoteID:              {node(infogrpc.ServiceInfoStatus_Healthy), node(infogrpc.ServiceInfoStatus_Draining)},
	})
	require.Equal(t, 2, logs.FilterMessage("Cluster nodes changed").Len())

	remote := logs.FilterMessage("Cluster nodes changed").FilterField(zap.Bool("local", false)).All()
	require.Len(t, remote, 1)
	fields := remote[0].ContextMap()
	require.Equal(t, int64(2), fields["nodes"])
	require.Equal(t, int64(1), fields["not_healthy"])
	require.Equal(t, int64(2), fields["orchestrators"])
	require.Equal(t, map[string]int{"Healthy": 1, "Draining": 1}, fields["statuses"])

	summaries.observe(t.Context(), map[uuid.UUID][]clusters.Node{
		consts.LocalClusterID: {node(infogrpc.ServiceInfoStatus_Healthy)},
		remoteID:              {node(infogrpc.ServiceInfoStatus_Draining), node(infogrpc.ServiceInfoStatus_Healthy)},
	})
	require.Equal(t, 2, logs.Len())

	summaries.observe(t.Context(), map[uuid.UUID][]clusters.Node{
		consts.LocalClusterID: {node(infogrpc.ServiceInfoStatus_Unhealthy)},
	})
	require.Equal(t, 3, logs.FilterMessage("Cluster nodes changed").Len())
	require.Equal(t, 1, logs.FilterMessage("Cluster removed").Len())
}
