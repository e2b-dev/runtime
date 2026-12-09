package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/config"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls/servicetest"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/planes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	testNamespace           = "e2b-orchestrator"
	labelOrchestrator       = "e2b.dev/orchestrator"
	labelTemplateManager    = "e2b.dev/template-manager"
	nomadOrchestratorNodeID = "11111111-2222-3333-4444-555555555555"
)

func nomadServer(t *testing.T, poolNodes ...map[string]any) string {
	t.Helper()

	if poolNodes == nil {
		poolNodes = []map[string]any{}
	}

	responses := map[string]any{
		"/v1/service/orchestrator": []map[string]any{{
			"ID":          "_nomad-task-1",
			"ServiceName": "orchestrator",
			"NodeID":      nomadOrchestratorNodeID,
			"Address":     "10.1.0.1",
			"Port":        5008,
		}},
		"/v1/nodes": poolNodes,
		"/v1/allocations": []map[string]any{{
			"ID":       "alloc-1",
			"NodeName": "nomad-builder-1",
			"JobID":    "template-manager",
			"AllocatedResources": map[string]any{
				"Shared": map[string]any{"Networks": []map[string]any{{"IP": "10.1.0.2"}}},
			},
		}},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := responses[r.URL.Path]
		if !ok {
			body = []any{}
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}

func pod(name, hostIP string, labels ...string) runtime.Object {
	podLabels := map[string]string{}
	for _, label := range labels {
		podLabels[label] = "true"
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Labels: podLabels},
		Spec:       corev1.PodSpec{NodeName: "machine-" + name},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, HostIP: hostIP, PodIP: "10.99.0.1"},
	}
}

func kubeClient(objects ...runtime.Object) planes.KubeClientFactory {
	client := fake.NewClientset(objects...)

	return func(context.Context, string) (kubernetes.Interface, error) { return client, nil }
}

func discoveryConfig(provider, nomadAddress string) config.Config {
	return config.Config{
		ServiceDiscoveryProvider:                provider,
		NomadAddress:                            nomadAddress,
		NomadOrchestratorServiceNames:           []string{"orchestrator"},
		NomadOrchestratorLegacyDiscoveryEnabled: true,
		K8sNamespace:                            testNamespace,
		K8sOrchestratorPodLabelSelector:         labelOrchestrator + "=true",
		K8sTemplateManagerPodLabelSelector:      labelTemplateManager + "=true",
	}
}

func listLocal(t *testing.T, cfg config.Config, newKube planes.KubeClientFactory) []servicediscovery.Instance {
	t.Helper()

	discovery, err := newLocalDiscovery(t.Context(), cfg, newKube)
	require.NoError(t, err)

	instances, err := discovery.ListInstances(t.Context())
	require.NoError(t, err)

	return instances
}

var (
	nomadOrchestrator = servicediscovery.Instance{
		WorkloadID: nomadOrchestratorNodeID[:consts.NodeIDLength],
		NodeID:     nomadOrchestratorNodeID,
		IPAddress:  "10.1.0.1",
		Port:       5008,
		Backend:    servicediscovery.BackendNomad,
	}
	nomadBuilder = servicediscovery.Instance{
		WorkloadID: "alloc-1",
		NodeID:     "nomad-builder-1",
		IPAddress:  "10.1.0.2",
		Port:       5008,
		Backend:    servicediscovery.BackendNomad,
	}
)

func kubeInstance(name, hostIP string) servicediscovery.Instance {
	return servicediscovery.Instance{
		WorkloadID: name,
		NodeID:     "machine-" + name,
		IPAddress:  hostIP,
		Port:       consts.OrchestratorAPIPort,
		Backend:    servicediscovery.BackendKubernetes,
	}
}

func TestLocalDiscoveryNomadListsOrchestratorsAndTemplateBuilders(t *testing.T) {
	t.Parallel()

	instances := listLocal(t, discoveryConfig(planes.ProviderNomad, nomadServer(t)), kubeClient(pod("orchestrator-a", "10.2.0.1", labelOrchestrator)))

	assert.Equal(t, []servicediscovery.Instance{nomadOrchestrator, nomadBuilder}, instances)
}

func TestLocalDiscoveryNomadListsAProcessOnBothPlanesOnce(t *testing.T) {
	t.Parallel()

	builderNode := map[string]any{"ID": "99999999-8888-7777-6666-555555555555", "Address": "10.1.0.2", "Status": "ready", "NodePool": "default"}
	otherNode := map[string]any{"ID": "77777777-8888-7777-6666-555555555555", "Address": "10.1.0.3", "Status": "ready", "NodePool": "default"}

	instances := listLocal(t, discoveryConfig(planes.ProviderNomad, nomadServer(t, builderNode, otherNode)), kubeClient())

	assert.Equal(t, []servicediscovery.Instance{
		nomadOrchestrator,
		{
			WorkloadID: "99999999",
			NodeID:     "99999999-8888-7777-6666-555555555555",
			IPAddress:  "10.1.0.2",
			Port:       consts.OrchestratorAPIPort,
			Backend:    servicediscovery.BackendNomad,
		},
		{
			WorkloadID: "77777777",
			NodeID:     "77777777-8888-7777-6666-555555555555",
			IPAddress:  "10.1.0.3",
			Port:       consts.OrchestratorAPIPort,
			Backend:    servicediscovery.BackendNomad,
		},
	}, instances)
}

func TestLocalDiscoveryNomadKubernetesListsEveryInstanceOnceNomadFirst(t *testing.T) {
	t.Parallel()

	instances := listLocal(t, discoveryConfig(planes.ProviderNomadKubernetes, nomadServer(t)), kubeClient(
		pod("orchestrator-a", "10.2.0.1", labelOrchestrator),
		pod("template-manager-a", "10.2.0.2", labelTemplateManager),
		pod("both", "10.2.0.3", labelOrchestrator, labelTemplateManager),
		pod("orchestrator-on-a-nomad-address", "10.1.0.1", labelOrchestrator),
	))

	require.NotEmpty(t, instances)
	assert.Equal(t, nomadOrchestrator, instances[0])
	assert.ElementsMatch(t, []servicediscovery.Instance{
		nomadOrchestrator,
		nomadBuilder,
		kubeInstance("orchestrator-a", "10.2.0.1"),
		kubeInstance("template-manager-a", "10.2.0.2"),
		kubeInstance("both", "10.2.0.3"),
	}, instances)
}

func TestLocalDiscoveryK8sNamespaceAloneListsPods(t *testing.T) {
	t.Parallel()

	cfg := discoveryConfig("", "")
	instances := listLocal(t, cfg, kubeClient(
		pod("orchestrator-a", "10.2.0.1", labelOrchestrator),
		pod("template-manager-a", "10.2.0.2", labelTemplateManager),
		pod("both", "10.2.0.3", labelOrchestrator, labelTemplateManager),
		pod("unrelated", "10.2.0.4", "app"),
	))

	assert.ElementsMatch(t, []servicediscovery.Instance{
		kubeInstance("orchestrator-a", "10.2.0.1"),
		kubeInstance("template-manager-a", "10.2.0.2"),
		kubeInstance("both", "10.2.0.3"),
	}, instances)
}

func TestNewNodeDiscoveryNomadTurnsOnTheLocalCluster(t *testing.T) {
	t.Parallel()

	proc, _ := servicetest.NewProcess(t, nil)
	cfg := config.Config{ServiceDiscoveryProvider: planes.ProviderNomad, NomadAddress: "http://127.0.0.1:1"}
	nodes, err := newNodeDiscovery(t.Context(), cfg, telemetry.NewNoopClient(), nil, proc)
	require.NoError(t, err)
	require.NotNil(t, nodes)
	t.Cleanup(func() { nodes.close(context.WithoutCancel(t.Context())) })

	require.NoError(t, nodes.start(t.Context()))
	_, ok := nodes.pool.Get(consts.LocalClusterID)
	require.True(t, ok)
}
