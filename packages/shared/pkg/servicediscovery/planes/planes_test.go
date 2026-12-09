package planes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

const (
	testNamespace                  = "e2b"
	testOrchestratorLabelSelector  = "app.kubernetes.io/name=orchestrator"
	testTemplateManagerLabelSelect = "app.kubernetes.io/name=template-manager"
)

type nomadFleet struct {
	registrations []map[string]any
	poolNodes     []map[string]any
	allocations   []map[string]any
}

func nomadStub(t *testing.T, fleet nomadFleet) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := []any{}
		switch r.URL.Path {
		case "/v1/service/orchestrator":
			for _, reg := range fleet.registrations {
				body = append(body, reg)
			}
		case "/v1/nodes":
			for _, node := range fleet.poolNodes {
				body = append(body, node)
			}
		case "/v1/allocations":
			for _, alloc := range fleet.allocations {
				body = append(body, alloc)
			}
		}

		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}

func nomadBuilderAllocation(allocID, address string) map[string]any {
	return map[string]any{
		"ID":       allocID,
		"NodeName": "nomad-node-1",
		"JobID":    "template-manager",
		"AllocatedResources": map[string]any{
			"Shared": map[string]any{
				"Networks": []map[string]any{{"IP": address}},
			},
		},
	}
}

func nomadPoolNode(nodeID, address string) map[string]any {
	return map[string]any{
		"ID":       nodeID,
		"Address":  address,
		"Status":   "ready",
		"NodePool": "default",
	}
}

func nomadRegistration(nodeID, address string) map[string]any {
	return map[string]any{
		"ID":          "_nomad-task-" + nodeID,
		"ServiceName": "orchestrator",
		"NodeID":      nodeID,
		"Address":     address,
		"Port":        5008,
	}
}

func discoveredPod(name, role, hostIP string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			UID:       types.UID(name + "-uid"),
			Labels:    map[string]string{"app.kubernetes.io/name": role},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			HostIP: hostIP,
			PodIP:  hostIP,
		},
	}
}

func discoveryConfig(nomadAddress string) Config {
	return Config{
		NomadAddress:                            nomadAddress,
		NomadOrchestratorServiceNames:           []string{"orchestrator"},
		NomadOrchestratorLegacyDiscoveryEnabled: true,
		K8sNamespace:                            testNamespace,
		K8sOrchestratorPodLabelSelector:         testOrchestratorLabelSelector,
		K8sTemplateManagerPodLabelSelector:      testTemplateManagerLabelSelect,
	}
}

func fixedKubeClient(objects ...runtime.Object) KubeClientFactory {
	client := fake.NewSimpleClientset(objects...)

	return func(context.Context, string) (kubernetes.Interface, error) { return client, nil }
}

func recordingKubeClient(endpoint *string) KubeClientFactory {
	client := fake.NewSimpleClientset()

	return func(_ context.Context, e string) (kubernetes.Interface, error) {
		*endpoint = e

		return client, nil
	}
}

func failingKubeClient(listErr error) KubeClientFactory {
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, listErr
	})

	return func(context.Context, string) (kubernetes.Interface, error) { return client, nil }
}

func planeIPs(t *testing.T, plane servicediscovery.Discoverer) []string {
	t.Helper()

	instances, err := plane.ListInstances(t.Context())
	require.NoError(t, err)

	ips := make([]string, 0, len(instances))
	for _, i := range instances {
		ips = append(ips, i.IPAddress)
	}

	return ips
}

func TestProvider_OnlyAnUnsetProviderDefaults(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		configured string
		localEnv   bool
		want       string
	}{
		"unset in a local environment has no Nomad to reach": {
			configured: "", localEnv: true, want: ProviderLocal,
		},
		"unset anywhere else is Nomad": {
			configured: "", localEnv: false, want: ProviderNomad,
		},
		"nomad named explicitly survives a local environment": {
			configured: ProviderNomad, localEnv: true, want: ProviderNomad,
		},
		"kubernetes named explicitly survives too": {
			configured: ProviderKubernetes, localEnv: true, want: ProviderKubernetes,
		},
		"the composed mode survives too": {
			configured: ProviderNomadKubernetes, localEnv: true, want: ProviderNomadKubernetes,
		},
		"local stays local": {
			configured: ProviderLocal, localEnv: false, want: ProviderLocal,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, Provider(tt.configured, tt.localEnv))
		})
	}
}

func TestNew_AnUnsetProviderResolvesBothPlanesLocally(t *testing.T) {
	t.Parallel()

	sd, err := New(t.Context(), Config{LocalOrchestratorAddress: "127.0.0.1:5008"}, nil, Provider("", true))
	require.NoError(t, err)

	for name, plane := range map[string]servicediscovery.Discoverer{
		"nodes":            sd.Nodes,
		"templateBuilders": sd.TemplateBuilders,
	} {
		instances, err := plane.ListInstances(t.Context())
		require.NoErrorf(t, err, "the %s plane must resolve without a Nomad agent", name)
		require.Lenf(t, instances, 1, "the %s plane must report the local orchestrator", name)
		assert.Equal(t, "127.0.0.1:5008", instances[0].Address())
	}
}

func TestNew_ExplicitProviderSurvivesALocalEnvironment(t *testing.T) {
	t.Parallel()

	kubeErr := errors.New("no kubeconfig")

	_, err := New(
		t.Context(),
		Config{},
		func(context.Context, string) (kubernetes.Interface, error) { return nil, kubeErr },
		Provider(ProviderKubernetes, true),
	)
	require.ErrorIs(t, err, kubeErr)
}

func TestNew_UnknownProviderIsNomad(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
		allocations:   []map[string]any{nomadBuilderAllocation("alloc-1", "10.1.0.2")},
	})

	sd, err := New(t.Context(), discoveryConfig(nomad), fixedKubeClient(), "")
	require.NoError(t, err)

	assert.Equal(t, []string{"10.1.0.1"}, planeIPs(t, sd.Nodes))
	assert.Equal(t, []string{"10.1.0.2"}, planeIPs(t, sd.TemplateBuilders))
}

func TestNew_NomadProviderListsServicesAndBuilderAllocations(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
		allocations:   []map[string]any{nomadBuilderAllocation("alloc-1", "10.1.0.2")},
	})

	sd, err := New(t.Context(), discoveryConfig(nomad), fixedKubeClient(), ProviderNomad)
	require.NoError(t, err)

	nodes, err := sd.Nodes.ListInstances(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []servicediscovery.Instance{{
		WorkloadID: "11111111",
		NodeID:     "11111111-2222-3333-4444-555555555555",
		IPAddress:  "10.1.0.1",
		Port:       5008,
		Backend:    servicediscovery.BackendNomad,
	}}, nodes)

	builders, err := sd.TemplateBuilders.ListInstances(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []servicediscovery.Instance{{
		WorkloadID: "alloc-1",
		NodeID:     "nomad-node-1",
		IPAddress:  "10.1.0.2",
		Port:       5008,
		Backend:    servicediscovery.BackendNomad,
	}}, builders)
}

func TestNew_NomadLegacyDiscovery(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
		poolNodes: []map[string]any{
			nomadPoolNode("11111111-2222-3333-4444-555555555555", "10.1.0.8"),
			nomadPoolNode("99999999-8888-7777-6666-555555555555", "10.1.0.9"),
		},
	})

	for name, tt := range map[string]struct {
		enabled bool
		want    []string
	}{
		"enabled unions the pool nodes behind the services": {enabled: true, want: []string{"10.1.0.1", "10.1.0.9"}},
		"disabled lists the services only":                  {enabled: false, want: []string{"10.1.0.1"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			config := discoveryConfig(nomad)
			config.NomadOrchestratorLegacyDiscoveryEnabled = tt.enabled

			sd, err := New(t.Context(), config, fixedKubeClient(), ProviderNomad)
			require.NoError(t, err)
			assert.Equal(t, tt.want, planeIPs(t, sd.Nodes))
		})
	}
}

func TestNew_ComposedProviderUnionsBothPlatforms(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
		allocations:   []map[string]any{nomadBuilderAllocation("alloc-1", "10.1.0.2")},
	})
	newKube := fixedKubeClient(
		discoveredPod("orchestrator-abcde-fghij", "orchestrator", "10.2.0.1"),
		discoveredPod("template-manager-abcde-fghij", "template-manager", "10.2.0.2"),
	)

	composed, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomadKubernetes)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"10.1.0.1", "10.2.0.1"}, planeIPs(t, composed.Nodes))
	assert.ElementsMatch(t, []string{"10.1.0.2", "10.2.0.2"}, planeIPs(t, composed.TemplateBuilders))

	nomadOnly, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomad)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.1.0.1"}, planeIPs(t, nomadOnly.Nodes))
	assert.Equal(t, []string{"10.1.0.2"}, planeIPs(t, nomadOnly.TemplateBuilders))
}

func TestNew_ComposedProviderTagsEachSideWithItsBackend(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
	})
	newKube := fixedKubeClient(discoveredPod("orchestrator-abcde-fghij", "orchestrator", "10.2.0.1"))

	composed, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomadKubernetes)
	require.NoError(t, err)

	instances, err := composed.Nodes.ListInstances(t.Context())
	require.NoError(t, err)

	backends := map[string]string{}
	for _, i := range instances {
		backends[i.IPAddress] = i.Backend
	}
	assert.Equal(t, map[string]string{
		"10.1.0.1": servicediscovery.BackendNomad,
		"10.2.0.1": servicediscovery.BackendKubernetes,
	}, backends)
}

func TestNew_ComposedProviderWithEmptyKubernetesSideIsANoOp(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{
			nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1"),
			nomadRegistration("66666666-7777-8888-9999-000000000000", "10.1.0.2"),
		},
		allocations: []map[string]any{nomadBuilderAllocation("alloc-1", "10.1.0.3")},
	})
	newKube := fixedKubeClient()

	composed, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomadKubernetes)
	require.NoError(t, err)

	nomadOnly, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomad)
	require.NoError(t, err)

	assert.Equal(t, []string{"10.1.0.1", "10.1.0.2"}, planeIPs(t, composed.Nodes))
	assert.Equal(t, []string{"10.1.0.3"}, planeIPs(t, composed.TemplateBuilders))
	assert.Equal(t, planeIPs(t, nomadOnly.Nodes), planeIPs(t, composed.Nodes))
	assert.Equal(t, planeIPs(t, nomadOnly.TemplateBuilders), planeIPs(t, composed.TemplateBuilders))
}

func TestNew_ComposedProviderKeepsTheLegacyNomadUnion(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
		poolNodes:     []map[string]any{nomadPoolNode("99999999-8888-7777-6666-555555555555", "10.1.0.9")},
	})
	newKube := fixedKubeClient(discoveredPod("orchestrator-abcde-fghij", "orchestrator", "10.2.0.1"))

	composed, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomadKubernetes)
	require.NoError(t, err)

	assert.ElementsMatch(t, []string{"10.1.0.1", "10.1.0.9", "10.2.0.1"}, planeIPs(t, composed.Nodes))
}

func TestNew_ComposedProviderFailsTheListingWhenKubernetesFails(t *testing.T) {
	t.Parallel()

	listErr := errors.New("kubernetes api unreachable")
	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
	})

	composed, err := New(t.Context(), discoveryConfig(nomad), failingKubeClient(listErr), ProviderNomadKubernetes)
	require.NoError(t, err)

	_, err = composed.Nodes.ListInstances(t.Context())
	require.ErrorIs(t, err, listErr, "a Kubernetes failure must not degrade to the Nomad-only node list")

	_, err = composed.TemplateBuilders.ListInstances(t.Context())
	require.ErrorIs(t, err, listErr, "a Kubernetes failure must not degrade to the Nomad-only builder list")
}

func TestNew_ComposedProviderFailsWhenTheKubernetesClientFails(t *testing.T) {
	t.Parallel()

	clientErr := errors.New("no application default credentials")
	nomad := nomadStub(t, nomadFleet{})

	newKube := func(context.Context, string) (kubernetes.Interface, error) { return nil, clientErr }

	_, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomadKubernetes)
	require.ErrorIs(t, err, clientErr)
}

func TestNew_PassesTheConfiguredEndpointToTheClient(t *testing.T) {
	t.Parallel()

	var got string
	config := discoveryConfig(nomadStub(t, nomadFleet{}))
	config.K8sAPIEndpoint = "https://dns-endpoint.example"

	_, err := New(t.Context(), config, recordingKubeClient(&got), ProviderNomadKubernetes)
	require.NoError(t, err)

	assert.Equal(t, "https://dns-endpoint.example", got)
}

func TestNew_KubernetesProviderSeparatesThePlanesByLabel(t *testing.T) {
	t.Parallel()

	newKube := fixedKubeClient(
		discoveredPod("orchestrator-abcde-fghij", "orchestrator", "10.2.0.1"),
		discoveredPod("template-manager-abcde-fghij", "template-manager", "10.2.0.2"),
	)

	sd, err := New(t.Context(), discoveryConfig(nomadStub(t, nomadFleet{})), newKube, ProviderKubernetes)
	require.NoError(t, err)

	assert.Equal(t, []string{"10.2.0.1"}, planeIPs(t, sd.Nodes), "the node plane must select on the orchestrator label")
	assert.Equal(t, []string{"10.2.0.2"}, planeIPs(t, sd.TemplateBuilders), "the builder plane must select on the template-manager label")
}

func TestNew_LocalProviderPointsBothPlanesAtTheConfiguredAddress(t *testing.T) {
	t.Parallel()

	config := discoveryConfig(nomadStub(t, nomadFleet{}))
	config.LocalOrchestratorAddress = "127.0.0.1:6123"

	sd, err := New(t.Context(), config, fixedKubeClient(), ProviderLocal)
	require.NoError(t, err)

	assert.Equal(t, []string{"127.0.0.1"}, planeIPs(t, sd.Nodes))
	assert.Equal(t, []string{"127.0.0.1"}, planeIPs(t, sd.TemplateBuilders))
}

func TestNew_ComposedProviderNomadWinsAConflict(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
		allocations:   []map[string]any{nomadBuilderAllocation("builder-1", "10.1.0.2")},
	})
	newKube := fixedKubeClient(
		discoveredPod("11111111", "orchestrator", "10.2.0.1"),
		discoveredPod("builder-1", "template-manager", "10.2.0.2"),
	)

	composed, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomadKubernetes)
	require.NoError(t, err)

	assert.Equal(t, []string{"10.1.0.1"}, planeIPs(t, composed.Nodes))
	assert.Equal(t, []string{"10.1.0.2"}, planeIPs(t, composed.TemplateBuilders))
}

func TestNew_ComposedProviderPutsNomadFirst(t *testing.T) {
	t.Parallel()

	nomad := nomadStub(t, nomadFleet{
		registrations: []map[string]any{nomadRegistration("11111111-2222-3333-4444-555555555555", "10.1.0.1")},
		allocations:   []map[string]any{nomadBuilderAllocation("alloc-1", "10.1.0.2")},
	})
	newKube := fixedKubeClient(
		discoveredPod("orchestrator-abcde-fghij", "orchestrator", "10.2.0.1"),
		discoveredPod("template-manager-abcde-fghij", "template-manager", "10.2.0.2"),
	)

	composed, err := New(t.Context(), discoveryConfig(nomad), newKube, ProviderNomadKubernetes)
	require.NoError(t, err)

	assert.Equal(t, []string{"10.1.0.1", "10.2.0.1"}, planeIPs(t, composed.Nodes))
	assert.Equal(t, []string{"10.1.0.2", "10.2.0.2"}, planeIPs(t, composed.TemplateBuilders))
}
