// Package planes builds the two discovery planes, orchestrator nodes and
// template builders, for a service discovery provider.
package planes

import (
	"context"
	"fmt"

	nomadapi "github.com/hashicorp/nomad/api"
	"k8s.io/client-go/kubernetes"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/discovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/kube"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/nomad"
)

const (
	// ProviderNomad queries Nomad's HTTP API.
	ProviderNomad = "nomad"
	// ProviderKubernetes lists pods via the Kubernetes API.
	ProviderKubernetes = "kubernetes"
	// ProviderNomadKubernetes queries both and returns the deduplicated union,
	// Nomad first.
	ProviderNomadKubernetes = "nomad+kubernetes"
	// ProviderLocal returns a single statically configured address.
	ProviderLocal = "local"
)

// Config is what the providers read. Each provider reads only its own fields.
type Config struct {
	NomadAddress                            string
	NomadToken                              string
	NomadOrchestratorServiceNames           []string
	NomadOrchestratorLegacyDiscoveryEnabled bool

	// An empty K8sAPIEndpoint uses the pod's own ServiceAccount.
	K8sAPIEndpoint                     string
	K8sNamespace                       string
	K8sOrchestratorPodLabelSelector    string
	K8sTemplateManagerPodLabelSelector string

	LocalOrchestratorAddress string
}

// KubeClientFactory builds the client the Kubernetes backends list pods with.
type KubeClientFactory func(ctx context.Context, endpoint string) (kubernetes.Interface, error)

// Planes is the node plane (orchestrators) and the template-builder plane.
type Planes struct {
	Nodes            servicediscovery.Discoverer
	TemplateBuilders servicediscovery.Discoverer
}

// Provider resolves which provider to build. A configured provider always
// wins, including nomad. Only an unset provider defaults: to local in a local
// environment, where no Nomad agent runs, and to nomad elsewhere.
func Provider(configured string, localEnv bool) string {
	if configured != "" {
		return configured
	}

	if localEnv {
		return ProviderLocal
	}

	return ProviderNomad
}

// New builds both planes for provider:
//
//	nomad            - both go through the Nomad agent
//	kubernetes       - both list pods via the Kubernetes API
//	nomad+kubernetes - both are the deduplicated union of the two above
//	local            - both point at one statically configured address
//
// Any other provider is nomad.
func New(ctx context.Context, config Config, newKube KubeClientFactory, provider string) (Planes, error) {
	switch provider {
	case ProviderKubernetes:
		return newKubernetes(ctx, config, newKube)
	case ProviderNomadKubernetes:
		return newComposed(ctx, config, newKube)
	case ProviderLocal:
		return newLocal(config)
	default:
		return newNomad(config)
	}
}

// newComposed unions the Nomad and Kubernetes backends on both planes. Nomad
// is the primary, so its entries win a dedup conflict and its own union over
// the legacy node listing stays nested intact inside this one.
func newComposed(ctx context.Context, config Config, newKube KubeClientFactory) (Planes, error) {
	nomadPlanes, err := newNomad(config)
	if err != nil {
		return Planes{}, err
	}

	kubePlanes, err := newKubernetes(ctx, config, newKube)
	if err != nil {
		return Planes{}, err
	}

	return Planes{
		Nodes:            servicediscovery.NewMerged(nomadPlanes.Nodes, kubePlanes.Nodes),
		TemplateBuilders: servicediscovery.NewMerged(nomadPlanes.TemplateBuilders, kubePlanes.TemplateBuilders),
	}, nil
}

func newKubernetes(ctx context.Context, config Config, newKube KubeClientFactory) (Planes, error) {
	client, err := newKube(ctx, config.K8sAPIEndpoint)
	if err != nil {
		return Planes{}, fmt.Errorf("kubernetes client: %w", err)
	}

	return Planes{
		Nodes:            kube.NewPods(client, config.K8sNamespace, config.K8sOrchestratorPodLabelSelector),
		TemplateBuilders: kube.NewPods(client, config.K8sNamespace, config.K8sTemplateManagerPodLabelSelector),
	}, nil
}

func newLocal(config Config) (Planes, error) {
	nodes, err := servicediscovery.NewLocal(config.LocalOrchestratorAddress)
	if err != nil {
		return Planes{}, fmt.Errorf("local orchestrator discovery: %w", err)
	}

	// The local orchestrator doubles as the template builder when it is started
	// with ORCHESTRATOR_SERVICES=orchestrator,template-manager. An instance that
	// does not report the TemplateBuilder role is never selected for builds.
	return Planes{Nodes: nodes, TemplateBuilders: nodes}, nil
}

func newNomad(config Config) (Planes, error) {
	client, err := nomadapi.NewClient(&nomadapi.Config{
		Address:  config.NomadAddress,
		SecretID: config.NomadToken,
	})
	if err != nil {
		return Planes{}, fmt.Errorf("nomad client: %w", err)
	}

	nodes := nomad.NewServices(client, config.NomadOrchestratorServiceNames)
	// Orchestrator jobs whose service registers an empty Address are visible
	// only through the node listing; service entries win on conflict. Legacy
	// jobs only ever ran on the "default" pool.
	if config.NomadOrchestratorLegacyDiscoveryEnabled {
		nodes = servicediscovery.NewMerged(nodes, nomad.NewNodePool(client, "default"))
	}

	return Planes{
		Nodes:            nodes,
		TemplateBuilders: nomad.NewAllocations(client, discovery.FilterTemplateBuilders),
	}, nil
}
