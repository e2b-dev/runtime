package orchestrator

import (
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
)

// NewTestOrchestrator holds only the given nodes, for handler tests that need
// no other part of the orchestrator.
func NewTestOrchestrator(nodes ...*nodemanager.Node) *Orchestrator {
	o := &Orchestrator{nodes: smap.New[*nodemanager.Node]()}
	for _, n := range nodes {
		o.nodes.Insert(o.scopedNodeID(n.ClusterID, n.ID), n)
	}

	return o
}

// NewTestOrchestratorWithStore holds only the given sandbox store and nodes,
// for handler tests that read, claim or update sandboxes.
func NewTestOrchestratorWithStore(store *sandbox.Store, nodes ...*nodemanager.Node) *Orchestrator {
	o := NewTestOrchestrator(nodes...)
	o.sandboxStore = store

	return o
}

// NewTestOrchestratorForLists is NewTestOrchestratorWithStore that can also
// list a team's sandboxes, reading the list flags from flags.
func NewTestOrchestratorForLists(store *sandbox.Store, flags *featureflags.Client) *Orchestrator {
	o := NewTestOrchestratorWithStore(store)
	o.featureFlagsClient = flags
	o.listReadsCounter = noop.Int64Counter{}
	o.listAgeHistogram = noop.Int64Histogram{}

	return o
}

// NewTestOrchestratorWithDB is NewTestOrchestratorWithStore that also writes
// snapshots, for handler tests that change a paused sandbox.
func NewTestOrchestratorWithDB(store *sandbox.Store, db *sqlcdb.Client, snapshots SnapshotCacheInvalidator) *Orchestrator {
	o := NewTestOrchestratorWithStore(store)
	o.sqlcDB = db
	o.snapshotCache = snapshots

	return o
}

// NewTestOrchestratorWithNode holds the given sandbox store and one ready
// local test node, for handler tests that start sandboxes through the
// orchestrator's create.
func NewTestOrchestratorWithNode(store *sandbox.Store, flags *featureflags.Client, tokens *sandbox.AccessTokenGenerator) *Orchestrator {
	o := &Orchestrator{
		sandboxStore:               store,
		nodes:                      smap.New[*nodemanager.Node](),
		placementAlgorithm:         placement.NewBestOfK(placement.DefaultBestOfKConfig()).(*placement.BestOfK),
		featureFlagsClient:         flags,
		accessTokenGenerator:       tokens,
		createdSandboxesCounter:    noop.Int64Counter{},
		noCeilingPlacementsCounter: noop.Int64Counter{},
		featureUnsupportedCounter:  noop.Int64Counter{},
	}
	node := nodemanager.NewTestNode("node-1", api.NodeStatusReady, 0, 8)
	node.ClusterID = consts.LocalClusterID
	o.registerNode(node)

	return o
}
