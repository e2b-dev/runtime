package nodemanager

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

type oneRecordStorage struct {
	sandbox.Storage

	record sandbox.Sandbox
	reads  int
}

func (s *oneRecordStorage) Get(context.Context, uuid.UUID, string) (sandbox.Sandbox, error) {
	s.reads++

	return s.record, nil
}

func (s *oneRecordStorage) BeginUpdate(context.Context, uuid.UUID, string) (sandbox.Sandbox, sandboxtypes.UpdateToken, error) {
	return s.record, "", nil
}

func (s *oneRecordStorage) CommitUpdate(_ context.Context, _ uuid.UUID, _ string, _ sandboxtypes.UpdateToken, updated sandbox.Sandbox) (sandbox.Sandbox, error) {
	s.record = updated

	return updated, nil
}

func (s *oneRecordStorage) AbortUpdate(context.Context, uuid.UUID, string, sandboxtypes.UpdateToken) error {
	return nil
}

type diskSizeClient struct {
	orchestrator.SandboxServiceClient

	sizeMB int64
}

func (c diskSizeClient) DiskSize(context.Context, *orchestrator.SandboxDiskSizeRequest, ...grpc.CallOption) (*orchestrator.SandboxDiskSizeResponse, error) {
	return &orchestrator.SandboxDiskSizeResponse{DiskSizeMb: &c.sizeMB}, nil
}

// An unchanged report hides a resize whose API died before it asked the node, so
// the record behind it is read again from time to time, and only then.
func TestRepairDiskSizes_ReadsTheRecordAgainAfterAWhile(t *testing.T) {
	t.Parallel()

	n := NewTestNode("node-1", api.NodeStatusReady, 0, 4)
	n.SetSandboxClient(diskSizeClient{sizeMB: 1024})
	storage := &oneRecordStorage{record: sandbox.Sandbox{
		SandboxID: "sbx", TeamID: uuid.New(), ExecutionID: "run", NodeID: n.ID, ClusterID: n.ClusterID,
		State: sandbox.StateRunning, TotalDiskSizeMB: 1024,
	}}
	store := sandbox.NewStore(storage, nil, sandbox.Callbacks{})
	reported := []sandbox.NodeSandbox{{SandboxID: "sbx", TeamID: storage.record.TeamID, ExecutionID: "run", DiskSizeMB: 1024}}

	n.repairDiskSizes(t.Context(), store, reported)
	open := []sandbox.DiskResize{{ID: "dead-api", SizeMB: 4096}}
	storage.record.DiskResizes = open
	n.repairDiskSizes(t.Context(), store, reported)
	assert.Equal(t, 1, storage.reads, "not at every sync")
	assert.Equal(t, open, storage.record.DiskResizes)

	last := n.comparedDiskSizes["run"]
	last.at = time.Now().Add(-diskSizeRecheck)
	n.comparedDiskSizes["run"] = last
	n.repairDiskSizes(t.Context(), store, reported)
	require.Equal(t, 2, storage.reads)
	assert.Empty(t, storage.record.DiskResizes)

	reported[0].DiskSizeMB = 512
	n.SetSandboxClient(diskSizeClient{sizeMB: 512})
	n.repairDiskSizes(t.Context(), store, reported)
	n.repairDiskSizes(t.Context(), store, reported)
	assert.Equal(t, 3, storage.reads, "a refused report is not looked at at every sync either")
	assert.Equal(t, int64(1024), storage.record.TotalDiskSizeMB)
}
