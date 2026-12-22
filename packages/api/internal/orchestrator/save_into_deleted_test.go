package orchestrator

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// saveStubClient accepts every Pause, Checkpoint and Delete, and keeps how
// many captures the node was asked for and the reason of every kill. It is
// the snapshot cache too, and keeps the sandboxes whose entry was invalidated.
type saveStubClient struct {
	orchestrator.SandboxServiceClient

	mu          sync.Mutex
	captures    int
	kills       []string
	invalidated []string
}

func (c *saveStubClient) Invalidate(_ context.Context, sandboxID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidated = append(c.invalidated, sandboxID)
}

func (c *saveStubClient) Pause(context.Context, *orchestrator.SandboxPauseRequest, ...grpc.CallOption) (*orchestrator.SandboxPauseResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.captures++

	return &orchestrator.SandboxPauseResponse{}, nil
}

func (c *saveStubClient) Checkpoint(context.Context, *orchestrator.SandboxCheckpointRequest, ...grpc.CallOption) (*orchestrator.SandboxCheckpointResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.captures++

	return &orchestrator.SandboxCheckpointResponse{}, nil
}

func (c *saveStubClient) Delete(_ context.Context, in *orchestrator.SandboxDeleteRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kills = append(c.kills, in.GetKillReason())

	return &emptypb.Empty{}, nil
}

func (c *saveStubClient) asked() (captures int, kills []string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.captures, c.kills
}

// newSaveFixture is a Running sandbox on cluster, with a node and a snapshot
// cache that record what they are asked, and with enrolled as the clusters
// that refuse a save into a deleted record or project.
func newSaveFixture(t *testing.T, cluster uuid.UUID, enrolled []uuid.UUID) (refusalFixture, *saveStubClient) {
	t.Helper()

	f := newRefusalFixture(t, true, cluster, nil)
	f.o.sandboxDataDeletionClusters = enrolled
	client := &saveStubClient{}
	f.o.snapshotCache = client
	node := f.o.GetNode(cluster, f.sbx.NodeID)
	require.NotNil(t, node)
	node.SetSandboxClient(client)

	return f, client
}

// deleteProjectOf marks the sandbox's project and its records deleted, as a
// project deletion does. The sandbox has not saved, so its next save is a
// first save and meets the project test.
func deleteProjectOf(t *testing.T, f refusalFixture) {
	t.Helper()

	require.NoError(t, f.o.sqlcDB.MarkProjectDeleted(t.Context(), queries.MarkProjectDeletedParams{ProjectID: f.sbx.TeamID, BlockedReason: "deleted"}))
	_, err := f.o.sqlcDB.SoftDeleteProjectEnvironments(t.Context(), f.sbx.TeamID)
	require.NoError(t, err)
}

// deleteRecordOf saves the sandbox once and then deletes its record, which
// leaves the delete time on the sandbox's row in snapshots.
func deleteRecordOf(t *testing.T, f refusalFixture) {
	t.Helper()

	node := f.o.GetNode(f.sbx.ClusterID, f.sbx.NodeID)
	require.NotNil(t, node)
	_, err := f.o.sqlcDB.UpsertSnapshot(t.Context(), buildUpsertSnapshotParams(f.sbx, node, false))
	require.NoError(t, err)
	_, err = f.o.sqlcDB.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: f.sbx.TeamID, SandboxID: f.sbx.SandboxID})
	require.NoError(t, err)
}

// loseBaseTemplateOf points the sandbox's record at a base template that does
// not exist, so its first save fails on a foreign key.
func loseBaseTemplateOf(t *testing.T, f refusalFixture) {
	t.Helper()

	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
		s.BaseTemplateID = "gone-" + uuid.NewString()

		return s, nil
	})
	require.NoError(t, err)
}

// requireEnded checks what a refused save leaves: no capture asked of the
// node, one kill with its reason, no record in the store, and the sandbox's
// cached snapshot invalidated.
func requireEnded(t *testing.T, f refusalFixture, client *saveStubClient, err error) {
	t.Helper()

	require.ErrorIs(t, err, ErrSandboxDeleted)
	captures, kills := client.asked()
	assert.Zero(t, captures, "the node is not asked to capture anything")
	assert.Equal(t, []string{sandbox.KillReasonSaveIntoDeleted.String()}, kills, "the node is asked to kill the sandbox once")
	_, err = f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound, "the record leaves the store")
	client.mu.Lock()
	defer client.mu.Unlock()
	assert.Contains(t, client.invalidated, f.sbx.SandboxID, "the sandbox's cached snapshot is invalidated")
}

// requireRunning checks what a snapshot or a fork that was not refused
// leaves, whether it landed or failed: no kill asked of the node, and the
// record Running.
func requireRunning(t *testing.T, f refusalFixture, client *saveStubClient) {
	t.Helper()

	_, kills := client.asked()
	assert.Empty(t, kills, "the node is not asked to kill the sandbox")
	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandbox.StateRunning, stored.State)
}

// On an enrolled cluster a pause into a deleted record or project is refused
// before the node is asked to capture anything, and the sandbox is ended.
// "Enrolled" compares the cluster the sandbox runs on, by value: the all-zero
// ID is the API's own cluster. Everywhere else the pause lands.
func TestRemoveSandbox_PauseIntoADeletedRecordOrProject(t *testing.T) {
	t.Parallel()

	otherCluster := uuid.New()
	tests := []struct {
		name     string
		cluster  uuid.UUID
		enrolled []uuid.UUID
		deleted  func(t *testing.T, f refusalFixture)
		refused  bool
	}{
		{name: "own cluster enrolled, project deleted", cluster: consts.LocalClusterID, enrolled: []uuid.UUID{consts.LocalClusterID}, deleted: deleteProjectOf, refused: true},
		{name: "another cluster enrolled, record deleted", cluster: otherCluster, enrolled: []uuid.UUID{otherCluster}, deleted: deleteRecordOf, refused: true},
		{name: "a different cluster enrolled, project deleted", cluster: consts.LocalClusterID, enrolled: []uuid.UUID{otherCluster}, deleted: deleteProjectOf},
		{name: "own cluster enrolled, nothing deleted", cluster: consts.LocalClusterID, enrolled: []uuid.UUID{consts.LocalClusterID}, deleted: func(*testing.T, refusalFixture) {}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f, client := newSaveFixture(t, tt.cluster, tt.enrolled)
			tt.deleted(t, f)

			err := f.removePause(t)

			if !tt.refused {
				require.NoError(t, err)
				captures, kills := client.asked()
				assert.Equal(t, 1, captures, "the node is asked to pause")
				assert.Empty(t, kills)

				return
			}
			requireEnded(t, f, client, err)
			// The evictor reads sandbox.ErrNotFound as a sandbox that is gone,
			// not as a failed pause.
			require.ErrorIs(t, err, sandbox.ErrNotFound)
		})
	}
}

// On an enrolled cluster a snapshot ends the sandbox only when the save was
// refused. Any other failure of the save, here a base template that is gone,
// puts the sandbox back to Running, as on every other cluster.
func TestCreateSnapshotTemplate_OnlyARefusedSaveEndsTheSandbox(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		arrange func(t *testing.T, f refusalFixture)
		refused bool
	}{
		{name: "project deleted", arrange: deleteProjectOf, refused: true},
		{name: "base template gone", arrange: loseBaseTemplateOf},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f, client := newSaveFixture(t, consts.LocalClusterID, []uuid.UUID{consts.LocalClusterID})
			tt.arrange(t, f)

			_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: "default"})

			if tt.refused {
				requireEnded(t, f, client, err)

				return
			}
			require.True(t, dberrors.IsForeignKeyViolation(err), "the save failed on the missing base template: %v", err)
			requireRunning(t, f, client)
		})
	}
}

// A refused pause is expected: no log line at error level carries it, under
// any field.
//
//nolint:paralleltest // ReplaceGlobals mutates process state
func TestRemoveSandbox_ARefusedPauseIsNotLoggedAsAnError(t *testing.T) {
	f, _ := newSaveFixture(t, consts.LocalClusterID, []uuid.UUID{consts.LocalClusterID})
	deleteProjectOf(t, f)

	core, logs := observer.New(zapcore.ErrorLevel)
	t.Cleanup(logger.ReplaceGlobals(t.Context(), logger.NewTracedLoggerFromCore(core)))
	refusals := func() int {
		return logs.Filter(func(e observer.LoggedEntry) bool {
			for _, value := range e.ContextMap() {
				if text, ok := value.(string); ok && strings.Contains(text, ErrSandboxDeleted.Error()) {
					return true
				}
			}

			return false
		}).Len()
	}
	// Positive control: the filter must see a critical report of the
	// refusal, or it proves nothing below.
	telemetry.ReportCriticalError(t.Context(), "control", ErrSandboxDeleted)
	require.Equal(t, 1, refusals())
	logs.TakeAll()

	err := f.removePause(t)

	require.ErrorIs(t, err, ErrSandboxDeleted)
	assert.Zero(t, refusals())
}
