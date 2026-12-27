package orchestrator

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/smap"
)

// A memory:false snapshot is refused on a node whose orchestrator predates
// the request field (it would take a memory checkpoint and answer as if it had
// not); a full snapshot never consults the release.
func TestCheckSnapshotSupport(t *testing.T) {
	t.Parallel()

	oldNode := nodemanager.NewTestNode("old", api.NodeStatusReady, 0, 8, nodemanager.WithOrchestratorVersion("0.16.202609291011-9f0b9d75926"))
	newNode := nodemanager.NewTestNode("new", api.NodeStatusReady, 0, 8, nodemanager.WithOrchestratorVersion("0.16.202609301732-6d975d1ebc8"))
	unversioned := nodemanager.NewTestNode("unversioned", api.NodeStatusReady, 0, 8, nodemanager.WithOrchestratorVersion(""))

	assert.NoError(t, checkSnapshotSupport(oldNode, SnapshotTemplateOpts{}))
	assert.NoError(t, checkSnapshotSupport(unversioned, SnapshotTemplateOpts{}))
	assert.NoError(t, checkSnapshotSupport(newNode, SnapshotTemplateOpts{FilesystemOnly: true}))

	for _, node := range []*nodemanager.Node{oldNode, unversioned} {
		err := checkSnapshotSupport(node, SnapshotTemplateOpts{FilesystemOnly: true})
		require.Error(t, err)
		var featErr NodeFeatureMissingError
		require.ErrorAs(t, err, &featErr)
		assert.Equal(t, node.ID, featErr.NodeID)
		assert.Equal(t, "filesystem-only-checkpoint", featErr.Feature)
		assert.Equal(t, "0.16.202609301732", featErr.MinVersion)
	}
}

// On an enrolled cluster a name is refused before the sandbox's node is
// consulted: the node's refusal of memory:false invites a retry, and a request
// with a name can never succeed there. Without a name, and on any other
// cluster, the node answers as before.
func TestEnsureSnapshotSupport_RefusesANameBeforeTheNodeCheck(t *testing.T) {
	t.Parallel()

	cluster := uuid.New()
	alias := "named-snapshot"
	tests := []struct {
		name     string
		enrolled []uuid.UUID
		opts     SnapshotTemplateOpts
		refused  bool
	}{
		{name: "enrolled, a name", enrolled: []uuid.UUID{cluster}, opts: SnapshotTemplateOpts{Alias: &alias, FilesystemOnly: true}, refused: true},
		{name: "enrolled, no name", enrolled: []uuid.UUID{cluster}, opts: SnapshotTemplateOpts{FilesystemOnly: true}},
		{name: "a different cluster enrolled, a name", enrolled: []uuid.UUID{uuid.New()}, opts: SnapshotTemplateOpts{Alias: &alias, FilesystemOnly: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A node below the release that reads memory:false.
			node := nodemanager.NewTestNode("old", api.NodeStatusReady, 0, 8, nodemanager.WithOrchestratorVersion("0.16.202609291011-9f0b9d75926"))
			node.ClusterID = cluster
			o := &Orchestrator{sandboxDataDeletionClusters: tt.enrolled, nodes: smap.New[*nodemanager.Node]()}
			o.nodes.Insert(o.scopedNodeID(cluster, node.ID), node)

			err := o.EnsureSnapshotSupport(t.Context(), sandbox.Sandbox{ClusterID: cluster, NodeID: node.ID}, tt.opts)

			if tt.refused {
				require.ErrorIs(t, err, ErrSnapshotNameUnsupported)

				return
			}
			require.ErrorAs(t, err, new(NodeFeatureMissingError))
		})
	}
}

// The checkpoint checks the node the sandbox runs on once it holds the
// sandbox: a pause and a resume after the handler's check can have moved it to
// a node below the release that reads memory:false, which would take a memory
// checkpoint and answer as if it had not. Nothing is written, the node is not
// asked, and the sandbox keeps running. A snapshot with memory needs no
// release, and that node takes it.
func TestCreateSnapshotTemplate_ChecksTheNodeAgainAtTheCheckpoint(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name           string
		filesystemOnly bool
	}{
		{name: "a snapshot without memory is refused", filesystemOnly: true},
		{name: "a snapshot with memory is taken"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var f refusalFixture
			var client *saveStubClient
			// The sandbox's node becomes one below the release only once the
			// checkpoint holds the sandbox, after any check made before that.
			held := &transitionCommitHook{afterCommit: func() {
				old := nodemanager.NewTestNode(f.sbx.NodeID, api.NodeStatusReady, 0, 8, nodemanager.WithOrchestratorVersion("0.16.202609291011-9f0b9d75926"))
				old.ClusterID = f.sbx.ClusterID
				old.SetSandboxClient(client)
				f.o.nodes.Insert(f.o.scopedNodeID(f.sbx.ClusterID, old.ID), old)
			}}
			f, client = newSaveFixture(t, consts.LocalClusterID, nil, held)
			before := writtenRows(t, f)
			ctx := context.WithValue(t.Context(), pauseContextKey{}, true)

			_, err := f.o.CreateSnapshotTemplate(ctx, f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: "default", FilesystemOnly: tt.filesystemOnly})

			require.True(t, held.fired.Load(), "the node changed while the checkpoint held the sandbox")
			captures, _ := client.asked()
			if !tt.filesystemOnly {
				require.NoError(t, err)
				assert.Equal(t, 1, captures, "the node is asked to capture the snapshot")

				return
			}
			require.ErrorAs(t, err, new(NodeFeatureMissingError))
			assert.Zero(t, captures, "the node is not asked to capture anything")
			assert.Equal(t, before, writtenRows(t, f), "nothing is written")
			requireRunning(t, f, client)
		})
	}
}

// An unresponsive-envd refusal is read by its typed detail, never by its
// message, and is one refusal, not the checkpoint one.
func TestIsEnvdUnresponsive(t *testing.T) {
	t.Parallel()

	plain := status.New(codes.ResourceExhausted, "sandbox 'x' guest agent is not responding, please retry")
	assert.False(t, isEnvdUnresponsive(plain.Err()), "a bare message is not the refusal")

	withDetail, err := status.New(codes.ResourceExhausted, "sandbox 'x' guest agent is not responding, please retry").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_ENVD_UNRESPONSIVE, HttpStatus: 503},
	)
	require.NoError(t, err)
	assert.True(t, isEnvdUnresponsive(withDetail.Err()))
	assert.False(t, isCheckpointInProgress(withDetail.Err()), "one detail, one refusal")
	assert.False(t, isFilesystemOnlyDisabled(withDetail.Err()))
}

// The orchestrator's own flag refusal is told apart from every other
// A checkpoint-in-progress refusal is read by its typed detail on either
// code the node answers it with, never by its message.
func TestIsCheckpointInProgress(t *testing.T) {
	t.Parallel()

	for name, code := range map[string]codes.Code{"pause": codes.ResourceExhausted, "checkpoint": codes.FailedPrecondition} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			plain := status.New(code, "a checkpoint is already in progress")
			assert.False(t, isCheckpointInProgress(plain.Err()), "a bare message is not the refusal")

			withDetail, err := status.New(code, "a checkpoint is already in progress for sandbox 'x'").WithDetails(
				&orchestrator.UserError{Code: orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS, HttpStatus: 503},
			)
			require.NoError(t, err)
			assert.True(t, isCheckpointInProgress(withDetail.Err()))
			assert.False(t, isFilesystemOnlyDisabled(withDetail.Err()), "one detail, one refusal")
		})
	}
}

// The orchestrator's own flag refusal is told apart from every other
// FailedPrecondition by its typed detail, never by its message.
func TestIsFilesystemOnlyDisabled(t *testing.T) {
	t.Parallel()

	plain := status.New(codes.FailedPrecondition, "a checkpoint is already in progress")
	assert.False(t, isFilesystemOnlyDisabled(plain.Err()))

	withDetail, err := status.New(codes.FailedPrecondition, "filesystem-only checkpoint of sandbox 'x' is disabled").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_FILESYSTEM_ONLY_CHECKPOINT_DISABLED, HttpStatus: 400},
	)
	require.NoError(t, err)
	assert.True(t, isFilesystemOnlyDisabled(withDetail.Err()))

	other, err := status.New(codes.FailedPrecondition, "path").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_PATH_NOT_FOUND},
	)
	require.NoError(t, err)
	assert.False(t, isFilesystemOnlyDisabled(other.Err()))
}
