package orchestrator

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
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
// the snapshot cache too, and keeps the sandboxes whose entry was invalidated
// and whether each one's snapshot transition was still held at that moment.
type saveStubClient struct {
	orchestrator.SandboxServiceClient
	noopSnapshotCache

	f refusalFixture

	mu          sync.Mutex
	captures    int
	kills       []string
	invalidated []string
	// invalidatedHeld is true for an invalidation made while the record was
	// Snapshotting and its transition's marker was still in the store. A
	// transition that ended in failure leaves the record Snapshotting and
	// removes the marker; a kill has a marker of its own and another state.
	invalidatedHeld []bool
}

func (c *saveStubClient) Invalidate(ctx context.Context, sandboxID string) {
	stored, _ := c.f.o.sandboxStore.Get(ctx, c.f.sbx.TeamID, sandboxID)
	markers, _ := c.f.client.Keys(ctx, "*{"+sandboxID+"}*transition").Result()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidated = append(c.invalidated, sandboxID)
	c.invalidatedHeld = append(c.invalidatedHeld, stored.State == sandbox.StateSnapshotting && len(markers) > 0)
}

func (c *saveStubClient) Drop(context.Context, string) {}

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
func newSaveFixture(t *testing.T, cluster uuid.UUID, enrolled []uuid.UUID, hooks ...redis.Hook) (refusalFixture, *saveStubClient) {
	t.Helper()

	f := newRefusalFixture(t, true, cluster, nil, hooks...)
	f.o.sandboxDataDeletionClusters = enrolled
	client := &saveStubClient{f: f}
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

// requireInvalidatedWhileHeld checks when a refused snapshot or fork
// invalidated the sandbox's cached snapshot: while it still held the sandbox's
// transition. A pause that waited for the transition finds the sandbox being
// killed, or gone, and is answered from that entry, as already paused if it
// still holds the deleted record.
func requireInvalidatedWhileHeld(t *testing.T, client *saveStubClient) {
	t.Helper()

	client.mu.Lock()
	defer client.mu.Unlock()
	assert.Contains(t, client.invalidatedHeld, true, "the sandbox's cached snapshot is invalidated before the transition is released")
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
				requireInvalidatedWhileHeld(t, client)

				return
			}
			require.True(t, dberrors.IsForeignKeyViolation(err), "the save failed on the missing base template: %v", err)
			requireRunning(t, f, client)
		})
	}
}

// On an enrolled cluster a project deleted after a snapshot's build was
// recorded, and before the snapshot's own record is, refuses the snapshot
// there: no record is left in the deleted project, the build is marked
// failed, the node is not asked to capture anything, and the sandbox is ended.
// On any other cluster the snapshot lands. Only that refusal ends the
// sandbox: a statement that fails for another reason, here a caller that
// gives up while it waits, leaves the sandbox running.
func TestCreateSnapshotTemplate_AProjectDeletedBeforeTheSnapshotsRecord(t *testing.T) {
	t.Parallel()

	otherCluster := uuid.New()
	tests := []struct {
		name string
		// cluster is where the sandbox runs: the API's own unless set.
		cluster  uuid.UUID
		enrolled []uuid.UUID
		// cancelled ends the caller's request while the statement waits, in
		// place of the project deletion.
		cancelled bool
		refused   bool
	}{
		{name: "own cluster enrolled", enrolled: []uuid.UUID{consts.LocalClusterID}, refused: true},
		{name: "another cluster enrolled, the sandbox on it", cluster: otherCluster, enrolled: []uuid.UUID{otherCluster}, refused: true},
		{name: "a different cluster enrolled", enrolled: []uuid.UUID{otherCluster}},
		{name: "own cluster enrolled, the caller gives up", enrolled: []uuid.UUID{consts.LocalClusterID}, cancelled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f, client := newSaveFixture(t, tt.cluster, tt.enrolled)
			ctx := t.Context()

			// The statement that inserts the snapshot's record waits for this
			// lock, after the one that records the build has committed.
			_, tx, err := f.o.sqlcDB.WithTx(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			_, err = tx.Exec(ctx, `LOCK TABLE public.snapshot_templates IN ACCESS EXCLUSIVE MODE`)
			require.NoError(t, err)

			callerCtx, giveUp := context.WithCancel(ctx)
			defer giveUp()
			snapshotted := make(chan error, 1)
			go func() {
				_, err := f.o.CreateSnapshotTemplate(callerCtx, f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: "default"})
				snapshotted <- err
			}()
			testutils.WaitForLockWait(t, &testutils.Database{SqlcClient: f.o.sqlcDB}, "CreateSnapshotTemplateEnv")
			if tt.cancelled {
				// The lock stays held, so the statement cannot land instead.
				giveUp()
			} else {
				deleteProjectOf(t, f)
				require.NoError(t, tx.Commit(ctx))
			}

			select {
			case err = <-snapshotted:
			case <-time.After(5 * time.Second):
				require.Fail(t, "the snapshot did not finish")
			}

			var records int
			require.NoError(t, f.o.sqlcDB.TestsRawSQLQuery(ctx,
				`SELECT count(*) FROM public.envs WHERE team_id = $1 AND source = 'snapshot_template'`,
				func(rows pgx.Rows) error {
					rows.Next()

					return rows.Scan(&records)
				},
				f.sbx.TeamID,
			))
			switch {
			case tt.cancelled:
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrSandboxDeleted, "a failure that is not a refusal must not end the sandbox")
				assert.Zero(t, records)
				requireRunning(t, f, client)
			case !tt.refused:
				require.NoError(t, err)
				assert.Equal(t, 1, records)
				requireRunning(t, f, client)
			default:
				requireEnded(t, f, client, err)
				requireInvalidatedWhileHeld(t, client)
				assert.Zero(t, records, "no snapshot record is left in the deleted project")
				status, finished := snapshotBuildStatus(t, &testutils.Database{SqlcClient: f.o.sqlcDB}, f.sbx.SandboxID)
				assert.Equal(t, types.BuildStatusGroupFailed, status, "the build the first statement recorded is marked failed")
				assert.True(t, finished)
			}
		})
	}
}

// writtenRows counts the records, builds, assignments and names of the
// sandbox's project.
func writtenRows(t *testing.T, f refusalFixture) [4]int {
	t.Helper()

	var rows [4]int
	require.NoError(t, f.o.sqlcDB.TestsRawSQLQuery(t.Context(), `
		SELECT
		    (SELECT count(*) FROM public.envs WHERE team_id = $1),
		    (SELECT count(*) FROM public.env_builds b
		     JOIN public.envs e ON e.id = b.env_id WHERE e.team_id = $1),
		    (SELECT count(*) FROM public.env_build_assignments a
		     JOIN public.envs e ON e.id = a.env_id WHERE e.team_id = $1),
		    (SELECT count(*) FROM public.env_aliases a
		     JOIN public.envs e ON e.id = a.env_id WHERE e.team_id = $1)`,
		func(r pgx.Rows) error {
			require.True(t, r.Next())

			return r.Scan(&rows[0], &rows[1], &rows[2], &rows[3])
		},
		f.sbx.TeamID,
	))

	return rows
}

// On an enrolled cluster a snapshot cannot take a name, new or already used.
// It is refused before anything is written or the node is asked, and the
// sandbox keeps running. On any other cluster the name is taken.
func TestCreateSnapshotTemplate_ANameIsRefusedOnAnEnrolledCluster(t *testing.T) {
	t.Parallel()

	otherCluster := uuid.New()
	alias, namespace := "named-snapshot", "name-team"
	named := SnapshotTemplateOpts{Alias: &alias, Namespace: &namespace}
	tests := []struct {
		name string
		// cluster is where the sandbox runs: the API's own unless set.
		cluster  uuid.UUID
		enrolled []uuid.UUID
		opts     SnapshotTemplateOpts
		// used points the request at a template the name already has.
		used    bool
		refused bool
	}{
		{name: "own cluster enrolled, a new name", enrolled: []uuid.UUID{consts.LocalClusterID}, opts: named, refused: true},
		{name: "own cluster enrolled, a name already used", enrolled: []uuid.UUID{consts.LocalClusterID}, opts: named, used: true, refused: true},
		{name: "own cluster enrolled, only the template of a name already used", enrolled: []uuid.UUID{consts.LocalClusterID}, used: true, refused: true},
		{name: "another cluster enrolled, the sandbox on it, a new name", cluster: otherCluster, enrolled: []uuid.UUID{otherCluster}, opts: named, refused: true},
		{name: "a different cluster enrolled, a new name", enrolled: []uuid.UUID{otherCluster}, opts: named},
		{name: "a different cluster enrolled, a name already used", enrolled: []uuid.UUID{otherCluster}, opts: named, used: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f, client := newSaveFixture(t, tt.cluster, tt.enrolled)
			opts := tt.opts
			opts.Tag = "default"
			if tt.used {
				opts.ExistingTemplateID = &f.sbx.BaseTemplateID
			}
			before := writtenRows(t, f)

			_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, opts)

			captures, _ := client.asked()
			if !tt.refused {
				require.NoError(t, err)
				assert.Equal(t, 1, captures, "the node is asked to capture the snapshot")

				return
			}
			require.ErrorIs(t, err, ErrSnapshotNameUnsupported)
			assert.Zero(t, captures, "the node is not asked to capture anything")
			assert.Equal(t, before, writtenRows(t, f), "nothing is written")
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
