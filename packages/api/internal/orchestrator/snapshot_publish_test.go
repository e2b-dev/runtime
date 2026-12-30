package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

// Changing the running sandbox's policy must not change what a resume sees
// until the node has captured that exact sandbox and the build is ready.
func TestCheckpointPublishesNetworkOnlyOnSuccess(t *testing.T) {
	t.Parallel()

	for name, caller := range checkpointCallers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			f, node := checkpointFixture(t, func(context.Context) error { return nil })
			team, source := f.sbx.TeamID, f.sbx.SandboxID
			setNetwork := func(domain string) {
				t.Helper()
				require.Nil(t, f.o.UpdateSandboxNetworkConfig(ctx, team, source, []string{domain}, nil, nil, new(false), nil, nil))
			}
			setNetwork("first.example")
			// Forks leave an existing resume point intact, even after
			// changes to the running sandbox's network policy.
			if name == "fork" {
				_, err := f.o.CreateSnapshotTemplate(ctx, team, source, SnapshotTemplateOpts{Tag: id.DefaultTag})
				require.NoError(t, err)
			} else {
				require.NoError(t, caller.call(ctx, f.o, team, source))
			}
			first, err := f.o.sqlcDB.GetLastSnapshot(ctx, source)
			require.NoError(t, err)
			require.Equal(t, []string{"first.example"}, first.Snapshot.Config.Network.Egress.AllowedAddresses)

			setNetwork("second.example")
			checkFirst := func() {
				t.Helper()
				row, err := f.o.sqlcDB.GetLastSnapshot(ctx, source)
				require.NoError(t, err)
				assert.Equal(t, first.EnvBuild.ID, row.EnvBuild.ID)
				assert.Equal(t, first.Snapshot, row.Snapshot)
			}
			node.checkpoint = func(context.Context) error {
				checkFirst()

				return status.Error(codes.ResourceExhausted, "queue full")
			}
			require.ErrorIs(t, caller.call(ctx, f.o, team, source), PauseQueueExhaustedError{})
			checkFirst()

			node.checkpoint = func(context.Context) error { return nil }
			require.NoError(t, caller.call(ctx, f.o, team, source))
			if name == "fork" {
				checkFirst()

				return
			}
			next, err := f.o.sqlcDB.GetLastSnapshot(ctx, source)
			require.NoError(t, err)
			assert.NotEqual(t, first.EnvBuild.ID, next.EnvBuild.ID)
			assert.Equal(t, []string{"second.example"}, next.Snapshot.Config.Network.Egress.AllowedAddresses)
		})
	}
}

func TestFailedPauseKeepsReadySnapshot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	o, db, node, sbx := newPauseFixture(t, status.Error(codes.Internal, "capture failed"))
	o.snapshotCache = noopSnapshotCache{}
	seedFilesystemOnlyBuild(t, o, node, sbx)
	first, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)

	node.ID = "node-2"
	sbx.StartTime = sbx.StartTime.Add(time.Minute)
	sbx.Metadata = map[string]string{"run": "second"}
	sbx.AutoPause = true
	sbx.AutoResume = &types.SandboxAutoResumeConfig{Policy: types.SandboxAutoResumeAny}
	sbx.AllowInternetAccess = new(false)
	sbx.Iam = &types.SandboxIam{Tokens: map[string]types.SandboxIamToken{"job": {Audience: "example.com"}}}
	sbx.VolumeMounts = []*types.SandboxVolumeMountConfig{{ID: "vol-1", Path: "/data"}}
	sbx.PausedTTL = new(time.Hour)
	opts := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
	require.Error(t, pauseError(o.pauseSandbox(ctx, node, &sbx, opts)))
	failed, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, first.EnvBuild.ID, failed.EnvBuild.ID)
	assert.Equal(t, first.Snapshot, failed.Snapshot)

	node.SetSandboxClient(&pauseSucceedingSandboxClient{})
	require.NoError(t, pauseError(o.pauseSandbox(ctx, node, &sbx, opts)))
	next, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)
	assert.NotEqual(t, first.EnvBuild.ID, next.EnvBuild.ID)
	assert.Equal(t, node.ID, next.Snapshot.OriginNodeID)
	assert.Equal(t, types.JSONBStringMap(sbx.Metadata), next.Snapshot.Metadata)
	assert.WithinDuration(t, sbx.StartTime, next.Snapshot.SandboxStartedAt.Time, time.Microsecond)
	assert.Equal(t, sbx.AllowInternetAccess, next.Snapshot.AllowInternetAccess)
	assert.True(t, next.Snapshot.AutoPause)
	assert.Equal(t, sbx.AutoResume, next.Snapshot.Config.AutoResume)
	assert.Equal(t, sbx.Iam, next.Snapshot.Config.Iam)
	assert.Equal(t, sbx.VolumeMounts, next.Snapshot.Config.VolumeMounts)
	assert.Equal(t, new(int64(3600)), next.Snapshot.Config.PausedTTL)
	assert.False(t, next.Snapshot.Config.FilesystemOnly)

	// A legacy record may omit the internet setting on the next pause.
	sbx.AllowInternetAccess = nil
	require.NoError(t, pauseError(o.pauseSandbox(ctx, node, &sbx, opts)))
	legacy, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, next.Snapshot.AllowInternetAccess, legacy.Snapshot.AllowInternetAccess)
}

// A failure to store the settings must roll back the ready status as well.
func TestSnapshotPublicationRollsBackOnWriteFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	o, db, node, sbx := newPauseFixture(t, nil)
	seedFilesystemOnlyBuild(t, o, node, sbx)
	first, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)

	sbx.Metadata = map[string]string{"run": "blocked"}
	build, err := o.beginSnapshotBuild(ctx, sbx, node, false)
	require.NoError(t, err)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		ALTER TABLE snapshots ADD CONSTRAINT reject_settings CHECK (metadata->>'run' <> 'blocked')`))
	require.ErrorContains(t, o.finishSnapshotBuild(ctx, build, false, true), "reject_settings")

	group, finished := snapshotBuildStatus(t, db, sbx.SandboxID)
	assert.Equal(t, types.BuildStatusGroupInProgress, group)
	assert.False(t, finished)
	assert.Nil(t, snapshotBuildEnvdUnresponsive(t, db, sbx.SandboxID))
	last, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, first.EnvBuild.ID, last.EnvBuild.ID)
	assert.Equal(t, first.Snapshot, last.Snapshot)
}

func TestSnapshotPublicationKeepsNewerReadyAssignment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	o, db, node, sbx := newPauseFixture(t, nil)
	older, err := o.beginSnapshotBuild(ctx, sbx, node, false)
	require.NoError(t, err)
	sbx.Metadata = map[string]string{"run": "newer"}
	newer, err := o.beginSnapshotBuild(ctx, sbx, node, true)
	require.NoError(t, err)
	require.NoError(t, o.finishSnapshotBuild(ctx, newer, true, false))
	require.NoError(t, o.finishSnapshotBuild(ctx, older, false, false))

	last, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, newer.BuildID, last.EnvBuild.ID)
	assert.Equal(t, "newer", last.Snapshot.Metadata["run"])
	assert.True(t, last.Snapshot.Config.FilesystemOnly)
}

// Start publication after the restore writes its assignment and kind, but
// before it commits. Publication must see the assignment once the wait ends.
func TestSnapshotPublicationWaitsForAdminRestore(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	o, db, node, sbx := newPauseFixture(t, nil)
	disk, err := o.beginSnapshotBuild(ctx, sbx, node, true)
	require.NoError(t, err)
	require.NoError(t, o.finishSnapshotBuild(ctx, disk, true, false))

	// Restore can only select a build that is no longer current.
	sbx.Metadata = map[string]string{"run": "current"}
	current, err := o.beginSnapshotBuild(ctx, sbx, node, false)
	require.NoError(t, err)
	require.NoError(t, o.finishSnapshotBuild(ctx, current, false, false))
	sbx.Metadata = map[string]string{"run": "pending"}
	pending, err := o.beginSnapshotBuild(ctx, sbx, node, false)
	require.NoError(t, err)

	restore, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	templateID, err := restore.LockAdminSandboxSnapshotTemplate(ctx, sbx.SandboxID)
	require.NoError(t, err)
	_, err = restore.CreateAdminSandboxBuildAssignment(ctx, queries.CreateAdminSandboxBuildAssignmentParams{
		TemplateID: templateID, BuildID: disk.BuildID, Tag: id.DefaultTag,
	})
	require.NoError(t, err)
	require.NoError(t, restore.UpdateSnapshotFilesystemOnly(ctx, queries.UpdateSnapshotFilesystemOnlyParams{
		SandboxID: sbx.SandboxID, FilesystemOnly: true,
	}))

	done := make(chan error, 1)
	go func() { done <- o.finishSnapshotBuild(ctx, pending, false, false) }()
	restorePID := tx.Conn().PgConn().PID()
	require.Eventually(t, func() bool {
		var blocked bool
		err := db.SqlcClient.Pool().QueryRow(ctx, `
			SELECT EXISTS (
				SELECT FROM pg_stat_activity
				WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))
			)`, restorePID).Scan(&blocked)

		return err == nil && blocked
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, tx.Commit(ctx))
	require.NoError(t, <-done)

	last, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, disk.BuildID, last.EnvBuild.ID)
	assert.True(t, last.Snapshot.Config.FilesystemOnly)
	assert.Equal(t, "current", last.Snapshot.Metadata["run"])
	assert.Equal(t, types.BuildStatusGroupReady, testutils.GetBuildStatusGroup(t, ctx, db, pending.BuildID))
}

// The source's resume row can disappear while the same build is still
// needed by a separate snapshot template.
func TestSnapshotPublicationFinishesTemplateAfterSourceDeletion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	o, db, build := newSnapshotBuildFixture(t)
	templateID, err := db.SqlcClient.CreateSnapshotTemplateEnv(ctx, queries.CreateSnapshotTemplateEnvParams{
		SnapshotID:   id.Generate(),
		TeamID:       build.params.TeamID,
		SandboxID:    build.params.SandboxID,
		OriginNodeID: &build.params.OriginNodeID,
		BuildID:      &build.BuildID,
		Tag:          id.DefaultTag,
	})
	require.NoError(t, err)
	_, err = db.SqlcClient.SoftDeleteTemplate(ctx, queries.SoftDeleteTemplateParams{
		TemplateID: build.TemplateID, TeamID: build.params.TeamID,
	})
	require.NoError(t, err)
	require.NoError(t, o.finishSnapshotBuild(ctx, build, false, false))

	templates, err := db.SqlcClient.ListTeamSnapshotTemplates(ctx, queries.ListTeamSnapshotTemplatesParams{
		TeamID: build.params.TeamID, CursorTime: time.Now().Add(time.Hour), PageLimit: 1,
	})
	require.NoError(t, err)
	require.Len(t, templates, 1)
	assert.Equal(t, templateID, templates[0].SnapshotID)
	assert.Equal(t, build.BuildID, templates[0].BuildID)
}
