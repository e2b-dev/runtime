package snapshots

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func forkParams(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, sandboxID string) queries.CreateForkBuildParams {
	t.Helper()

	return queries.CreateForkBuildParams{
		ForkEnvID:          id.Generate(),
		BuildID:            uuid.New(),
		TeamID:             teamID,
		SandboxID:          sandboxID,
		SourceBuildID:      testutils.CreateTestBuild(t, t.Context(), db, baseTemplateID, types.BuildStatusGroupReady),
		OriginNodeID:       new("test-node"),
		Vcpu:               2,
		RamMb:              2048,
		TotalDiskSizeMb:    new(int64(1024)),
		KernelVersion:      "6.1.0",
		FirecrackerVersion: "1.4.0",
		EnvdVersion:        new("v1.0.0"),
	}
}

// With refuse_deleted a fork in a deleted project, or of a sandbox whose
// record is deleted, returns no row and writes nothing. Without it both land.
func TestCreateForkBuild_RefusesAForkOfADeletedSandboxOrProject(t *testing.T) {
	t.Parallel()

	deletedProject := func(t *testing.T, db *testutils.Database, teamID uuid.UUID, _ string) string {
		t.Helper()
		deleteProject(t, db.SqlcClient, teamID)

		return "sandbox-" + uuid.NewString()
	}
	deletedRecord := func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string {
		t.Helper()
		sandboxID, _ := pausedSandbox(t, db, teamID, baseTemplateID)
		_, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID})
		require.NoError(t, err)

		return sandboxID
	}
	tests := []struct {
		name string
		// arrange returns the sandbox to fork.
		arrange func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string
		refuse  bool
		refused bool
	}{
		{name: "refusal on, project deleted", arrange: deletedProject, refuse: true, refused: true},
		{name: "refusal on, the sandbox's record deleted", arrange: deletedRecord, refuse: true, refused: true},
		{
			name: "refusal on, the sandbox's record deleted before its row carried the delete time",
			arrange: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string {
				t.Helper()
				sandboxID, envID := pausedSandbox(t, db, teamID, baseTemplateID)
				testutils.SoftDeleteEnvUnstamped(t, t.Context(), db, envID)

				return sandboxID
			},
			refuse:  true,
			refused: true,
		},
		{
			name: "refusal on, a sandbox that never saved",
			arrange: func(*testing.T, *testutils.Database, uuid.UUID, string) string {
				return "sandbox-" + uuid.NewString()
			},
			refuse: true,
		},
		{
			name: "refusal on, the sandbox's record alive",
			arrange: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string {
				t.Helper()
				sandboxID, _ := pausedSandbox(t, db, teamID, baseTemplateID)

				return sandboxID
			},
			refuse: true,
		},
		{name: "refusal off, project deleted", arrange: deletedProject},
		{name: "refusal off, the sandbox's record deleted", arrange: deletedRecord},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			teamID := testutils.CreateTestTeam(t, db)
			baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
			params := forkParams(t, db, teamID, baseTemplateID, tt.arrange(t, db, teamID, baseTemplateID))
			params.RefuseDeleted = tt.refuse
			want := savedRows(t, db, teamID)

			row, err := db.SqlcClient.CreateForkBuild(t.Context(), params)

			if tt.refused {
				require.ErrorIs(t, err, pgx.ErrNoRows)
				assert.Equal(t, want, savedRows(t, db, teamID))

				return
			}
			require.NoError(t, err)
			assert.Equal(t, params.BuildID, row.BuildID)
			// A fork adds its record, its build and its assignment.
			want[0]++
			want[2]++
			want[3]++
			assert.Equal(t, want, savedRows(t, db, teamID))
		})
	}
}

// A fork that started before a project deletion committed waits for it at the
// project's row, before it inserts anything, and is then refused.
func TestCreateForkBuild_AForkThatWaitedForAProjectDeletionIsRefused(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
	params := forkParams(t, db, teamID, baseTemplateID, "sandbox-"+uuid.NewString())
	params.RefuseDeleted = true
	want := savedRows(t, db, teamID)

	txDB, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	deleteProject(t, txDB, teamID)

	forked := make(chan error, 1)
	go func() {
		_, err := db.SqlcClient.CreateForkBuild(ctx, params)
		forked <- err
	}()
	testutils.WaitForLockWait(t, db, "CreateForkBuild")
	require.NoError(t, tx.Commit(ctx))

	select {
	case err := <-forked:
		require.ErrorIs(t, err, pgx.ErrNoRows)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the fork did not finish after the project deletion committed")
	}
	assert.Equal(t, want, savedRows(t, db, teamID))
}

// The fork's read of the project's row is FOR KEY SHARE, the lock its foreign
// key takes: an update of the row that changes no key does not hold it up.
func TestCreateForkBuild_DoesNotWaitForAnUpdateOfNoKey(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
	params := forkParams(t, db, teamID, baseTemplateID, "sandbox-"+uuid.NewString())
	params.RefuseDeleted = true

	_, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	_, err = tx.Exec(ctx, `UPDATE public.teams SET name = name || ' renamed' WHERE id = $1`, teamID)
	require.NoError(t, err)

	forked := make(chan error, 1)
	go func() {
		_, err := db.SqlcClient.CreateForkBuild(ctx, params)
		forked <- err
	}()

	select {
	case err := <-forked:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the fork waited for the project's row")
	}
}

// A repeat of a fork that started before its first attempt committed waits
// for that attempt and then returns no row, although nothing is deleted: its
// snapshot is from before the commit. Run again, the statement returns the
// committed fork. So one answer of no row is not a refusal.
func TestCreateForkBuild_ARepeatThatOverlapsItsFirstAttemptGetsNoRow(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
	params := forkParams(t, db, teamID, baseTemplateID, "sandbox-"+uuid.NewString())
	params.RefuseDeleted = true

	txDB, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	_, err = txDB.CreateForkBuild(ctx, params)
	require.NoError(t, err)

	repeated := make(chan error, 1)
	go func() {
		_, err := db.SqlcClient.CreateForkBuild(ctx, params)
		repeated <- err
	}()
	testutils.WaitForLockWait(t, db, "CreateForkBuild")
	require.NoError(t, tx.Commit(ctx))

	select {
	case err := <-repeated:
		require.ErrorIs(t, err, pgx.ErrNoRows)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the repeat did not finish after the first attempt committed")
	}

	row, err := db.SqlcClient.CreateForkBuild(ctx, params)
	require.NoError(t, err)
	assert.Equal(t, params.BuildID, row.BuildID)
}
