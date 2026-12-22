package snapshots

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

// deleteProject runs the statements of a project deletion that mark the
// project and its records.
func deleteProject(t *testing.T, q *sqlcdb.Client, projectID uuid.UUID) {
	t.Helper()

	_, err := q.LockProjectForDeletion(t.Context(), projectID)
	require.NoError(t, err)
	require.NoError(t, q.MarkProjectDeleted(t.Context(), queries.MarkProjectDeletedParams{ProjectID: projectID, BlockedReason: "deleted"}))
	_, err = q.SoftDeleteProjectEnvironments(t.Context(), projectID)
	require.NoError(t, err)
}

// savedRows counts what saves and forks have written for a team: records of
// sandboxes and forks, snapshots rows, builds, and assignments.
func savedRows(t *testing.T, db *testutils.Database, teamID uuid.UUID) [4]int {
	t.Helper()

	var rows [4]int
	require.NoError(t, db.SqlcClient.TestsRawSQLQuery(t.Context(), `
		SELECT
		    (SELECT count(*) FROM public.envs WHERE team_id = $1 AND source IN ('snapshot', 'fork')),
		    (SELECT count(*) FROM public.snapshots WHERE team_id = $1),
		    (SELECT count(*) FROM public.env_builds WHERE team_id = $1),
		    (SELECT count(*) FROM public.env_build_assignments a
		     JOIN public.envs e ON e.id = a.env_id WHERE e.team_id = $1)`,
		func(r pgx.Rows) error {
			require.True(t, r.Next())

			return r.Scan(&rows[0], &rows[1], &rows[2], &rows[3])
		},
		teamID,
	))

	return rows
}

// With refuse_deleted a save into a deleted record, and a first save in a
// deleted project, returns no row and writes no record, build or assignment.
func TestUpsertSnapshot_RefusesASaveIntoADeletedRecordOrProject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// arrange returns the sandbox to save: a new ID for a first save.
		arrange func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string
		// wrote is how many records, snapshots rows, builds and assignments
		// the save adds. A refused save adds none.
		wrote [4]int
		// stamp is what the sandbox's row reads afterwards, when it has one.
		stamp string
	}{
		{
			name: "first save, project deleted",
			arrange: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, _ string) string {
				t.Helper()
				deleteProject(t, db.SqlcClient, teamID)

				return "sandbox-" + uuid.NewString()
			},
		},
		{
			name: "first save, project alive",
			arrange: func(*testing.T, *testutils.Database, uuid.UUID, string) string {
				return "sandbox-" + uuid.NewString()
			},
			wrote: [4]int{1, 1, 1, 1},
			stamp: "live",
		},
		{
			name: "later save, record deleted",
			arrange: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string {
				t.Helper()
				sandboxID, _ := pausedSandbox(t, db, teamID, baseTemplateID)
				_, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID})
				require.NoError(t, err)

				return sandboxID
			},
			stamp: "stamped",
		},
		{
			name: "later save, record deleted before its row carried the delete time",
			arrange: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string {
				t.Helper()
				sandboxID, envID := pausedSandbox(t, db, teamID, baseTemplateID)
				testutils.SoftDeleteEnvUnstamped(t, t.Context(), db, envID)

				return sandboxID
			},
			stamp: "stamped",
		},
		{
			name: "later save, record alive",
			arrange: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID string) string {
				t.Helper()
				sandboxID, _ := pausedSandbox(t, db, teamID, baseTemplateID)

				return sandboxID
			},
			wrote: [4]int{0, 0, 1, 1},
			stamp: "live",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			ctx := t.Context()
			teamID := testutils.CreateTestTeam(t, db)
			baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
			params := repauseParams(teamID, tt.arrange(t, db, teamID, baseTemplateID), baseTemplateID)
			params.RefuseDeleted = true
			want := savedRows(t, db, teamID)
			for i := range want {
				want[i] += tt.wrote[i]
			}

			_, err := db.SqlcClient.UpsertSnapshot(ctx, params)

			if tt.wrote == [4]int{} {
				require.ErrorIs(t, err, pgx.ErrNoRows)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, want, savedRows(t, db, teamID))
			if tt.stamp != "" {
				assert.Equal(t, tt.stamp, testutils.SnapshotEnvStamp(t, ctx, db, params.SandboxID))
			}
		})
	}
}

// A first save that started before a project deletion committed waits for it
// at the project's row. The locked read then tests the delete time the
// deletion committed, so the save is refused instead of leaving a live record
// in a project whose records were already marked.
func TestUpsertSnapshot_AFirstSaveThatWaitedForAProjectDeletionIsRefused(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
	params := repauseParams(teamID, "sandbox-"+uuid.NewString(), baseTemplateID)
	params.RefuseDeleted = true
	want := savedRows(t, db, teamID)

	txDB, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	deleteProject(t, txDB, teamID)

	saved := make(chan error, 1)
	go func() {
		_, err := db.SqlcClient.UpsertSnapshot(ctx, params)
		saved <- err
	}()
	testutils.WaitForLockWait(t, db, "UpsertSnapshot")
	require.NoError(t, tx.Commit(ctx))

	select {
	case err := <-saved:
		require.ErrorIs(t, err, pgx.ErrNoRows)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the save did not finish after the project deletion committed")
	}
	assert.Equal(t, want, savedRows(t, db, teamID))
}

// A later save that waited for a delete of its record at the sandbox's row is
// refused on the delete time that delete committed while the save waited.
func TestUpsertSnapshot_ALaterSaveThatWaitedForARecordDeletionIsRefused(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
	sandboxID, _ := pausedSandbox(t, db, teamID, baseTemplateID)
	params := repauseParams(teamID, sandboxID, baseTemplateID)
	params.RefuseDeleted = true
	want := savedRows(t, db, teamID)

	txDB, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	_, err = txDB.SoftDeleteSnapshot(ctx, queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID})
	require.NoError(t, err)

	saved := make(chan error, 1)
	go func() {
		_, err := db.SqlcClient.UpsertSnapshot(ctx, params)
		saved <- err
	}()
	testutils.WaitForLockWait(t, db, "UpsertSnapshot")
	require.NoError(t, tx.Commit(ctx))

	select {
	case err := <-saved:
		require.ErrorIs(t, err, pgx.ErrNoRows)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the save did not finish after the record deletion committed")
	}
	assert.Equal(t, want, savedRows(t, db, teamID))
	assert.Equal(t, "stamped", testutils.SnapshotEnvStamp(t, ctx, db, sandboxID))
}

// What a save takes on the project's row. A first save takes FOR KEY SHARE:
// it waits for a holder of FOR UPDATE, which a project deletion, provisioning
// and a limits change are, and not for an update that changes no key. A save
// that waited for a change that is not a deletion still lands. A later save
// takes no lock on the row.
func TestUpsertSnapshot_LockOnTheProjectRow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// later saves a sandbox that already has a snapshots row.
		later bool
		// forUpdate is whether the other transaction takes the row FOR UPDATE
		// before it renames the project. The rename alone changes no key.
		forUpdate bool
		waits     bool
	}{
		{name: "first save, refusal on, waits for FOR UPDATE", forUpdate: true, waits: true},
		{name: "first save, refusal on, does not wait for an update of no key"},
		{name: "later save, refusal on, does not wait for FOR UPDATE", later: true, forUpdate: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			ctx := t.Context()
			teamID := testutils.CreateTestTeam(t, db)
			baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
			sandboxID := "sandbox-" + uuid.NewString()
			if tt.later {
				sandboxID, _ = pausedSandbox(t, db, teamID, baseTemplateID)
			}
			params := repauseParams(teamID, sandboxID, baseTemplateID)
			params.RefuseDeleted = true

			_, tx, err := db.SqlcClient.WithTx(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			if tt.forUpdate {
				_, err = tx.Exec(ctx, `SELECT id FROM public.teams WHERE id = $1 FOR UPDATE`, teamID)
				require.NoError(t, err)
			}
			_, err = tx.Exec(ctx, `UPDATE public.teams SET name = name || ' renamed' WHERE id = $1`, teamID)
			require.NoError(t, err)

			saved := make(chan error, 1)
			go func() {
				_, err := db.SqlcClient.UpsertSnapshot(ctx, params)
				saved <- err
			}()
			if tt.waits {
				testutils.WaitForLockWait(t, db, "UpsertSnapshot")
				require.NoError(t, tx.Commit(ctx))
			}

			// Without a wait the save finishes while the other transaction is
			// still open.
			select {
			case err := <-saved:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				require.Fail(t, "the save waited for the project's row")
			}
		})
	}
}
